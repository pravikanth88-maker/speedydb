// Column types made of parts: lists, structs, maps, fixed-size binary (UUIDs), intervals,
// 16-bit floats and the NULL type.
//
// A column block holds one array, written recursively:
//   array: per chunk of up to 65,536 values, a 64-byte head (payload length u64, NULLs u32,
//          kind u8, encoding u8, bits u8), its validity bits when it has NULLs, its payload;
//          each part padded to 64 bytes.
//   list, map:         the lengths as an `ints` block, then the values of all lists as an array
//   fixed-size list:   the values as an array (a NULL list keeps its slots)
//   struct:            per field the bytes its array takes (u64, padded), then the arrays
//   fixed-size binary: a text block (so repeats become a dictionary), NULLs as zeros
//   interval, Float16: each component as an `ints` block
// The values below a list or struct are written as columns of their type are, so they get the
// same encodings. Reading some rows of a list column decodes only the values of those lists.

use super::file::{Kind, decode_col, encode_col, kind_of};
use super::ints::{self, BLOCK_ROWS, Block};
use datafusion::arrow::array::*;
use datafusion::arrow::buffer::{BooleanBuffer, Buffer, NullBuffer, OffsetBuffer, ScalarBuffer};
use datafusion::arrow::compute::{concat, take};
use datafusion::arrow::datatypes::*;
use std::sync::Arc;

/// Types nested deeper than this go to Vortex (reading recurses).
const DEEPEST: usize = 32;

/// True for the types stored here, whose parts SPB can store all the way down.
pub fn stores(dt: &DataType) -> bool {
    fn ok(dt: &DataType, depth: usize) -> bool {
        use DataType::*;
        depth < DEEPEST
            && match dt {
                Null | Float16 | Interval(_) => true,
                FixedSizeBinary(n) => *n >= 0,
                List(f) | LargeList(f) => ok(f.data_type(), depth + 1),
                FixedSizeList(f, n) => *n >= 0 && ok(f.data_type(), depth + 1),
                Struct(fs) => fs.iter().all(|f| ok(f.data_type(), depth + 1)),
                Map(f, _) => matches!(f.data_type(), Struct(fs) if fs.len() == 2) && ok(f.data_type(), depth + 1),
                ListView(_) | LargeListView(_) | Union(..) | Dictionary(..) | RunEndEncoded(..) => false,
                t => kind_of(t).is_some(),
            }
    }
    use DataType::*;
    matches!(dt, Null | Float16 | Interval(_) | FixedSizeBinary(_) | List(_) | LargeList(_) | FixedSizeList(..) | Struct(_) | Map(..))
        && ok(dt, 0)
        // the footer keeps a type as text: it must read back as the same type
        && {
            let s = dt.to_string();
            s.len() <= u16::MAX as usize && s.parse::<DataType>().is_ok_and(|x| x == *dt)
        }
}

fn pad(out: &mut Vec<u8>) {
    out.resize(out.len().next_multiple_of(64), 0);
}

/// `v` as an `ints` block: a 64-byte head (smallest value, encoding, bits, payload length).
fn put_ints(v: &[i64], out: &mut Vec<u8>) {
    let e = ints::encode(v);
    let at = out.len();
    out.extend_from_slice(&e.min.to_le_bytes());
    out.extend_from_slice(&(e.payload.len() as u64).to_le_bytes());
    out.extend_from_slice(&[e.enc, e.bits]);
    out.resize(at + 64, 0);
    out.extend_from_slice(&e.payload);
    pad(out);
}

/// Appends `a` (any length) to `out`.
pub fn encode(a: &ArrayRef, out: &mut Vec<u8>) {
    let mut from = 0;
    while from < a.len() {
        let n = BLOCK_ROWS.min(a.len() - from);
        let c = a.slice(from, n);
        from += n;
        let at = out.len();
        out.resize(at + 64, 0);
        let (payload, valid, head) = match kind_of(c.data_type()) {
            Some(Kind::Nested) => {
                // logical NULLs of the NULL type need no bits
                let nulls = c.nulls().filter(|n| n.null_count() > 0);
                let valid = nulls.map(|n| BooleanBuffer::collect_bool(c.len(), |i| n.is_valid(i)).values().to_vec());
                (encode_block(&c), valid, (nulls.map_or(0, |n| n.null_count()) as u32, Kind::Nested, 0, 0))
            }
            k => {
                let b = encode_col(c.as_ref(), k.expect("a stored type"));
                (b.payload, b.valid, (b.entry.nulls, b.kind, b.entry.enc, b.entry.bits))
            }
        };
        out[at..at + 8].copy_from_slice(&(payload.len() as u64).to_le_bytes());
        out[at + 8..at + 12].copy_from_slice(&head.0.to_le_bytes());
        out[at + 12..at + 15].copy_from_slice(&[head.1 as u8, head.2, head.3]);
        if let Some(v) = valid {
            out.extend_from_slice(&v);
            pad(out);
        }
        out.extend_from_slice(&payload);
        pad(out);
    }
}

/// The values of a list-like array in list order, without gaps, and each list's length.
fn lists(n: usize, at: impl Fn(usize) -> (usize, usize), valid: impl Fn(usize) -> bool, values: &ArrayRef) -> (Vec<i64>, ArrayRef) {
    let ranges: Vec<(usize, usize)> = (0..n).map(|i| if valid(i) { at(i) } else { (0, 0) }).collect();
    let lens = ranges.iter().map(|r| (r.1 - r.0) as i64).collect();
    let mut full = ranges.iter().filter(|r| r.1 > r.0);
    let Some(&(lo, mut hi)) = full.next() else { return (lens, values.slice(0, 0)) };
    let mut whole = true;
    for r in full {
        whole &= r.0 == hi;
        hi = r.1;
    }
    if whole {
        return (lens, values.slice(lo, hi - lo));
    }
    // a NULL list with values behind it, or lists out of order
    let idx = UInt64Array::from_iter_values(ranges.iter().flat_map(|r| r.0 as u64..r.1 as u64));
    (lens, take(values.as_ref(), &idx, None).expect("indices within the values"))
}

/// The payload of a block (at most 65,536 rows) of a type `stores` names.
pub fn encode_block(a: &ArrayRef) -> Vec<u8> {
    let mut out = Vec::new();
    let n = a.len();
    let mut list = |lens: Vec<i64>, values: ArrayRef| {
        put_ints(&lens, &mut out);
        encode(&values, &mut out);
    };
    macro_rules! offs { ($l:expr) => {{ let l = $l; lists(n, |i| (l.value_offsets()[i] as usize, l.value_offsets()[i + 1] as usize), |i| l.is_valid(i), l.values()) }} }
    match a.data_type() {
        DataType::List(_) => {
            let (l, v) = offs!(a.as_list::<i32>());
            list(l, v)
        }
        DataType::LargeList(_) => {
            let (l, v) = offs!(a.as_list::<i64>());
            list(l, v)
        }
        DataType::Map(..) => {
            let m = a.as_map();
            let entries: ArrayRef = Arc::new(m.entries().clone());
            let (l, v) = lists(n, |i| (m.value_offsets()[i] as usize, m.value_offsets()[i + 1] as usize), |i| m.is_valid(i), &entries);
            list(l, v)
        }
        // (`values` of a slice are the slice's)
        DataType::FixedSizeList(_, size) => {
            let l = a.as_fixed_size_list();
            encode(&l.values().slice(0, n * *size as usize), &mut out)
        }
        DataType::Struct(_) => {
            let s = a.as_struct();
            out.resize((s.num_columns() * 8).next_multiple_of(64), 0);
            for (k, c) in s.columns().iter().enumerate() {
                let at = out.len();
                encode(c, &mut out);
                let len = (out.len() - at) as u64;
                out[k * 8..k * 8 + 8].copy_from_slice(&len.to_le_bytes());
            }
        }
        DataType::FixedSizeBinary(size) => {
            let b = a.as_fixed_size_binary();
            let zero = vec![0u8; *size as usize];
            let v: Vec<&[u8]> = (0..n).map(|i| if b.is_valid(i) { b.value(i) } else { &zero[..] }).collect();
            out = super::text::encode(&v);
        }
        DataType::Float16 => {
            let v: Vec<i64> = a.as_primitive::<Float16Type>().iter().map(|x| x.map_or(0, |x| x.to_bits() as i64)).collect();
            put_ints(&v, &mut out)
        }
        DataType::Interval(u) => {
            let mut parts = |k: usize, f: &dyn Fn(usize) -> [i64; 3]| {
                let v: Vec<[i64; 3]> = (0..n).map(|i| if a.is_valid(i) { f(i) } else { [0; 3] }).collect();
                (0..k).for_each(|k| put_ints(&v.iter().map(|x| x[k]).collect::<Vec<_>>(), &mut out));
            };
            match u {
                IntervalUnit::YearMonth => parts(1, &|i| [a.as_primitive::<IntervalYearMonthType>().value(i) as i64, 0, 0]),
                IntervalUnit::DayTime => parts(2, &|i| {
                    let x = a.as_primitive::<IntervalDayTimeType>().value(i);
                    [x.days as i64, x.milliseconds as i64, 0]
                }),
                IntervalUnit::MonthDayNano => parts(3, &|i| {
                    let x = a.as_primitive::<IntervalMonthDayNanoType>().value(i);
                    [x.months as i64, x.days as i64, x.nanoseconds]
                }),
            }
        }
        DataType::Null => {}
        t => unreachable!("not a nested type: {t}"),
    }
    out
}

struct Read<'a> {
    b: &'a [u8],
    at: usize,
}

impl<'a> Read<'a> {
    fn take(&mut self, n: usize) -> Option<&'a [u8]> {
        let s = self.b.get(self.at..self.at.checked_add(n)?)?;
        self.at = self.at.checked_add(n.checked_next_multiple_of(64)?)?;
        Some(s)
    }
    fn ints(&mut self, rows: usize, sel: Option<&[usize]>) -> Option<Vec<i64>> {
        let h = self.take(64)?;
        let word = |at: usize| u64::from_le_bytes(h[at..at + 8].try_into().unwrap());
        let payload = self.take(usize::try_from(word(8)).ok()?)?;
        let b = Block { enc: h[16], bits: h[17], min: word(0) as i64, rows, payload };
        if !b.valid() {
            return None;
        }
        Some(match sel {
            None => b.decode_vec(),
            Some(s) => {
                let mut v = vec![0i64; s.len()];
                b.decode_rows(s, &mut v);
                v
            }
        })
    }
}

/// One piece of an array: its kind, encoding, bits, NULL bits, NULLs, payload and values.
struct Piece<'a> {
    kind: Kind,
    enc: u8,
    bits: u8,
    valid: Option<&'a [u8]>,
    nulls: usize,
    payload: &'a [u8],
    rows: usize,
}

impl<'a> Read<'a> {
    fn piece(&mut self, rows: usize) -> Option<Piece<'a>> {
        let h = self.take(64)?;
        let len = usize::try_from(u64::from_le_bytes(h[..8].try_into().unwrap())).ok()?;
        let nulls = u32::from_le_bytes(h[8..12].try_into().unwrap()) as usize;
        let kind = Kind::of(h[12])?;
        let valid = if nulls > 0 { Some(self.take(rows.div_ceil(8))?) } else { None };
        Some(Piece { kind, enc: h[13], bits: h[14], valid, nulls, payload: self.take(len)?, rows })
    }
}

/// All `rows` values of an array of numbers or text, its pieces decoded one after the other into
/// one buffer. None: another type, or damaged (`decode` then finds that too).
fn decode_flat(dt: &DataType, p: &[u8], rows: usize) -> Option<ArrayRef> {
    // the pieces first: a damaged row count asks for no huge buffer
    let mut r = Read { b: p, at: 0 };
    let pieces: Vec<Piece> = (0..rows).step_by(BLOCK_ROWS).map(|from| r.piece(BLOCK_ROWS.min(rows - from))).collect::<Option<_>>()?;
    let nulls = if pieces.iter().any(|x| x.nulls > 0) {
        let mut b = BooleanBufferBuilder::new(rows);
        for x in &pieces {
            match x.valid {
                Some(v) => b.append_packed_range(0..x.rows, v),
                None => b.append_n(x.rows, true),
            }
        }
        let n = NullBuffer::new(b.finish());
        if n.null_count() != pieces.iter().map(|x| x.nulls).sum::<usize>() {
            return None;
        }
        Some(n)
    } else {
        None
    };
    let data = ArrayData::builder(dt.clone()).len(rows).nulls(nulls);
    macro_rules! ints { ($t:ty) => {{
        let mut v: Vec<$t> = Vec::with_capacity(rows);
        for x in &pieces {
            if x.kind != Kind::Int || x.payload.len() < 64 {
                return None;
            }
            let b = Block { enc: x.enc, bits: x.bits, min: i64::from_le_bytes(x.payload[..8].try_into().unwrap()), rows: x.rows, payload: &x.payload[64..] };
            if !b.valid() {
                return None;
            }
            b.decode_onto(&mut v);
        }
        data.add_buffer(Buffer::from_vec(v))
    }} }
    use DataType::*;
    let data = match dt {
        Utf8 | Binary => {
            let (mut bytes, mut offsets) = (Vec::new(), Vec::with_capacity(rows + 1));
            offsets.push(0i32);
            for x in &pieces {
                if x.kind != Kind::Text {
                    return None;
                }
                super::text::decode_onto(x.payload, x.rows, *dt == Utf8, &mut bytes, &mut offsets)?;
            }
            data.add_buffer(Buffer::from_vec(offsets)).add_buffer(Buffer::from_vec(bytes))
        }
        // each piece's text is one buffer, a repeated value held once: views point into them
        Utf8View | BinaryView => {
            let mut views: Vec<u128> = Vec::with_capacity(rows);
            let mut buffers = Vec::with_capacity(pieces.len());
            for (k, x) in pieces.iter().enumerate() {
                if x.kind != Kind::Text {
                    return None;
                }
                buffers.push(Buffer::from_vec(super::text::views_onto(x.payload, x.rows, *dt == Utf8View, k as u32, &mut views)?));
            }
            data.add_buffer(Buffer::from_vec(views)).add_buffers(buffers)
        }
        Float64 => {
            let mut v: Vec<f64> = Vec::with_capacity(rows);
            for x in &pieces {
                match (x.kind, x.enc) {
                    (Kind::Float, super::file::FLOAT_ALP) if super::alp::decode_onto(x.payload, x.rows, &mut v) => {}
                    (Kind::Float, super::file::FLOAT_ZSTD) if super::alp::decode_f64_zstd_onto(x.payload, x.rows, &mut v) => {}
                    (Kind::Float, super::file::FLOAT_RAW) if x.payload.len() == x.rows * 8 => v.extend(x.payload.chunks_exact(8).map(|c| f64::from_le_bytes(c.try_into().unwrap()))),
                    _ => return None,
                }
            }
            data.add_buffer(Buffer::from_vec(v))
        }
        Int8 | UInt8 => ints!(i8),
        Int16 | UInt16 => ints!(i16),
        Int32 | UInt32 | Date32 | Time32(_) => ints!(i32),
        Int64 | UInt64 | Date64 | Time64(_) | Timestamp(..) | Duration(_) => ints!(i64),
        _ => return None,
    };
    // SAFETY: one value per row in buffers of exactly this type; text checked as UTF-8
    Some(make_array(unsafe { data.build_unchecked() }))
}

/// The array of `rows` values at the start of `p` (or its rows `sel`, ascending); None when it is
/// damaged.
fn decode(dt: &DataType, p: &[u8], rows: usize, sel: Option<&[usize]>) -> Option<ArrayRef> {
    if sel.is_none()
        && rows > 0
        && let Some(a) = decode_flat(dt, p, rows)
    {
        return Some(a);
    }
    let mut r = Read { b: p, at: 0 };
    let mut parts: Vec<ArrayRef> = Vec::new();
    let mut s = 0; // of `sel`, taken so far
    for from in (0..rows).step_by(BLOCK_ROWS) {
        let n = BLOCK_ROWS.min(rows - from);
        let Piece { kind, enc, bits, valid, nulls, payload, .. } = r.piece(n)?;
        let own: Option<Vec<usize>> = match sel {
            None => None,
            Some(sel) => {
                let to = s + sel[s..].partition_point(|&i| i < from + n);
                let own = sel[s..to].iter().map(|i| i - from).collect::<Vec<_>>();
                s = to;
                // (skip the chunk; at least one part gives the empty result its type)
                if own.is_empty() && !(parts.is_empty() && from + n >= rows) {
                    continue;
                }
                Some(own)
            }
        };
        let valid = match valid {
            None => None,
            Some(b) => {
                let v = NullBuffer::new(BooleanBuffer::new(Buffer::from(b), 0, n));
                if v.null_count() != nulls {
                    return None;
                }
                Some(v)
            }
        };
        parts.push(decode_col(dt, kind, enc, bits, valid, payload, n, own.as_deref())?);
    }
    if sel.is_some_and(|sel| s != sel.len()) {
        return None;
    }
    match parts.len() {
        0 => Some(new_empty_array(dt)),
        1 => parts.pop(),
        _ => concat(&parts.iter().map(|a| a.as_ref()).collect::<Vec<_>>()).ok(),
    }
}

/// `decode_col` for the types stored here: `nulls` are the block's, before the selection.
pub fn decode_block(dt: &DataType, p: &[u8], rows: usize, nulls: Option<NullBuffer>, sel: Option<&[usize]>) -> Option<ArrayRef> {
    decode_fields(dt, p, rows, nulls, sel, None)
}

/// `decode_block`; of a struct only the fields `fields` marks are decoded, the others (which the
/// caller does not look at) are NULL.
pub fn decode_fields(dt: &DataType, p: &[u8], rows: usize, nulls: Option<NullBuffer>, sel: Option<&[usize]>, fields: Option<&[bool]>) -> Option<ArrayRef> {
    if sel.is_some_and(|s| s.iter().any(|&i| i >= rows)) {
        return None;
    }
    let n = sel.map_or(rows, |s| s.len());
    let nulls = match (nulls, sel) {
        (Some(v), Some(s)) => Some(NullBuffer::new(BooleanBuffer::collect_bool(n, |k| v.is_valid(s[k])))).filter(|v| v.null_count() > 0),
        (v, _) => v,
    };
    let mut r = Read { b: p, at: 0 };
    // lengths, and the values of the lists wanted
    let mut list = |vt: &DataType| -> Option<(Vec<i64>, ArrayRef)> {
        let lens = r.ints(rows, None)?;
        let mut total = 0usize;
        let mut starts = Vec::with_capacity(if sel.is_some() { rows } else { 0 });
        for &l in &lens {
            if sel.is_some() {
                starts.push(total);
            }
            total = total.checked_add(usize::try_from(l).ok()?)?;
        }
        // (every 65,536 values take at least a head: a damaged length asks for no huge array)
        if total.div_ceil(BLOCK_ROWS) > (p.len() - r.at.min(p.len())) / 64 {
            return None;
        }
        let rest = p.get(r.at..)?;
        Some(match sel {
            None => (lens, decode(vt, rest, total, None)?),
            Some(s) => {
                let pick: Vec<usize> = s.iter().flat_map(|&i| starts[i]..starts[i] + lens[i] as usize).collect();
                (s.iter().map(|&i| lens[i]).collect(), decode(vt, rest, total, Some(&pick))?)
            }
        })
    };
    fn offsets<O: OffsetSizeTrait>(lens: &[i64]) -> Option<OffsetBuffer<O>> {
        let mut at = 0i64;
        let mut v = vec![O::zero()];
        for l in lens {
            at = at.checked_add(*l)?;
            v.push(O::from_usize(usize::try_from(at).ok()?)?);
        }
        Some(OffsetBuffer::new(ScalarBuffer::from(v)))
    }
    Some(match dt {
        DataType::List(f) => {
            let (l, v) = list(f.data_type())?;
            Arc::new(ListArray::try_new(f.clone(), offsets(&l)?, v, nulls).ok()?)
        }
        DataType::LargeList(f) => {
            let (l, v) = list(f.data_type())?;
            Arc::new(LargeListArray::try_new(f.clone(), offsets(&l)?, v, nulls).ok()?)
        }
        DataType::Map(f, sorted) => {
            let (l, v) = list(f.data_type())?;
            Arc::new(MapArray::try_new(f.clone(), offsets(&l)?, v.as_struct().clone(), nulls, *sorted).ok()?)
        }
        DataType::FixedSizeList(f, size) => {
            let k = *size as usize;
            let pick: Option<Vec<usize>> = sel.map(|s| s.iter().flat_map(|&i| i * k..i * k + k).collect());
            let v = decode(f.data_type(), p, rows * k, pick.as_deref())?;
            // (a list of size 0 has no values to tell its length)
            Arc::new(FixedSizeListArray::try_new_with_length(f.clone(), *size, v, nulls, n).ok()?)
        }
        DataType::Struct(fs) => {
            let lens = r.take(fs.len() * 8)?;
            let mut cols = Vec::with_capacity(fs.len());
            for (k, (f, l)) in fs.iter().zip(lens.chunks_exact(8)).enumerate() {
                let b = r.take(usize::try_from(u64::from_le_bytes(l.try_into().unwrap())).ok()?)?;
                if f.is_nullable() && fields.is_some_and(|u| u.get(k) == Some(&false)) {
                    cols.push(new_null_array(f.data_type(), n));
                    continue;
                }
                cols.push(decode(f.data_type(), b, rows, sel)?);
            }
            Arc::new(StructArray::try_new_with_length(fs.clone(), cols, nulls, n).ok()?)
        }
        DataType::FixedSizeBinary(size) => {
            let bytes = match sel {
                None => super::text::decode(p, rows)?.expand(),
                Some(s) => super::text::decode_rows(p, rows, s)?,
            };
            let k = *size as usize;
            if bytes.1.len() != n || bytes.1.iter().enumerate().any(|(i, &e)| e != (i + 1) * k) {
                return None;
            }
            Arc::new(FixedSizeBinaryArray::try_new_with_len(*size, Buffer::from_vec(bytes.0), nulls, n).ok()?)
        }
        DataType::Float16 => {
            let v = r.ints(rows, sel)?;
            let v = Buffer::from_vec(v.into_iter().map(|x| x as u16).collect::<Vec<u16>>());
            Arc::new(PrimitiveArray::<Float16Type>::new(ScalarBuffer::new(v, 0, n), nulls))
        }
        DataType::Interval(u) => match u {
            IntervalUnit::YearMonth => {
                let m = r.ints(rows, sel)?;
                Arc::new(IntervalYearMonthArray::new(m.into_iter().map(|x| x as i32).collect(), nulls))
            }
            IntervalUnit::DayTime => {
                let (d, ms) = (r.ints(rows, sel)?, r.ints(rows, sel)?);
                Arc::new(IntervalDayTimeArray::new(d.into_iter().zip(ms).map(|(d, m)| IntervalDayTimeType::make_value(d as i32, m as i32)).collect(), nulls))
            }
            IntervalUnit::MonthDayNano => {
                let (m, d, ns) = (r.ints(rows, sel)?, r.ints(rows, sel)?, r.ints(rows, sel)?);
                Arc::new(IntervalMonthDayNanoArray::new(m.into_iter().zip(d).zip(ns).map(|((m, d), n)| IntervalMonthDayNanoType::make_value(m as i32, d as i32, n)).collect(), nulls))
            }
        },
        DataType::Null => Arc::new(NullArray::new(n)),
        _ => return None,
    })
}

#[cfg(test)]
mod tests {
    use super::super::file::{PartFile, Writer};
    use super::*;
    use datafusion::arrow::util::display::{ArrayFormatter, FormatOptions};

    fn shown(a: &ArrayRef) -> Vec<String> {
        let o = FormatOptions::default().with_null("NULL");
        let f = ArrayFormatter::try_new(a.as_ref(), &o).unwrap();
        (0..a.len()).map(|i| f.value(i).to_string()).collect()
    }

    /// One column of every type, `n` rows: NULL and empty lists, NULLs inside, lists of lists,
    /// structs in lists in structs, and blocks whose lists hold more than 65,536 values.
    fn columns(n: usize) -> Vec<(&'static str, ArrayRef)> {
        let null = |i: usize| i % 7 == 3;
        let lens: Vec<usize> = (0..n).map(|i| if null(i) || i % 5 == 0 { 0 } else { (i * 31) % 6 }).collect();
        let total: usize = lens.iter().sum();
        let valid = || Some(NullBuffer::from_iter((0..n).map(|i| !null(i))));
        let item = |t: DataType, nullable| Arc::new(Field::new_list_field(t, nullable));
        let ints: ArrayRef = Arc::new(Int32Array::from_iter((0..total).map(|i| (i % 11 != 0).then_some((i % 1000) as i32))));
        let texts: ArrayRef = Arc::new(StringArray::from_iter((0..total).map(|i| (i % 13 != 0).then(|| format!("tag {}", i % 90)))));
        let money: ArrayRef = Arc::new(Decimal128Array::from_iter_values((0..total).map(|i| i as i128 * 7 - 5000)).with_precision_and_scale(12, 2).unwrap());
        let over: ArrayRef = Arc::new(Decimal128Array::from_iter_values((0..total).map(|i| i as i128 + i64::MAX as i128)).with_precision_and_scale(18, 2).unwrap());
        let list = |v: &ArrayRef, nullable| -> ArrayRef { Arc::new(ListArray::new(item(v.data_type().clone(), nullable), OffsetBuffer::from_lengths(lens.clone()), v.clone(), valid())) };
        let point = StructArray::from(vec![
            (Arc::new(Field::new("x", DataType::Float64, true)), Arc::new(Float64Array::from_iter((0..n).map(|i| (i % 9 != 0).then_some(i as f64 / 4.0)))) as ArrayRef),
            (Arc::new(Field::new("name", DataType::Utf8View, true)), Arc::new(StringViewArray::from_iter((0..n).map(|i| (i % 4 != 0).then(|| format!("a name of some length {}", i % 50))))) as ArrayRef),
            (Arc::new(Field::new("tags", list(&texts, true).data_type().clone(), true)), list(&texts, true)),
        ]);
        let point: ArrayRef = Arc::new(StructArray::new(point.fields().clone(), point.columns().to_vec(), valid()));
        let entries = StructArray::from(vec![
            (Arc::new(Field::new("keys", DataType::Utf8, false)), Arc::new(StringArray::from_iter_values((0..total).map(|i| format!("k{}", i % 20)))) as ArrayRef),
            (Arc::new(Field::new("values", DataType::Int64, true)), Arc::new(Int64Array::from_iter((0..total).map(|i| (i % 3 != 0).then_some(i as i64)))) as ArrayRef),
        ]);
        let map: ArrayRef = Arc::new(MapArray::new(Arc::new(Field::new("entries", entries.data_type().clone(), false)), OffsetBuffer::from_lengths(lens.clone()), entries, valid(), false));
        let pairs: ArrayRef = Arc::new(FixedSizeListArray::new(item(DataType::Int16, true), 2, Arc::new(Int16Array::from_iter((0..2 * n).map(|i| (i % 6 != 0).then_some(i as i16)))), valid()));
        // lists of the column's own rows: two rows a list
        let of_rows = |v: &ArrayRef| -> ArrayRef { Arc::new(LargeListArray::new(item(v.data_type().clone(), true), OffsetBuffer::from_lengths((0..n).map(|i| if i % 2 == 0 { 2.min(n - i) } else { 0 })), v.clone(), None)) };
        // NULL lists with values behind them, which are not kept
        let hidden: ArrayRef = Arc::new(ListArray::new(item(DataType::Int32, true), OffsetBuffer::from_lengths((0..n).map(|_| 1)), Arc::new(Int32Array::from_iter_values(0..n as i32)), valid()));
        let id = |i: usize| (i as u128).wrapping_mul(0x9E37_79B9_7F4A_7C15_F39C_C060_5CED_C835).to_le_bytes();
        let mut c: Vec<(&'static str, ArrayRef)> = vec![
            ("uuid", Arc::new(FixedSizeBinaryArray::try_from_sparse_iter_with_size((0..n).map(|i| (!null(i)).then(|| id(i))), 16).unwrap())),
            ("few", Arc::new(FixedSizeBinaryArray::try_from_iter((0..n).map(|i| id(i % 10)[..5].to_vec())).unwrap())),
            ("half", Arc::new(Float16Array::from_iter((0..n).map(|i| (!null(i)).then(|| <Float16Type as ArrowPrimitiveType>::Native::from_bits((i % 30000) as u16)))))),
            ("months", Arc::new(IntervalYearMonthArray::from_iter((0..n).map(|i| (!null(i)).then_some(i as i32 % 40 - 20))))),
            ("days", Arc::new(IntervalDayTimeArray::from_iter((0..n).map(|i| (!null(i)).then(|| IntervalDayTimeType::make_value(i as i32 - 9, -(i as i32))))))),
            ("span", Arc::new(IntervalMonthDayNanoArray::from_iter((0..n).map(|i| (!null(i)).then(|| IntervalMonthDayNanoType::make_value(-(i as i32), i as i32 % 5, i as i64 * 1_000_000_007)))))),
            ("nothing", Arc::new(NullArray::new(n))),
            ("ints", list(&ints, true)),
            ("texts", list(&texts, true)),
            ("money", list(&money, false)),
            ("over", list(&over, false)),
            ("point", point.clone()),
            ("map", map.clone()),
            ("pairs", pairs.clone()),
            ("hidden", hidden),
        ];
        c.push(("lists of lists", of_rows(&list(&ints, true))));
        c.push(("lists of structs", of_rows(&point)));
        c.push(("lists of maps", of_rows(&map)));
        c.push(("lists of pairs", of_rows(&pairs)));
        c.push(("empty struct", Arc::new(StructArray::new_empty_fields(n, valid()))));
        c
    }

    #[test]
    fn every_type_comes_back_whole_and_by_rows() {
        let dir = std::env::temp_dir().join(format!("spb_nested_{}", std::process::id()));
        std::fs::create_dir_all(&dir).unwrap();
        for n in [1, 100, 70_000] {
            let batch = RecordBatch::try_from_iter_with_nullable(columns(n).into_iter().map(|(k, a)| (k, a, true))).unwrap();
            let p = dir.join("a.spb");
            let mut w = Writer::create(&p, batch.schema()).unwrap();
            // in uneven pieces: slices whose offsets do not start at 0
            let mut at = 0;
            for k in (0..).map(|i| 1 + i * 7919) {
                let k = k.min(n - at);
                w.write(&batch.slice(at, k)).unwrap();
                at += k;
                if at == n {
                    break;
                }
            }
            w.finish().unwrap();
            let f = PartFile::open(&p).unwrap();
            assert_eq!(f.schema.fields(), batch.schema().fields());
            for (c, field) in batch.schema().fields().iter().enumerate() {
                let want = shown(batch.column(c));
                let mut at = 0;
                for b in 0..f.blocks() {
                    let got = f.read(b, c).unwrap();
                    got.to_data().validate_full().unwrap();
                    assert!(shown(&got) == want[at..at + got.len()], "{} of {n} rows, block {b}", field.name());
                    for sel in [vec![], vec![0], (0..got.len()).step_by(97).collect(), (0..got.len()).filter(|i| i % 1000 < 3 || *i + 1 == got.len()).collect::<Vec<_>>()] {
                        let part = f.read_rows(b, c, &sel).unwrap();
                        part.to_data().validate_full().unwrap();
                        assert_eq!(part.data_type(), field.data_type());
                        assert_eq!(shown(&part), sel.iter().map(|&i| want[at + i].clone()).collect::<Vec<_>>(), "{} of {n} rows, block {b}, {} rows", field.name(), sel.len());
                    }
                    at += got.len();
                }
                assert_eq!(at, n);
            }
        }
        let _ = std::fs::remove_dir_all(&dir);
    }

    /// Changed bytes give an error or other values, never a crash.
    #[test]
    fn damaged_blocks_do_not_crash() {
        for (name, a) in columns(300) {
            let p = encode_block(&a);
            for i in 0..p.len().min(4000) {
                let mut b = p.clone();
                b[i] ^= 0x81;
                // (blocks lie at 64-byte boundaries in a file)
                let b = ints::Aligned::new(&b);
                let _ = std::hint::black_box(decode_block(a.data_type(), b.bytes(), 300, None, None));
                let _ = std::hint::black_box(decode_block(a.data_type(), b.bytes(), 300, None, Some(&[0, 5, 299])));
            }
            for cut in (0..p.len()).step_by(64) {
                assert!(p.is_empty() || decode_block(a.data_type(), ints::Aligned::new(&p[..cut]).bytes(), 300, None, None).is_none(), "{name} cut to {cut}");
            }
        }
    }
}
