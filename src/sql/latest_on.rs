//! QuestDB's LATEST ON: the last row of each partition, after the WHERE filter.
//!
//! ```sql
//! SELECT * FROM trades WHERE price > 10 LATEST ON ts PARTITION BY sym [, venue] [ORDER BY ..] [LIMIT ..]
//! SELECT * FROM trades LATEST BY sym            -- the table's designated time column
//! ```
//!
//! becomes `SELECT * FROM (SELECT DISTINCT ON (keys) .. ORDER BY keys, ts DESC) ORDER BY .. LIMIT ..`.
//! Ties on the time pick one of the tied rows. Rows with a NULL time come last within their
//! partition, so they are picked only when the partition has no other row.

use super::sample_by::find_kw;

/// The rewritten SQL, or None when `sql` has no LATEST ON / LATEST BY.
pub fn rewrite(sql: &str, time_of: impl Fn(&str) -> Option<String>) -> Result<Option<String>, String> {
    let Some(at) = find_kw(sql, "latest") else { return Ok(None) };
    let head = sql[..at].trim_end();
    let rest = sql[at + "latest".len()..].trim_start();
    let word = |s: &str, w: &str| s.len() >= w.len() && s[..w.len()].eq_ignore_ascii_case(w) && s[w.len()..].chars().next().is_none_or(|c| !(c.is_ascii_alphanumeric() || c == '_'));
    let (time, keys_and_tail) = if word(rest, "on") {
        let r = rest[2..].trim_start();
        let p = find_kw(r, "partition").ok_or("LATEST ON <time> PARTITION BY <columns>")?;
        let time = r[..p].trim().to_string();
        let r = r[p + "partition".len()..].trim_start();
        if !word(r, "by") {
            return Err("LATEST ON <time> PARTITION BY <columns>".into());
        }
        (time, r[2..].to_string())
    } else if word(rest, "by") {
        // the designated time column of the (single) table after FROM
        let f = find_kw(head, "from").ok_or("LATEST BY: no FROM")?;
        let after = head[f + 4..].trim_start();
        let end = after.find(|c: char| c.is_whitespace() || c == ',' || c == ';').unwrap_or(after.len());
        let table = after[..end].trim_matches('"');
        let time = time_of(table).ok_or_else(|| format!("LATEST BY: {table} has no designated time column; use LATEST ON <time> PARTITION BY .."))?;
        (format!("\"{}\"", time.replace('"', "\"\"")), rest[2..].to_string())
    } else {
        return Ok(None); // a column or alias called "latest"
    };
    if time.is_empty() {
        return Err("LATEST ON: no time column".into());
    }
    let r = keys_and_tail.trim();
    let cut = [find_kw(r, "order"), find_kw(r, "limit")].into_iter().flatten().min().unwrap_or(r.len());
    let keys = r[..cut].trim().trim_end_matches(';').trim();
    let tail = r[cut..].trim().trim_end_matches(';').trim();
    if keys.is_empty() {
        return Err("LATEST: PARTITION BY needs at least one column".into());
    }
    let sel = find_kw(head, "select").filter(|&i| head[..i].trim().is_empty()).ok_or("LATEST ON works on a SELECT")?;
    let body = head[sel + "select".len()..].trim_start();
    if word(body, "distinct") {
        return Err("LATEST ON with SELECT DISTINCT is not supported".into());
    }
    let order_keys: Vec<String> = keys.split(',').map(|k| format!("{} ASC", k.trim())).collect();
    let inner = format!("SELECT DISTINCT ON ({keys}) {body} ORDER BY {}, {time} DESC NULLS LAST", order_keys.join(", "));
    Ok(Some(if tail.is_empty() { inner } else { format!("SELECT * FROM ({inner}) AS __latest {tail}") }))
}

#[cfg(test)]
mod tests {
    use super::rewrite;

    #[test]
    fn rewrites_latest_on_and_by() {
        let t = |_: &str| Some("ts".to_string());
        assert_eq!(
            rewrite("SELECT * FROM trades WHERE price > 1 LATEST ON ts PARTITION BY sym", t).unwrap().unwrap(),
            "SELECT DISTINCT ON (sym) * FROM trades WHERE price > 1 ORDER BY sym ASC, ts DESC NULLS LAST"
        );
        assert_eq!(
            rewrite("select sym, price from trades latest by sym, venue order by price desc limit 3;", t).unwrap().unwrap(),
            "SELECT * FROM (SELECT DISTINCT ON (sym, venue) sym, price from trades ORDER BY sym ASC, venue ASC, \"ts\" DESC NULLS LAST) AS __latest order by price desc limit 3"
        );
        assert!(rewrite("SELECT latest FROM t", t).unwrap().is_none());
        assert!(rewrite("SELECT 'latest by x' FROM t", t).unwrap().is_none());
        assert!(rewrite("SELECT * FROM t LATEST BY sym", |_| None).is_err());
        assert!(rewrite("SELECT * FROM t LATEST ON ts", t).is_err());
    }
}
