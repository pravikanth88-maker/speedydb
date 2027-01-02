//! Sequences: numbers handed out once. They do not belong to a transaction: a number taken by one
//! that is rolled back is gone. The log runs ahead by some numbers, so most cost no write; a crash
//! skips those, and never gives one out twice.

use super::value::{put_bytes, put_u64, Reader};
use super::{Store, LOG_SEQ};

/// How many numbers one log record covers at rest, and the ceiling during sustained bulk loads.
const AHEAD: usize = 32;
const AHEAD_MAX: usize = 4096;
const RAMP_WINDOW: std::time::Duration = std::time::Duration::from_secs(1);

#[derive(Clone, Debug, PartialEq)]
pub struct Seq {
    pub name: String,
    /// The table it is dropped with.
    pub owner: Option<u32>,
    pub start: i64,
    pub step: i64,
    pub min: i64,
    pub max: i64,
    pub cycle: bool,
    /// The number given last; if not `called`, the one to give next.
    pub last: i64,
    pub called: bool,
}

impl Seq {
    pub fn new(name: String, max: i64) -> Seq {
        Seq { name, owner: None, start: 1, step: 1, min: 1, max, cycle: false, last: 1, called: false }
    }

    fn step(&mut self) -> Result<i64, String> {
        if self.called {
            let next = self.last.checked_add(self.step).filter(|n| (self.min..=self.max).contains(n));
            self.last = match next {
                Some(n) => n,
                None if self.cycle => if self.step > 0 { self.min } else { self.max },
                None => return Err(format!("nextval: reached {} value of sequence \"{}\" ({})", if self.step > 0 { "maximum" } else { "minimum" }, self.name, if self.step > 0 { self.max } else { self.min })),
            };
        }
        self.called = true;
        Ok(self.last)
    }

    pub fn check(&self) -> Result<(), String> {
        if self.step == 0 || self.min > self.max || !(self.min..=self.max).contains(&self.start) {
            return Err(format!("sequence \"{}\": INCREMENT must not be 0, and START must be between MINVALUE and MAXVALUE", self.name));
        }
        Ok(())
    }

    pub fn put(&self, w: &mut Vec<u8>) {
        put_bytes(w, self.name.as_bytes());
        put_u64(w, self.owner.map_or(0, |o| o as u64 + 1));
        for x in [self.start, self.step, self.min, self.max, self.last] {
            w.extend_from_slice(&x.to_le_bytes());
        }
        w.push(self.cycle as u8 | (self.called as u8) << 1);
    }

    pub fn get(r: &mut Reader) -> Result<Seq, String> {
        let (name, owner) = (r.text()?, r.u64()?);
        let mut n = || r.take(8).map(|b| i64::from_le_bytes(b.try_into().unwrap()));
        let (start, step, min, max, last) = (n()?, n()?, n()?, n()?, n()?);
        let flags = r.u8()?;
        Ok(Seq { name, owner: owner.checked_sub(1).map(|o| o as u32), start, step, min, max, last, cycle: flags & 1 != 0, called: flags & 2 != 0 })
    }
}

/// A sequence in use: what was given out, and what the log says was.
pub struct Live {
    pub now: Seq,
    pub logged: Seq,
    left: usize,
    ahead: usize,
    last_refill: Option<std::time::Instant>,
    /// Made in a transaction that has not committed: nothing about it is logged yet.
    pub unborn: bool,
}

impl Live {
    pub fn unborn(s: Seq) -> Live {
        Live { now: s.clone(), logged: s, left: usize::MAX, ahead: AHEAD, last_refill: None, unborn: true }
    }

    /// Its state is in the log now, with the commit.
    pub fn born(&mut self) {
        (self.logged, self.left, self.ahead, self.last_refill, self.unborn) = (self.now.clone(), 0, AHEAD, None, false);
    }

    pub fn new(s: Seq) -> Live {
        Live { now: s.clone(), logged: s, left: 0, ahead: AHEAD, last_refill: None, unborn: false }
    }
}

impl Store {
    fn no_seq(name: &str) -> String {
        format!("relation \"{name}\" does not exist")
    }

    pub fn next_value(&self, name: &str) -> Result<i64, String> {
        for _ in 0..2 {
            {
                let mut all = self.seqs.lock().unwrap();
                let s = all.get_mut(name).ok_or_else(|| Self::no_seq(name))?;
                if s.left > 0 {
                    s.left -= 1;
                    return s.now.step();
                }
            }
            let _g = self.commit.lock().unwrap(); // before `seqs`, as everywhere
            let mut all = self.seqs.lock().unwrap();
            let s = all.get_mut(name).ok_or_else(|| Self::no_seq(name))?;
            if s.left == 0 {
                let now = std::time::Instant::now();
                s.ahead = if s.last_refill.is_some_and(|t| now.duration_since(t) < RAMP_WINDOW) {
                    (s.ahead * 2).min(AHEAD_MAX)
                } else {
                    AHEAD
                };
                s.last_refill = Some(now);
                let mut to = s.now.clone();
                to.step()?;
                let mut n = 1;
                while n < s.ahead && to.clone().step().is_ok() {
                    to.step()?;
                    n += 1;
                }
                // not waited for: a commit that uses the number comes later in the same log
                self.append(&record(&to))?;
                (s.logged, s.left) = (to, n - 1);
                return s.now.step();
            }
        }
        // (others took the numbers in between, twice: take one under the lock)
        let _g = self.commit.lock().unwrap();
        let mut all = self.seqs.lock().unwrap();
        let s = all.get_mut(name).ok_or_else(|| Self::no_seq(name))?;
        let v = s.now.step()?;
        s.left = 0;
        s.logged = s.now.clone();
        self.append(&record(&s.now))?;
        Ok(v)
    }

    pub fn set_value(&self, name: &str, to: i64, called: bool) -> Result<i64, String> {
        self.change_seq(name, |s| {
            if !(s.min..=s.max).contains(&to) {
                return Err(format!("setval: value {to} is out of bounds for sequence \"{}\" ({}..{})", s.name, s.min, s.max));
            }
            (s.last, s.called) = (to, called);
            Ok(())
        })?;
        Ok(to)
    }

    /// Changes a sequence's state or options (not its name).
    pub fn change_seq(&self, name: &str, f: impl FnOnce(&mut Seq) -> Result<(), String>) -> Result<(), String> {
        let ticket = {
            let _g = self.commit.lock().unwrap();
            let mut all = self.seqs.lock().unwrap();
            let s = all.get_mut(name).ok_or_else(|| Self::no_seq(name))?;
            let mut to = s.now.clone();
            f(&mut to)?;
            if s.unborn {
                s.now = to;
                return Ok(());
            }
            let t = self.append(&record(&to))?;
            *s = Live::new(to);
            t
        };
        self.show(ticket).map(|_| ())
    }

    pub fn seqs(&self) -> Vec<Seq> {
        self.seqs.lock().unwrap().values().map(|s| s.now.clone()).collect()
    }
}

fn record(s: &Seq) -> Vec<u8> {
    let mut rec = vec![LOG_SEQ];
    s.put(&mut rec);
    rec
}
