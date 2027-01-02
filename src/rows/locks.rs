//! Row and key locks: a transaction that changes a row, or claims a unique key, keeps others from
//! doing the same until it ends. A wait that would never end (each waits for the other) is found
//! before it starts, and gives an error instead.

use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::sync::{Condvar, Mutex};

use super::{Key, RowError};

#[derive(Clone, PartialEq, Eq, PartialOrd, Ord, Debug)]
pub enum Thing {
    /// Table and row number.
    Row(u32, u64),
    /// Table, index and the key.
    Key(u32, usize, Key),
    /// Table, columns and the key that foreign keys point to: shared by those who add a pointer,
    /// taken alone by those who remove the key.
    Pointed(u32, Vec<usize>, Key),
    /// A table (`Meta::number`): shared by those who change rows, taken alone to change its form.
    Table(u32),
    /// The name of a table, index or sequence to be made.
    Name(String),
}

#[derive(Clone, Copy, PartialEq, Debug)]
pub enum How {
    Alone,
    Shared,
}

#[derive(Default)]
pub struct Locks {
    state: Mutex<State>,
    freed: Condvar,
}

#[derive(Default)]
struct Holders {
    alone: Option<u64>,
    shared: BTreeSet<u64>,
}

#[derive(Default)]
struct State {
    held: BTreeMap<Thing, Holders>,
    waits: HashMap<u64, (Thing, How)>,
}

impl State {
    /// Who keeps `me` from having `x`.
    fn before(&self, me: u64, x: &Thing, how: How) -> Vec<u64> {
        let Some(h) = self.held.get(x) else { return vec![] };
        let shared = h.shared.iter().filter(|_| how == How::Alone);
        h.alone.iter().chain(shared).copied().filter(|t| *t != me).collect()
    }

    /// Whether one of `from` waits, directly or through others, for `me`.
    fn circle(&self, me: u64, from: Vec<u64>) -> bool {
        let (mut todo, mut seen) = (from, BTreeSet::new());
        while let Some(t) = todo.pop() {
            if t == me {
                return true;
            }
            if seen.insert(t) && let Some((x, how)) = self.waits.get(&t) {
                todo.extend(self.before(t, x, *how));
            }
        }
        false
    }
}

impl Locks {
    /// Locks `x` for transaction `me`, waiting for others that have it (`wait`; else an error at
    /// once). True: it is newly this transaction's.
    pub fn take(&self, me: u64, x: &Thing, how: How, wait: bool) -> Result<bool, RowError> {
        self.take_timeout(me, x, how, wait, None)
    }

    /// Like `take`, giving up with a lock-timeout error after `limit` if still blocked.
    pub fn take_timeout(&self, me: u64, x: &Thing, how: How, wait: bool, limit: Option<std::time::Duration>) -> Result<bool, RowError> {
        let deadline = limit.map(|d| std::time::Instant::now() + d);
        let mut s = self.state.lock().unwrap();
        loop {
            let others = s.before(me, x, how);
            if others.is_empty() {
                let h = s.held.entry(x.clone()).or_default();
                let had = h.alone == Some(me) || h.shared.contains(&me);
                match how {
                    How::Alone => h.alone = Some(me),
                    How::Shared if h.alone.is_none() => drop(h.shared.insert(me)),
                    How::Shared => {}
                }
                return Ok(!had);
            }
            if !wait {
                return Err(RowError::Locked);
            }
            // every waiter looks before it waits, so a circle is seen by the one that closes it
            if s.circle(me, others) {
                return Err(RowError::Deadlock);
            }
            s.waits.insert(me, (x.clone(), how));
            s = match deadline {
                Some(dl) => {
                    let now = std::time::Instant::now();
                    if now >= dl {
                        s.waits.remove(&me);
                        return Err(RowError::Other("canceling statement due to lock timeout".into()));
                    }
                    let (g, res) = self.freed.wait_timeout(s, dl - now).unwrap();
                    if res.timed_out() {
                        let mut g = g;
                        g.waits.remove(&me);
                        return Err(RowError::Other("canceling statement due to lock timeout".into()));
                    }
                    g
                }
                None => self.freed.wait(s).unwrap(),
            };
            s.waits.remove(&me);
        }
    }

    #[cfg(test)]
    pub fn idle(&self) -> bool {
        let s = self.state.lock().unwrap();
        s.held.is_empty() && s.waits.is_empty()
    }

    pub fn release(&self, me: u64, things: impl IntoIterator<Item = Thing>) {
        let mut s = self.state.lock().unwrap();
        for x in things {
            if let Some(h) = s.held.get_mut(&x) {
                h.shared.remove(&me);
                if h.alone == Some(me) {
                    h.alone = None;
                }
                if h.alone.is_none() && h.shared.is_empty() {
                    s.held.remove(&x);
                }
            }
        }
        if !s.waits.is_empty() {
            self.freed.notify_all();
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::time::Duration;

    #[test]
    fn lock_timeout_expires_cleanly() {
        let l = Locks::default();
        let x = Thing::Row(1, 42);
        assert!(l.take_timeout(1, &x, How::Alone, true, None).unwrap());
        let err = l.take_timeout(2, &x, How::Alone, true, Some(Duration::from_millis(40))).unwrap_err();
        assert!(err.to_string().contains("lock timeout"), "{err}");
        l.release(1, [x.clone()]);
        assert!(l.take_timeout(2, &x, How::Alone, true, Some(Duration::from_millis(40))).unwrap());
        l.release(2, [x]);
        assert!(l.idle());
    }
}
