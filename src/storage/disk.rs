//! Renames and deletions of data files, and, in tests, a record of all that is done to the disk.
//!
//! Outside tests these are `std::fs`'s functions and nothing else. In tests a recorded directory
//! (`Record`) keeps every write, sync, rename and deletion in order; `Record::cut` makes the
//! directory as a power cut at some moment could have left it: what was synced is there, what was
//! not is there, missing, cut in the middle, or has only some of its 512-byte sectors.

use std::io::Result;
use std::path::Path;

pub fn rename(a: &Path, b: &Path) -> Result<()> {
    #[cfg(test)]
    test::whole(a);
    let r = std::fs::rename(a, b);
    #[cfg(test)]
    if r.is_ok() {
        test::note(b, |p| test::Op::Rename(a.to_path_buf(), p));
    }
    r
}

pub fn remove_file(p: impl AsRef<Path>) -> Result<()> {
    let r = std::fs::remove_file(p.as_ref());
    #[cfg(test)]
    if r.is_ok() {
        test::note(p.as_ref(), test::Op::Remove);
    }
    r
}

pub fn remove_dir_all(p: impl AsRef<Path>) -> Result<()> {
    let r = std::fs::remove_dir_all(p.as_ref());
    #[cfg(test)]
    test::note(p.as_ref(), test::Op::RemoveDir);
    r
}

/// `p` was opened to append to it (made, if it was not there).
#[inline]
pub fn opened(_p: &Path) {
    #[cfg(test)]
    test::note(_p, test::Op::Open);
}

#[inline]
pub fn appended(_p: &Path, _b: &[u8]) {
    #[cfg(test)]
    test::note(_p, |p| test::Op::Append(p, _b.to_vec()));
}

/// What is in `p` now replaces what was (it was made anew, or cut).
#[inline]
pub fn written(_p: &Path) {
    #[cfg(test)]
    test::whole(_p);
}

/// All of `p` was synced; also of a file that is about to be renamed to `p`.
#[inline]
pub fn synced(_p: &Path) {
    #[cfg(test)]
    test::note(_p, test::Op::Sync);
}

#[inline]
pub fn dir_synced(_p: &Path) {
    #[cfg(test)]
    test::note(_p, test::Op::SyncDir);
}

#[cfg(test)]
pub mod test {
    use std::collections::{BTreeMap, HashMap, HashSet};
    use std::path::{Path, PathBuf};
    use std::sync::{Arc, Mutex};

    #[derive(Clone, Debug)]
    pub enum Op {
        Open(PathBuf),
        Append(PathBuf, Vec<u8>),
        Whole(PathBuf, Arc<Vec<u8>>),
        Sync(PathBuf),
        SyncDir(PathBuf),
        Rename(PathBuf, PathBuf),
        Remove(PathBuf),
        RemoveDir(PathBuf),
        /// The user was told that this is kept.
        Told(u64),
    }

    type Ops = Arc<Mutex<Vec<Op>>>;
    static ALL: Mutex<Vec<(PathBuf, Ops)>> = Mutex::new(Vec::new());

    pub fn note(p: &Path, op: impl FnOnce(PathBuf) -> Op) {
        let all = ALL.lock().unwrap();
        if let Some((_, o)) = all.iter().find(|(d, _)| p.starts_with(d)) {
            o.lock().unwrap().push(op(p.to_path_buf()));
        }
    }

    pub fn whole(p: &Path) {
        if ALL.lock().unwrap().iter().any(|(d, _)| p.starts_with(d))
            && let Ok(b) = std::fs::read(p)
        {
            note(p, |p| Op::Whole(p, Arc::new(b)));
        }
    }

    pub struct Rng(pub u64);
    impl Rng {
        pub fn next(&mut self) -> u64 {
            self.0 = self.0.wrapping_add(0x9e3779b97f4a7c15);
            let mut z = self.0;
            z = (z ^ (z >> 30)).wrapping_mul(0xbf58476d1ce4e5b9);
            z = (z ^ (z >> 27)).wrapping_mul(0x94d049bb133111eb);
            z ^ (z >> 31)
        }
        pub fn below(&mut self, n: usize) -> usize {
            (self.next() % n.max(1) as u64) as usize
        }
    }

    /// Everything done under a directory since `new`.
    pub struct Record {
        pub dir: PathBuf,
        ops: Ops,
        first: BTreeMap<PathBuf, Vec<u8>>,
    }

    fn files(dir: &Path, out: &mut BTreeMap<PathBuf, Vec<u8>>) {
        for e in std::fs::read_dir(dir).into_iter().flatten().flatten() {
            if e.path().is_dir() {
                files(&e.path(), out);
            } else {
                out.insert(e.path(), std::fs::read(e.path()).unwrap());
            }
        }
    }

    #[derive(Clone, Default)]
    struct File {
        data: Vec<u8>,
        /// So much of it is safe, whatever comes after.
        safe: usize,
        /// What it held safely before it was written anew.
        before: Option<Vec<u8>>,
    }

    impl Record {
        /// What is in `dir` now is taken as safe.
        pub fn new(dir: &Path) -> Record {
            let mut first = BTreeMap::new();
            files(dir, &mut first);
            let ops: Ops = Default::default();
            ALL.lock().unwrap().push((dir.to_path_buf(), ops.clone()));
            Record { dir: dir.to_path_buf(), ops, first }
        }

        pub fn told(&self, n: u64) {
            self.ops.lock().unwrap().push(Op::Told(n));
        }

        pub fn len(&self) -> usize {
            self.ops.lock().unwrap().len()
        }

        /// Makes `to` as `dir` may be after a power cut following the first `at` operations.
        /// Returns what the user had been told by then.
        pub fn cut(&self, at: usize, to: &Path, r: &mut Rng) -> HashSet<u64> {
            let ops: Vec<Op> = self.ops.lock().unwrap()[..at].to_vec();
            let mut told = HashSet::new();
            let mut all: Vec<File> = Vec::new();
            // names as programs see them, names on the disk, and changes of names between both
            let mut seen: HashMap<PathBuf, usize> = HashMap::new();
            for (p, b) in &self.first {
                seen.insert(p.clone(), all.len());
                all.push(File { data: b.clone(), safe: b.len(), before: None });
            }
            let mut kept = seen.clone();
            #[derive(Clone)]
            enum Name {
                Put(PathBuf, usize),
                Move(PathBuf, PathBuf, usize),
                Gone(PathBuf),
            }
            let mut waiting: Vec<(PathBuf, Name)> = Vec::new(); // (its directory)
            let mut early: HashSet<PathBuf> = HashSet::new();
            let up = |p: &Path| p.parent().unwrap_or(p).to_path_buf();
            let apply = |kept: &mut HashMap<PathBuf, usize>, n: &Name| match n {
                Name::Put(p, i) => drop(kept.insert(p.clone(), *i)),
                Name::Move(a, b, i) => {
                    kept.remove(a);
                    kept.insert(b.clone(), *i);
                }
                Name::Gone(p) => drop(kept.remove(p)),
            };
            for op in ops {
                match op {
                    Op::Told(n) => drop(told.insert(n)),
                    Op::Open(p) => {
                        if !seen.contains_key(&p) {
                            all.push(File::default());
                            seen.insert(p.clone(), all.len() - 1);
                            waiting.push((up(&p), Name::Put(p, all.len() - 1)));
                        }
                    }
                    Op::Append(p, b) => {
                        let i = *seen.get(&p).unwrap_or_else(|| panic!("written, and never opened: {}", p.display()));
                        all[i].data.extend_from_slice(&b);
                    }
                    Op::Whole(p, b) => match seen.get(&p) {
                        Some(&i) if all[i].data == *b => {}
                        // (cut shorter: what stays of it is as safe as before)
                        Some(&i) if all[i].data.starts_with(&b) => {
                            let f = &mut all[i];
                            f.before.get_or_insert_with(|| f.data[..f.safe].to_vec());
                            f.safe = f.safe.min(b.len());
                            f.data.truncate(b.len());
                        }
                        Some(&i) => {
                            let f = &mut all[i];
                            let was = f.before.take().unwrap_or_else(|| f.data[..f.safe].to_vec());
                            *f = File { data: b.to_vec(), safe: 0, before: Some(was) };
                        }
                        None => {
                            all.push(File { data: b.to_vec(), ..Default::default() });
                            seen.insert(p.clone(), all.len() - 1);
                            waiting.push((up(&p), Name::Put(p, all.len() - 1)));
                        }
                    },
                    Op::Sync(p) => match seen.get(&p) {
                        Some(&i) => {
                            all[i].safe = all[i].data.len();
                            all[i].before = None;
                        }
                        None => drop(early.insert(p)),
                    },
                    Op::Rename(a, b) => {
                        let Some(i) = seen.remove(&a) else { panic!("renamed, and never written: {}", a.display()) };
                        if early.remove(&b) {
                            all[i].safe = all[i].data.len();
                            all[i].before = None;
                        }
                        seen.insert(b.clone(), i);
                        waiting.push((up(&b), Name::Move(a, b, i)));
                    }
                    Op::Remove(p) => {
                        seen.remove(&p);
                        waiting.push((up(&p), Name::Gone(p)));
                    }
                    Op::RemoveDir(d) => {
                        let inside: Vec<PathBuf> = seen.keys().filter(|p| p.starts_with(&d)).cloned().collect();
                        for p in inside {
                            seen.remove(&p);
                            waiting.push((up(&p), Name::Gone(p)));
                        }
                    }
                    Op::SyncDir(d) => {
                        let (now, later): (Vec<_>, Vec<_>) = waiting.into_iter().partition(|w| w.0 == d);
                        now.iter().for_each(|w| apply(&mut kept, &w.1));
                        waiting = later;
                    }
                }
            }
            // in each directory, the first so many changes reached the disk
            let mut left: HashMap<PathBuf, usize> = HashMap::new();
            for (d, _) in &waiting {
                *left.entry(d.clone()).or_default() += 1;
            }
            let mut dirs: Vec<_> = left.keys().cloned().collect();
            dirs.sort();
            for d in dirs {
                let n = left[&d];
                left.insert(d, r.below(n + 1));
            }
            for (d, n) in &waiting {
                let l = left.get_mut(d).unwrap();
                if *l > 0 {
                    *l -= 1;
                    apply(&mut kept, n);
                }
            }
            let mut names: Vec<_> = kept.into_iter().collect();
            names.sort();
            for (p, i) in names {
                let f = &all[i];
                let mut b = f.data[..f.safe].to_vec();
                let rest = &f.data[f.safe..];
                match (r.below(5), &f.before) {
                    (0 | 1, Some(old)) => b = old.clone(),
                    (0, _) => {}
                    (1, _) => b.extend_from_slice(&rest[..r.below(rest.len() + 1)]),
                    (2, _) => b.extend_from_slice(rest),
                    // the file's length arrived, some of its sectors did not
                    (how, _) => {
                        let mut at = 0;
                        while at < rest.len() {
                            let n = (512 - (f.safe + at) % 512).min(rest.len() - at);
                            if r.below(2) == 0 {
                                b.extend_from_slice(&rest[at..at + n]);
                            } else if how == 3 {
                                b.resize(b.len() + n, 0);
                            } else {
                                b.extend((0..n).map(|_| r.next() as u8));
                            }
                            at += n;
                        }
                    }
                }
                let q = to.join(p.strip_prefix(&self.dir).unwrap());
                std::fs::create_dir_all(q.parent().unwrap()).unwrap();
                std::fs::write(q, b).unwrap();
            }
            told
        }
    }

    impl Drop for Record {
        fn drop(&mut self) {
            ALL.lock().unwrap().retain(|x| !Arc::ptr_eq(&x.1, &self.ops));
        }
    }
}
