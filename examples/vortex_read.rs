//! X0: the cost of reading number columns from Vortex files with no query engine on top.
//! `vortex_read <dir> <column>...` prints, per column: reading without decoding, summing with
//! Vortex's own sum on the encoded data, and decoding to plain numbers.
use futures::StreamExt;
use std::time::Instant;
use vortex::VortexSessionDefault;
use vortex::array::arrays::PrimitiveArray;
use vortex::array::{IntoArray, VortexSessionExecute};
use vortex::expr::{get_item, root};
use vortex::file::OpenOptionsSessionExt;
use vortex::io::session::RuntimeSessionExt;
use vortex::session::VortexSession;

type Res<T> = Result<T, Box<dyn std::error::Error + Send + Sync>>;

fn main() -> Res<()> {
    let a: Vec<String> = std::env::args().collect();
    let rt = tokio::runtime::Builder::new_multi_thread().enable_all().build()?;
    let mut paths: Vec<_> = std::fs::read_dir(&a[1])?.filter_map(|e| Some(e.ok()?.path())).filter(|p| p.extension().is_some_and(|x| x == "vortex")).collect();
    paths.sort();
    rt.block_on(async {
        let session = VortexSession::default().with_tokio();
        let mut files = vec![];
        for p in &paths {
            files.push(session.open_options().open_path(p.clone()).await?);
        }
        for col in &a[2..] {
            for mode in ["encoded, not decoded", "sum by Vortex", "decoded"] {
                let (mut best, mut seen) = (f64::MAX, (0usize, 0u64));
                for _ in 0..5 {
                    let t = Instant::now();
                    let mut tasks = vec![];
                    for f in &files {
                        let (f, s, col) = (f.clone(), session.clone(), col.clone());
                        tasks.push(tokio::spawn(async move {
                            let proj = get_item(col.as_str(), root()).bind(f.dtype())?.optimize_recursive()?;
                            let mut st = std::pin::pin!(f.scan()?.with_projection(proj).into_array_stream()?);
                            let mut ctx = s.create_execution_ctx();
                            let (mut rows, mut bytes) = (0usize, 0u64);
                            while let Some(x) = st.next().await {
                                let x = x?;
                                rows += x.len();
                                bytes += match mode {
                                    "decoded" => x.execute::<PrimitiveArray>(&mut ctx)?.into_array().nbytes(),
                                    "sum by Vortex" => { std::hint::black_box(vortex::aggregates::sum::sum(&x, &mut ctx)?); 0 }
                                    _ => x.nbytes(),
                                };
                            }
                            Res::Ok((rows, bytes))
                        }));
                    }
                    seen = (0, 0);
                    for t in tasks {
                        let r = t.await??;
                        seen = (seen.0 + r.0, seen.1 + r.1);
                    }
                    best = best.min(t.elapsed().as_secs_f64() * 1e3);
                }
                println!("{col:16} {mode:22} {best:8.1} ms  {} rows, {:.0} MB", seen.0, seen.1 as f64 / 1e6);
            }
        }
        Res::Ok(())
    })
}
