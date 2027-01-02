//! Release probe for `benchmark run local-cache`. One process per fresh fixture.
mod contention;
mod sql;

use std::path::Path;
use std::time::{Instant, SystemTime, UNIX_EPOCH};

use bytes::Bytes;
use casita::experimental::{
    CachePopulationSource, MetadataError, MetadataMutation, MetadataStore, Repository as Core,
    cache_population_batches, cache_population_batches_with,
};
use casita::{
    MetadataChange, MetadataCheck, MetadataCommitResult, MetadataKey, Repository, RootName,
};
use serde_json::{Value, json};

#[cfg(unix)]
fn cpu_ns() -> Option<u64> {
    use rustix::time::{ClockId, clock_gettime};
    let now = clock_gettime(ClockId::ProcessCPUTime);
    Some(now.tv_sec as u64 * 1_000_000_000 + now.tv_nsec as u64)
}

#[cfg(not(unix))]
fn cpu_ns() -> Option<u64> {
    None
}

fn written() -> Option<u64> {
    std::fs::read_to_string("/proc/self/io")
        .ok()?
        .lines()
        .find_map(|s| s.strip_prefix("write_bytes: "))?
        .parse()
        .ok()
}

fn run_queue() -> Option<u64> {
    std::fs::read_dir("/proc/self/task")
        .ok()?
        .flatten()
        .map(|t| {
            std::fs::read_to_string(t.path().join("schedstat"))
                .ok()?
                .split_whitespace()
                .nth(1)?
                .parse::<u64>()
                .ok()
        })
        .sum()
}

fn size(path: &Path, file: &str) -> u64 {
    std::fs::metadata(path.join(file))
        .map(|m| m.len())
        .unwrap_or_default()
}

struct Timer {
    start: Instant,
    unix: u128,
    cpu: Option<u64>,
    io: Option<u64>,
    queue: Option<u64>,
}

impl Timer {
    fn start() -> Self {
        Self {
            io: written(),
            queue: run_queue(),
            unix: SystemTime::now()
                .duration_since(UNIX_EPOCH)
                .unwrap()
                .as_nanos(),
            cpu: cpu_ns(),
            start: Instant::now(),
        }
    }

    fn finish(self, path: &Path, op: &str, records: usize) -> Value {
        let wall = self.start.elapsed().as_nanos();
        let cpu = cpu_ns().zip(self.cpu).map(|(b, a)| b - a);
        json!({"operation":op,"records":records,"start_unix_ns":self.unix,
            "wall_ns":wall,"cpu_ns":cpu, "queue_ns":run_queue().zip(self.queue).and_then(|(b,a)| b.checked_sub(a)),
            "write_bytes":written().zip(self.io).map(|(b,a)| b-a),
            "wal_bytes":size(path,"casita.sqlite-wal"),"database_bytes":size(path,"casita.sqlite")})
    }
}

fn key(i: usize) -> MetadataKey {
    let digest = blake3::hash(&(i as u64).to_le_bytes());
    MetadataKey::new(
        "example.eval.v1".parse().unwrap(),
        digest.as_bytes().to_vec(),
    )
}

fn name(i: usize) -> RootName {
    format!("eval/{}", blake3::hash(&(i as u64).to_le_bytes()).to_hex())
        .parse()
        .unwrap()
}

fn length(i: usize, size: usize) -> usize {
    if size != 0 {
        return size;
    }
    // Mean 832 B. A small tail of large records alongside the common tiny results.
    match i % 32 {
        0 => 8192,
        1..=4 => 2048,
        5..=9 => 640,
        _ => 320,
    }
}

fn value(i: usize, size: usize, version: u8) -> Bytes {
    let mut buffer = vec![0; length(i, size)];
    blake3::Hasher::new()
        .update(&(i as u64).to_le_bytes())
        .update(&[version])
        .finalize_xof()
        .fill(&mut buffer);
    buffer.into()
}

fn changes(i: usize, size: usize, version: u8) -> [MetadataChange; 2] {
    [
        MetadataChange::Set {
            key: key(i),
            value: value(i, size, version),
        },
        MetadataChange::RemoveRoot { name: name(i) },
    ]
}

fn memory_kib(field: &str) -> Option<u64> {
    std::fs::read_to_string("/proc/self/status")
        .ok()?
        .lines()
        .find_map(|line| {
            line.strip_prefix(field)?
                .split_whitespace()
                .next()?
                .parse()
                .ok()
        })
}

struct Fixture<'a> {
    path: &'a Path,
    count: usize,
    size: usize,
    width: usize,
    order: Vec<usize>,
    mode: &'a str,
    population: Vec<Value>,
    samples: Vec<Value>,
}

impl Fixture<'_> {
    async fn write(&mut self, repo: &Repository, operation: &str, version: u8, step: usize) {
        if matches!(
            (self.mode, operation),
            ("planned", "insert") | ("planned-all" | "lazy", "insert" | "unchanged" | "changed")
        ) {
            // The inclusive timer covers input construction for both paths, including
            // values generated while iterating. Keep the existing per-commit timers.
            let before = memory_kib("VmRSS:");
            let total = Timer::start();
            let size = self.size;
            let budget = 4 * 1024 * 1024 / if size == 0 { 3 } else { 1 };
            let loaded = std::cell::Cell::new(0);
            let timer;
            let batches: Box<dyn Iterator<Item = Vec<MetadataChange>> + '_> = if self.mode == "lazy"
            {
                let entries = (0..self.count)
                    .map(|i| CachePopulationSource {
                        key: key(i),
                        value_len: length(i, size),
                        old_root: Some(name(i)),
                        source: i,
                    })
                    .collect();
                timer = Timer::start();
                let plan = cache_population_batches_with(entries, self.width, budget, |_, i| {
                    loaded.set(loaded.get() + 1);
                    Ok::<_, MetadataError>(value(i, size, version))
                })
                .unwrap();
                Box::new(plan.map(Result::unwrap))
            } else {
                let entries = (0..self.count)
                    .map(|i| {
                        (
                            casita::MetadataRecord {
                                key: key(i),
                                value: value(i, size, version),
                            },
                            Some(name(i)),
                        )
                    })
                    .collect();
                timer = Timer::start();
                Box::new(cache_population_batches(entries, self.width, budget).unwrap())
            };
            self.samples
                .push(timer.finish(self.path, "plan", self.count));
            let planned = memory_kib("VmRSS:");
            assert_eq!(loaded.get(), 0);
            let mut published = 0;
            let mut last = None;
            for input in batches {
                for pair in input.chunks(2) {
                    let [
                        MetadataChange::Set { key, .. },
                        MetadataChange::RemoveRoot { .. },
                    ] = pair
                    else {
                        panic!("expected one root removal per record");
                    };
                    assert!(last.as_ref().is_none_or(|previous| previous < key));
                    last = Some(key.clone());
                }
                let records = input.len() / 2;
                published += records;
                if self.mode == "lazy" {
                    assert_eq!(loaded.get(), published, "loader read outside the batch");
                }
                let timer = Timer::start();
                let result = repo.commit_cache(vec![], input).await.unwrap();
                self.samples
                    .push(timer.finish(self.path, operation, records));
                assert!(matches!(result, MetadataCommitResult::Committed { .. }));
            }
            assert_eq!(published, self.count);
            let mut timing = total.finish(self.path, operation, self.count);
            timing["rss_before_kib"] = json!(before);
            timing["rss_planned_kib"] = json!(planned);
            self.population.push(timing);
            return;
        }
        let mut next = 0;
        while next < self.count {
            let mut input = Vec::new();
            let mut budget = 0;
            while next < self.count && input.len() < self.width * 2 {
                // Keep the 1% edit identical across both population orders.
                let i = if step == 1 && !self.order.is_empty() {
                    self.order[next]
                } else {
                    next
                };
                let bytes = length(i, self.size);
                // Mixed payloads model a 3:1 application compression ratio.
                let cost = if self.size == 0 { 3 * bytes } else { bytes };
                if budget + cost > 4 * 1024 * 1024 {
                    break;
                }
                budget += cost;
                input.extend(changes(i, self.size, version));
                next += step;
            }
            let n = input.len() / 2;
            let timer = Timer::start();
            let result = repo.commit_cache(vec![], input).await.unwrap();
            self.samples.push(timer.finish(self.path, operation, n));
            assert!(matches!(result, MetadataCommitResult::Committed { .. }));
        }
    }

    async fn read(&mut self, repo: &Repository, operation: &str, width: usize, version: u8) {
        let retained = if operation == "snapshot" {
            let timer = Timer::start();
            let reader = repo.metadata_reader().await.unwrap();
            self.samples.push(timer.finish(self.path, "acquire", 1));
            Some(reader)
        } else {
            None
        };
        let count = match operation {
            "verify" | "read-unchanged" | "read-changed" => self.count,
            "restart-miss" => self.count.min(width),
            _ => self.count.min(4096),
        };
        let mut elapsed = Vec::new();
        let mut cpu = 0;
        for start in (0..count).step_by(width) {
            let indices: Vec<_> = (start..count.min(start + width))
                .map(|i| match operation {
                    "miss" | "restart-miss" => i + self.count,
                    "mixed" if i % 2 == 0 => i + self.count,
                    _ => i,
                })
                .collect();
            let keys: Vec<_> = indices.iter().copied().map(key).collect();
            let before = cpu_ns();
            let timer = Instant::now();
            let got = match &retained {
                Some(reader) => reader.get(&keys).await.unwrap(),
                None => repo.get(&keys).await.unwrap(),
            };
            elapsed.push(timer.elapsed().as_nanos());
            if let Some((b, a)) = cpu_ns().zip(before) {
                cpu += b - a;
            }
            assert_eq!(got.len(), indices.len());
            for (i, actual) in indices.into_iter().zip(got) {
                let present = i < self.count && operation != "empty";
                let v = if operation == "verify" && i.is_multiple_of(100) {
                    2
                } else {
                    version
                };
                assert_eq!(
                    actual,
                    present.then(|| value(i, self.size, v)),
                    "{operation} {i}"
                );
            }
        }
        self.samples.push(json!({"operation":operation,"records":count,"width":width,
            "wall_ns":elapsed.iter().sum::<u128>(),"cpu_ns":cpu_ns().map(|_|cpu),"calls_ns":elapsed}));
    }

    // Keep the initial page layout independent of the refresh width. Start
    // each pass with an empty WAL and charge its final checkpoint separately.
    async fn refresh(mut self) -> Value {
        let repo = Repository::local(self.path).await.unwrap();
        let mut generation = repo
            .metadata_reader()
            .await
            .unwrap()
            .generation()
            .unwrap()
            .get();
        let width = self.width;
        for (operation, version) in [("insert", 0), ("unchanged", 0), ("changed", 1)] {
            self.width = if operation == "insert" { 1536 } else { width };
            let start = self.samples.len();
            self.write(&repo, operation, version, 1).await;
            generation += (self.samples.len() - start) as u64;
            let timer = Timer::start();
            repo.flush().await.unwrap();
            self.samples
                .push(timer.finish(self.path, &format!("flush-{operation}"), 1));
            let reader = repo.metadata_reader().await.unwrap();
            assert_eq!(reader.generation().unwrap().get(), generation);
            assert!(reader.roots().await.unwrap().is_empty());
            drop(reader);
            if operation == "unchanged" {
                self.read(&repo, "read-unchanged", 256, version).await;
            }
        }
        drop(repo);
        let reopened = Repository::local(self.path).await.unwrap();
        self.read(&reopened, "read-changed", 256, 1).await;
        json!({"samples":self.samples})
    }

    async fn run(mut self, held: bool) -> Value {
        let timer = Timer::start();
        let repo = Repository::local(self.path).await.unwrap();
        self.samples.push(timer.finish(self.path, "open", 1));
        self.read(&repo, "empty", 64, 0).await;
        let initial = repo
            .metadata_reader()
            .await
            .unwrap()
            .generation()
            .unwrap()
            .get();
        let old = if held {
            Some(repo.metadata_reader().await.unwrap())
        } else {
            None
        };
        self.write(&repo, "insert", 0, 1).await;
        if let Some(reader) = old {
            assert_eq!(reader.get(&[key(0)]).await.unwrap(), [None]);
            drop(reader);
        }
        let timer = Timer::start();
        drop(repo);
        self.samples.push(timer.finish(self.path, "close", 1));
        let timer = Timer::start();
        let repo = Repository::local(self.path).await.unwrap();
        self.samples.push(timer.finish(self.path, "reopen", 1));
        self.read(&repo, "restart-miss", 64, 0).await;
        self.read(&repo, "restart", 64, 0).await;
        for width in [15, 16, 17, 31, 32, 33, 64, 256, 1024] {
            for op in ["miss", "hit", "mixed", "snapshot"] {
                self.read(&repo, op, width, 0).await;
            }
        }
        self.write(&repo, "unchanged", 0, 1).await;
        self.write(&repo, "changed", 1, 1).await;
        self.write(&repo, "edit", 2, 100).await;
        self.read(&repo, "verify", 256, 1).await;
        let reader = repo.metadata_reader().await.unwrap();
        let commits = self
            .samples
            .iter()
            .filter(|s| {
                matches!(
                    s["operation"].as_str(),
                    Some("insert" | "unchanged" | "changed" | "edit")
                )
            })
            .count();
        assert_eq!(reader.generation().unwrap().get(), initial + commits as u64);
        assert!(reader.roots().await.unwrap().is_empty());
        drop(reader);
        let timer = Timer::start();
        repo.flush().await.unwrap();
        self.samples.push(timer.finish(self.path, "flush", 1));
        let timer = Timer::start();
        let trimmed = repo.trim_cache(256).await.unwrap();
        self.samples.push(timer.finish(self.path, "trim", trimmed));
        assert_eq!(trimmed, self.count.min(256));
        repo.flush().await.unwrap();
        json!({"samples":self.samples, "population":self.population, "commits":commits,"initial_generation":initial,
            "payload_bytes":(0..self.count).map(|i|length(i,self.size)).sum::<usize>()})
    }
}

async fn transition(path: &Path, n: usize) -> Value {
    let repo = Core::local(path).await.unwrap();
    let inline = || (0..n).flat_map(|i| changes(i, 256, 0)).collect();
    repo.commit_cache(vec![], inline()).await.unwrap();
    let session = repo.mutation_session().await.unwrap();
    let blob = session.stage_blob(&vec![7; 65536]).await.unwrap();
    let target = blob.record().key().clone();
    let input = (0..n)
        .flat_map(|i| {
            [
                MetadataChange::Set {
                    key: key(i),
                    value: "blob".into(),
                },
                MetadataChange::SetRoot {
                    name: name(i),
                    target: target.clone(),
                },
            ]
        })
        .collect();
    let timer = Timer::start();
    let result = session
        .publish_with_metadata(vec![blob], vec![], input)
        .await
        .unwrap();
    let first = timer.finish(path, "inline-to-blob", n);
    assert_eq!(result.roots_changed, n);
    drop(session);
    assert_eq!(repo.trim_cache(256).await.unwrap(), 0);
    // Removing names absent from a populated root and policy index.
    repo.set_root_retention(&name(0), casita::RootRetention::Evictable)
        .await
        .unwrap();
    let unrelated = (n..2 * n).flat_map(|i| changes(i, 256, 0)).collect();
    let timer = Timer::start();
    let result = repo.commit_cache(vec![], unrelated).await.unwrap();
    let absent = timer.finish(path, "unrelated-roots", n);
    assert!(matches!(result, MetadataCommitResult::Committed { .. }));
    assert_eq!(
        repo.root_retention(&name(0)).await.unwrap(),
        Some(casita::RootRetention::Evictable)
    );
    let held = repo.metadata().snapshot().await.unwrap();
    let input = inline();
    let timer = Timer::start();
    repo.commit_cache(vec![], input).await.unwrap();
    let second = timer.finish(path, "blob-to-inline", n);
    let current = repo.metadata().snapshot().await.unwrap();
    assert_eq!(
        current.generation().unwrap(),
        held.generation().unwrap() + 1
    );
    for i in 0..n {
        assert_eq!(held.root(&name(i)).await.unwrap().as_ref(), Some(&target));
        assert!(current.root(&name(i)).await.unwrap().is_none());
        assert_eq!(
            current.get(&[key(i)]).await.unwrap(),
            [Some(value(i, 256, 0))]
        );
    }
    drop((held, current));
    repo.flush().await.unwrap();
    json!({"samples":[first,absent,second]})
}

async fn controls(path: &Path, n: usize) -> Value {
    let mut samples = Vec::new();
    let inputs: Vec<_> = (0..n).map(|i| changes(i, 0, 0)).collect();
    for sorted in [false, true] {
        let mut changes: Vec<_> = inputs.iter().flatten().cloned().collect();
        if sorted {
            changes.sort_unstable_by(|a, b| match (a, b) {
                (MetadataChange::Set { key: x, .. }, MetadataChange::Set { key: y, .. }) => {
                    x.cmp(y)
                }
                (
                    MetadataChange::RemoveRoot { name: x },
                    MetadataChange::RemoveRoot { name: y },
                ) => x.cmp(y),
                (MetadataChange::Set { .. }, _) => std::cmp::Ordering::Less,
                _ => std::cmp::Ordering::Greater,
            });
        }
        let timer = Timer::start();
        let mutation = MetadataMutation::with_metadata(vec![], changes).unwrap();
        samples.push(timer.finish(
            path,
            if sorted {
                "validate-sorted"
            } else {
                "validate"
            },
            n,
        ));
        std::hint::black_box(mutation);
    }
    let timer = Timer::start();
    for [change, _] in &inputs {
        if let MetadataChange::Set { value, .. } = change {
            std::hint::black_box(blake3::hash(value));
        }
    }
    samples.push(timer.finish(path, "hash", n));
    let repo = Repository::local(path).await.unwrap();
    let lock = tokio::sync::Mutex::new(());
    for op in [
        "lock",
        "spawn",
        "disk",
        "snapshot-open",
        "empty-get",
        "empty-write",
    ] {
        let timer = Timer::start();
        for _ in 0..32 {
            match op {
                "lock" => drop(lock.lock().await),
                "spawn" => tokio::task::spawn_blocking(|| ()).await.unwrap(),
                "disk" => {
                    std::hint::black_box(fs4::statvfs(path).unwrap());
                }
                "snapshot-open" => drop(repo.metadata_reader().await.unwrap()),
                "empty-get" => assert!(repo.get(&[]).await.unwrap().is_empty()),
                _ => assert!(matches!(
                    repo.commit_cache(vec![], vec![]).await.unwrap(),
                    MetadataCommitResult::Committed { .. }
                )),
            }
        }
        samples.push(timer.finish(path, op, 32));
    }
    for op in ["no-roots", "same-no-roots", "with-roots", "conditional"] {
        let checks = if op == "conditional" {
            vec![MetadataCheck::Record {
                key: key(n),
                expected: None,
            }]
        } else {
            vec![]
        };
        let input = inputs
            .iter()
            .flat_map(|pair| {
                pair.iter()
                    .take(if op.ends_with("no-roots") { 1 } else { 2 })
            })
            .cloned()
            .collect();
        let timer = Timer::start();
        let outcome = repo.commit_cache(checks, input).await.unwrap();
        samples.push(timer.finish(path, op, n));
        assert!(matches!(outcome, MetadataCommitResult::Committed { .. }));
    }
    assert_eq!(
        repo.get(&[key(0), key(n)]).await.unwrap(),
        [Some(value(0, 0, 0)), None]
    );
    repo.flush().await.unwrap();
    drop(repo);
    for _ in 0..4 {
        let timer = Timer::start();
        let repo = Repository::local(path).await.unwrap();
        samples.push(timer.finish(path, "repeat-open", 1));
        assert_eq!(repo.get(&[key(0)]).await.unwrap(), [Some(value(0, 0, 0))]);
    }
    json!({"samples":samples})
}

#[tokio::main(flavor = "current_thread")]
async fn main() {
    let args: Vec<_> = std::env::args().skip(1).collect();
    let path = Path::new(&args[0]);
    let n: usize = args[2].parse().unwrap();
    let size = args[3].parse().unwrap();
    let width = args[4].parse().unwrap();
    assert!(n > 0 && size <= 16384 && (1..=2048).contains(&width));
    let mut result = match args[1].as_str() {
        "sql" => sql::run(path, n.is_multiple_of(2)).await,
        "lookup" => sql::lookup::run(path, n.is_multiple_of(2)).await,
        "child" | "threads" | "processes" => contention::run(path, n, &args[1]).await,
        "controls" => controls(path, n).await,
        "transition" => transition(path, n).await,
        "cache" | "held" | "sorted" | "planned" | "planned-all" | "refresh" | "lazy" => {
            let mut samples = Vec::new();
            let mut order = Vec::new();
            if args[1] == "sorted" {
                let timer = Timer::start();
                order.extend(0..n);
                order.sort_by_cached_key(|&i| *blake3::hash(&(i as u64).to_le_bytes()).as_bytes());
                samples.push(timer.finish(path, "sort-input", n));
            }
            let fixture = Fixture {
                path,
                count: n,
                size,
                width,
                order,
                mode: &args[1],
                population: Vec::new(),
                samples,
            };
            if args[1] == "refresh" {
                fixture.refresh().await
            } else {
                fixture.run(args[1] == "held").await
            }
        }
        _ => panic!("unknown fixture"),
    };
    result["peak_rss_kib"] = json!(memory_kib("VmHWM:"));
    result["correctness"] = json!("passed");
    println!("{result}");
}
