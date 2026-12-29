//! Fresh-process probe for `benchmark run bulk-closure`. Only the measured
//! future contributes traversal counters, excluding setup, GC and readback.
use super::*;
use std::cell::RefCell;
use std::sync::{Mutex, OnceLock};
use std::time::Instant;

#[derive(Default)]
struct Metrics {
    phases: BTreeMap<&'static str, (u64, u64, u64)>,
    bytes: u64,
    writers: BTreeMap<String, u64>,
    per_root: bool,
    point_links: bool,
    skip_walk_timers: bool,
}

pub(super) fn per_root() -> bool {
    METRICS.try_with(|m| m.borrow().per_root).unwrap_or(false)
}

pub(super) fn point_links() -> bool {
    METRICS
        .try_with(|m| m.borrow().point_links)
        .unwrap_or(false)
}

#[cfg(target_os = "linux")]
fn process_ns() -> u64 {
    let time = rustix::time::clock_gettime(rustix::time::ClockId::ProcessCPUTime);
    time.tv_sec as u64 * 1_000_000_000 + time.tv_nsec as u64
}

type Repo = Repository<Arc<dyn BlobGc>, Arc<dyn MetadataStore>>;
type Writer<'a> = MutationSession<'a, Arc<dyn BlobGc>, Arc<dyn MetadataStore>>;

tokio::task_local!(static METRICS: RefCell<Metrics>);

pub(super) fn count_bytes(bytes: usize) {
    let _ = METRICS.try_with(|m| m.borrow_mut().bytes += bytes as u64);
}

pub(crate) struct Phase(&'static str, usize, Instant);

pub(crate) fn phase(name: &'static str, items: usize) -> Option<Phase> {
    METRICS
        .try_with(|m| {
            if m.borrow().skip_walk_timers
                && matches!(
                    name,
                    "queue" | "reachable" | "proof_lookup" | "proof_update"
                )
            {
                return None;
            }
            Some(Phase(name, items, Instant::now()))
        })
        .ok()
        .flatten()
}

impl Drop for Phase {
    fn drop(&mut self) {
        let Self(name, items, start) = *self;
        let elapsed = start.elapsed().as_nanos() as u64;
        let _ = METRICS.try_with(|m| {
            let mut m = m.borrow_mut();
            let entry = m.phases.entry(name).or_default();
            entry.0 += elapsed;
            entry.1 += 1;
            entry.2 += items as u64;
        });
    }
}

// Preparation continues in a lease task and on blocking workers. The
// ignored probe runs alone in a fresh process, so record these phases
// across threads only during the measured window, including concurrent GC.
type PayloadTimes = BTreeMap<&'static str, (u64, u64, usize)>;
static PAYLOAD_TIMES: OnceLock<Mutex<Option<PayloadTimes>>> = OnceLock::new();

pub(crate) struct PayloadPhase(&'static str, Instant, usize);

impl PayloadPhase {
    pub(crate) fn record_bytes(&mut self, bytes: usize) {
        self.2 = bytes;
    }
}

pub(crate) fn time_payload_phase(name: &'static str) -> Option<PayloadPhase> {
    PAYLOAD_TIMES
        .get()
        .map(|_| PayloadPhase(name, Instant::now(), 0))
}

impl Drop for PayloadPhase {
    fn drop(&mut self) {
        let elapsed = self.1.elapsed().as_nanos() as u64;
        if let Some(times) = PAYLOAD_TIMES.get().unwrap().lock().unwrap().as_mut() {
            let entry = times.entry(self.0).or_default();
            entry.0 += elapsed;
            entry.1 += 1;
            entry.2 += self.2;
        }
    }
}

async fn measure<T>(repo: &Repo, work: impl Future<Output = T>) -> T {
    measure_bulk(Some(repo), work).await
}

async fn measure_bulk<T>(repo: Option<&Repo>, work: impl Future<Output = T>) -> T {
    let per_root = std::env::var_os("CASITA_BULK_PER_ROOT").is_some();
    METRICS
        .scope(
            RefCell::new(Metrics {
                per_root,
                point_links: std::env::var_os("CASITA_BULK_POINT_LINKS").is_some(),
                skip_walk_timers: std::env::var_os("CASITA_BULK_SKIP_WALK_TIMERS").is_some(),
                ..Default::default()
            }),
            async {
                let payload = PAYLOAD_TIMES.get_or_init(Mutex::default);
                *payload.lock().unwrap() = Some(BTreeMap::new());
                #[cfg(target_os = "linux")]
                let sampler = std::env::var("CASITA_BULK_CASE")
                    .ok()
                    .filter(|case| case.starts_with("writers-"))
                    .and_then(|_| descriptor_sampler());
                let before = repo.map(Repository::publication_profile);
                #[cfg(target_os = "linux")]
                let cpu = process_ns();
                let start = Instant::now();
                let value = work.await;
                let elapsed = start.elapsed().as_nanos() as u64;
                let after = repo.map(Repository::publication_profile);
                let mut metrics = BTreeMap::new();
                #[cfg(target_os = "linux")]
                metrics.insert("cpu_ns".to_string(), process_ns() - cpu);
                #[cfg(target_os = "linux")]
                if let Some(finish) = sampler {
                    let (initial, peak) = finish();
                    metrics.insert("fd_initial".into(), initial);
                    metrics.insert("fd_peak_sampled".into(), peak);
                }
                for (name, (ns, calls, bytes)) in payload.lock().unwrap().take().unwrap() {
                    metrics.insert(format!("{name}_ns"), ns);
                    metrics.insert(format!("{name}_calls"), calls);
                    if bytes != 0 {
                        metrics.insert(format!("{name}_bytes"), bytes as u64);
                    }
                }
                let recorded = METRICS.with(|m| m.take());
                metrics.insert("payload_bytes".to_string(), recorded.bytes);
                for (name, (ns, calls, items)) in recorded.phases {
                    metrics.insert(format!("{name}_ns"), ns);
                    metrics.insert(format!("{name}_calls"), calls);
                    metrics.insert(format!("{name}_items"), items);
                }
                metrics.extend(recorded.writers);
                metrics.insert("wall_ns".to_string(), elapsed);
                if let Some((before, after)) = before.zip(after) {
                    for (i, phase) in PUBLICATION_PHASES.iter().enumerate() {
                        metrics.insert(format!("{phase}_ns"), after.nanos[i] - before.nanos[i]);
                        metrics.insert(format!("{phase}_calls"), after.calls[i] - before.calls[i]);
                    }
                }
                println!("bulk {}", serde_json::to_string(&metrics).unwrap());
                value
            },
        )
        .await
}

pub(crate) fn writer_case() -> (usize, String) {
    let case = std::env::var("CASITA_BULK_CASE").unwrap();
    if let Some(rest) = case.strip_prefix("writers-") {
        let (writers, shape) = rest.split_once('-').unwrap();
        let writers = writers.parse().unwrap();
        assert!((1..=8).contains(&writers));
        (writers, shape.to_owned())
    } else {
        (1, case)
    }
}

// Recent Linux kernels report the open descriptor count as the size of
// /proc/self/fd. Sampling this way does not consume another descriptor,
// even when testing close to RLIMIT_NOFILE. The peak is a lower bound.
#[cfg(target_os = "linux")]
fn descriptor_sampler() -> Option<impl FnOnce() -> (u64, u64)> {
    let count = || std::fs::metadata("/proc/self/fd").ok().map(|m| m.len());
    let initial = count().filter(|n| *n > 0)?;
    let (tx, rx) = std::sync::mpsc::channel::<()>();
    let thread = std::thread::spawn(move || {
        let mut peak = initial;
        while let Err(std::sync::mpsc::RecvTimeoutError::Timeout) =
            rx.recv_timeout(std::time::Duration::from_micros(500))
        {
            peak = peak.max(count().unwrap_or_default());
        }
        (initial, peak)
    });
    Some(move || {
        drop(tx);
        thread.join().unwrap()
    })
}

pub(crate) async fn measure_writers<F: Future>(
    mut work: impl ExactSizeIterator<Item = F>,
) -> Vec<F::Output> {
    if work.len() == 1
        && !std::env::var("CASITA_BULK_CASE")
            .unwrap()
            .starts_with("writers-")
    {
        return vec![measure_bulk(None, work.next().unwrap()).await];
    }
    measure_bulk(None, async {
        // Use the same start for every writer so queueing behind siblings
        // is included. join_all polls them under the same phase recorder.
        let start = Instant::now();
        futures::future::join_all(work.enumerate().map(|(i, job)| async move {
            let result = job.await;
            let ns = start.elapsed().as_nanos() as u64;
            METRICS.with(|m| m.borrow_mut().writers.insert(format!("writer_{i}_ns"), ns));
            result
        }))
        .await
    })
    .await
}

fn file(blob: &StagedObject<'_>) -> Node {
    Node::File {
        digest: blob.record().payload(),
        size: blob.record().payload_size(),
        executable: false,
    }
}

fn directory(entries: Vec<(String, Node)>) -> Directory {
    Directory::try_from_iter(
        entries
            .into_iter()
            .map(|(name, node)| (PathComponent::try_from(name.as_str()).unwrap(), node)),
    )
    .unwrap()
}

async fn envelopes<'a>(
    session: &'a Writer<'_>,
    n: usize,
    shared: bool,
    staged: bool,
    prefix: usize,
) -> (Vec<StagedObject<'a>>, BTreeSet<ObjectKey>) {
    let mut objects = Vec::new();
    let mut children = Vec::new();
    for index in 0..if shared { 1 } else { n } {
        let blob = session
            .stage_blob(format!("object-{prefix}-{index}").as_bytes())
            .await
            .unwrap();
        children.push(file(&blob));
        objects.push(blob);
    }
    if !staged {
        session
            .publish_filesystem_constructed(std::mem::take(&mut objects), vec![])
            .await
            .unwrap();
    }
    let mut targets = BTreeSet::new();
    for i in 0..n {
        let tree = directory(vec![(
            format!("out-{i}"),
            children[i % children.len()].clone(),
        )]);
        let root = session.stage_directory(&tree).await.unwrap();
        assert!(targets.insert(root.record().key().clone()));
        objects.push(root);
    }
    (objects, targets)
}

async fn check(repo: &Repo, targets: &BTreeSet<ObjectKey>, objects: usize) {
    let snapshot = repo.metadata().snapshot().await.unwrap();
    let keys: Vec<_> = targets.iter().cloned().collect();
    assert_eq!(
        snapshot.validated_closures(&keys).await.unwrap(),
        vec![true; keys.len()]
    );
    drop(snapshot);
    let hold = repo.retention_hold().await.unwrap();
    for key in targets {
        assert_eq!(
            hold.verify_closure(key).await.unwrap(),
            ClosureStatus::Complete { objects }
        );
    }
}

fn tree_node(tree: &Directory) -> Node {
    Node::Directory {
        digest: tree.digest(),
        size: tree.size(),
    }
}

// Deterministic runtime shape. One large library tree plus five smaller
// dependencies total 996 distinct files and 163 directories.
async fn runtime<'a>(
    session: &'a Writer<'_>,
    objects: &mut Vec<StagedObject<'a>>,
    index: usize,
) -> Node {
    let (files, groups, bytes) = if index == 0 {
        (946, 147, 35_073_152)
    } else {
        (10, 2, 2_631_987)
    };
    let mut entries = Vec::new();
    for group in 0..groups {
        let mut contents = Vec::new();
        for i in (group..files).step_by(groups) {
            let mut data = vec![0; bytes / files];
            blake3::Hasher::new()
                .update(format!("lib-{index}-{i}").as_bytes())
                .finalize_xof()
                .fill(&mut data);
            let blob = session.stage_blob(&data).await.unwrap();
            contents.push((format!("lib{i}.so"), file(&blob)));
            objects.push(blob);
        }
        let dir = directory(contents);
        entries.push((format!("lib-{group}"), tree_node(&dir)));
        objects.push(session.stage_directory(&dir).await.unwrap());
    }
    let dir = directory(entries);
    objects.push(session.stage_directory(&dir).await.unwrap());
    tree_node(&dir)
}

async fn linked<'a>(
    session: &'a Writer<'_>,
    mut links: Vec<ObjectKey>,
    body: String,
) -> StagedObject<'a> {
    links.sort();
    let data = crate::LinkedObject::encode(&links, body.as_bytes()).unwrap();
    session
        .stage_object(crate::LinkedObject::key(&data).unwrap(), &data)
        .await
        .unwrap()
}

// Model the publication boundary after NAR decoding. Keep at most 16 input
// trees in a constructed batch. The last nine envelopes accompany the actions.
async fn project(session: &Writer<'_>, group: usize) -> Vec<(RootName, ObjectKey)> {
    let mut trees = Vec::new();
    let mut pending = Vec::new();
    for start in (0..409).step_by(16) {
        let mut objects = Vec::new();
        for i in start..(start + 16).min(409) {
            let node = if i < 403 {
                let mut data = [0; 928];
                blake3::Hasher::new()
                    .update(format!("regular-{i}").as_bytes())
                    .finalize_xof()
                    .fill(&mut data);
                let blob = session.stage_blob(&data).await.unwrap();
                let node = file(&blob);
                objects.push(blob);
                node
            } else {
                runtime(session, &mut objects, i - 403).await
            };
            let root = session
                .stage_directory(&directory(vec![("root".into(), node)]))
                .await
                .unwrap();
            trees.push(root.record().key().clone());
            pending.push(root);
        }
        session
            .publish_filesystem_constructed(objects, vec![])
            .await
            .unwrap();
        if pending.len() == group || start + 16 == 400 {
            let keys = pending.iter().map(|o| o.record().key().clone()).collect();
            session
                .publish_closures(std::mem::take(&mut pending), keys)
                .await
                .unwrap();
        }
    }
    let mut roots = Vec::new();
    for i in 0..202 {
        let links = if i == 201 {
            trees[402..].to_vec()
        } else {
            trees[2 * i..2 * i + 2].to_vec()
        };
        let manifest = linked(session, links, format!("manifest-{i}")).await;
        let binding = linked(
            session,
            vec![manifest.record().key().clone()],
            format!("action-{i}"),
        )
        .await;
        roots.push((
            format!("action/{i}").parse::<RootName>().unwrap(),
            binding.record().key().clone(),
        ));
        pending.extend([manifest, binding]);
    }
    let mut batch = RootBatch::new();
    for (name, target) in &roots {
        batch.expect(name.clone(), None).set_with_retention(
            name.clone(),
            target.clone(),
            RootRetention::Evictable,
        );
    }
    let ConditionalPublishResult::Committed(commit) =
        session.publish_root_batch(pending, batch).await.unwrap()
    else {
        panic!("unexpected conflict")
    };
    assert_eq!(commit.roots_changed, 202);
    roots
}

async fn application(repo: &Repo, case: &str) {
    let session = repo.mutation_session().await.unwrap();
    if case == "glibc" {
        let mut objects = Vec::new();
        runtime(&session, &mut objects, 0).await;
        let key = objects.last().unwrap().record().key().clone();
        measure(
            repo,
            session.publish_closures(objects, BTreeSet::from([key.clone()])),
        )
        .await
        .unwrap();
        assert_eq!(
            repo.verify_closure(&key).await.unwrap(),
            ClosureStatus::Complete { objects: 1094 }
        );
    } else {
        let roots = measure(
            repo,
            project(&session, if case == "project16" { 16 } else { 512 }),
        )
        .await;
        let hold = repo.retention_hold().await.unwrap();
        for (i, (name, key)) in roots.iter().enumerate() {
            assert_eq!(
                hold.snapshot().root(name).await.unwrap().as_ref(),
                Some(key)
            );
            assert_eq!(
                hold.verify_closure(key).await.unwrap(),
                ClosureStatus::Complete {
                    objects: if i < 201 { 6 } else { 2 + 7 + 1 + 996 + 163 }
                }
            );
        }
    }
}

async fn shared_fanout<'a>(
    session: &'a Writer<'_>,
    width: usize,
    n: usize,
) -> (Vec<StagedObject<'a>>, BTreeSet<ObjectKey>) {
    let mut files = Vec::new();
    let mut entries = Vec::new();
    for i in 0..width {
        let blob = session.stage_blob(&i.to_le_bytes()).await.unwrap();
        entries.push((format!("file-{i}"), file(&blob)));
        files.push(blob);
    }
    session.publish_unrooted(files).await.unwrap();
    let mut targets = BTreeSet::new();
    let mut roots = Vec::new();
    for i in 0..n {
        entries[0].0 = format!("root-{i}");
        let root = session
            .stage_directory(&directory(entries.clone()))
            .await
            .unwrap();
        assert!(targets.insert(root.record().key().clone()));
        roots.push(root);
    }
    (roots, targets)
}

async fn run(repo: &Repo, case: &str, n: usize) {
    let session = repo.mutation_session().await.unwrap();
    if let Some(width) = case.strip_prefix("shared-fanout-") {
        let width: usize = width.parse().unwrap();
        let (roots, targets) = shared_fanout(&session, width, n).await;
        let commit = measure(repo, session.publish_closures(roots, targets.clone()))
            .await
            .unwrap();
        assert_eq!(commit.objects_inserted, n);
        check(repo, &targets, width + 1).await;
    } else if case == "concurrent" {
        let anchor = session.stage_blob(b"anchor").await.unwrap();
        let key = anchor.record().key().clone();
        session
            .publish_rooted(vec![anchor], "anchor".parse().unwrap(), key.clone())
            .await
            .unwrap();
        let mut targets = BTreeSet::new();
        let writers = futures::future::join_all((0..4).map(|_| repo.mutation_session())).await;
        let mut batches = Vec::new();
        for (i, writer) in writers.iter().enumerate() {
            let writer = writer.as_ref().unwrap();
            let (objects, keys) = envelopes(writer, n, false, false, i).await;
            targets.extend(keys.clone());
            batches.push(writer.publish_closures(objects, keys));
        }
        let (commits, read, gc) = tokio::join!(
            measure(repo, futures::future::join_all(batches)),
            repo.verify_closure(&key),
            repo.collect()
        );
        for commit in commits {
            assert_eq!(commit.unwrap().objects_inserted, n);
        }
        assert_eq!(read.unwrap(), ClosureStatus::Complete { objects: 1 });
        assert_eq!(gc.unwrap().removed.logical_objects, 0);
        check(repo, &targets, 2).await;
    } else {
        let staged = case.contains("staged");
        let shared = case.contains("shared");
        if case.contains("populated") {
            let (objects, targets) = envelopes(&session, 512, false, true, 1).await;
            session.publish_closures(objects, targets).await.unwrap();
        }
        let (objects, targets) = envelopes(&session, n, shared, staged, 0).await;
        let expected = objects.len();
        let commits = measure(repo, async {
            let mut staged = objects.into_iter();
            let mut inserted = 0;
            let prefix = expected - n;
            for start in (0..n).step_by(512) {
                let objects: Vec<_> = staged
                    .by_ref()
                    .take(512 + if start == 0 { prefix } else { 0 })
                    .collect();
                let keys = objects
                    .iter()
                    .map(|o| o.record().key())
                    .filter(|k| targets.contains(k))
                    .cloned()
                    .collect();
                inserted += session
                    .publish_closures(objects, keys)
                    .await
                    .unwrap()
                    .objects_inserted;
            }
            inserted
        })
        .await;
        assert_eq!(commits, expected);
        check(repo, &targets, 2).await;
    }
}

// Hold the directory shape fixed while crossing the first Bao block.
// The larger batches also cross the sidecar index leaf capacity.
async fn bao_publication(repo: Repo, path: &Path, case: &str) {
    let (kind, value) = case.strip_prefix("bao-").unwrap().rsplit_once('-').unwrap();
    let value = value.parse::<usize>().unwrap();
    let (count, size, edits) = match kind {
        "cold" | "populated" => (1, value, 0),
        "files" | "warm" => (value, 16385, 0),
        "nodes" => (129, 16385, 0),
        "edit" | "edit-warm" => (value, 16385, 1),
        "replace" => (129, 16385, value),
        _ => unreachable!(),
    };
    if matches!(kind, "warm" | "edit-warm") {
        warm_prefix(path, "bao-indexes");
    }
    let session = repo.mutation_session().await.unwrap();
    let mut expected = Vec::new();
    if kind == "populated" {
        let bytes = vec![42; 16385];
        let seed = session.stage_blob(&bytes).await.unwrap();
        expected.push((seed.record().key().clone(), bytes));
        session.publish_unrooted(vec![seed]).await.unwrap();
    }
    let mut entries = Vec::new();
    let mut objects = Vec::new();
    let mut seeds = 0_u64..;
    let mut previous = None;
    for i in 0..count + edits {
        if i == count {
            // Keep the original root live. Replacing a file adds a new
            // content ID without deleting its predecessor from the index.
            let tree = session
                .stage_directory(&directory(entries.clone()))
                .await
                .unwrap();
            let targets = BTreeSet::from([tree.record().key().clone()]);
            objects.push(tree);
            let initial = session
                .publish_closures(std::mem::take(&mut objects), targets.clone())
                .await
                .unwrap();
            assert_eq!(initial.objects_inserted, count + 1);
            previous = Some(targets);
        }
        let mut bytes = vec![0; size];
        loop {
            blake3::Hasher::new()
                .update(&seeds.next().unwrap().to_le_bytes())
                .finalize_xof()
                .fill(&mut bytes);
            // A branch and N - 1 occupied first-nibble buckets. Change
            // index fanout while keeping the file count and sizes fixed.
            if kind != "nodes" || usize::from(blake3::hash(&bytes).as_bytes()[0] >> 4) < value - 1 {
                break;
            }
        }
        let blob = session.stage_blob(&bytes).await.unwrap();
        if i < count {
            entries.push((format!("file-{i}"), file(&blob)));
        } else {
            entries[i - count].1 = file(&blob);
        }
        expected.push((blob.record().key().clone(), bytes));
        objects.push(blob);
    }
    let tree = session.stage_directory(&directory(entries)).await.unwrap();
    let targets = BTreeSet::from([tree.record().key().clone()]);
    objects.push(tree);
    let commit = measure(&repo, session.publish_closures(objects, targets.clone()))
        .await
        .unwrap();
    assert_eq!(
        commit.objects_inserted,
        if edits == 0 { count } else { edits } + 1
    );
    drop(session);
    repo.flush().await.unwrap();
    drop(repo);
    crate::flush_repository_leases().await.unwrap();
    let reopened = Repository::local(path).await.unwrap().into_builtin();
    check(&reopened, &targets, count + 1).await;
    if let Some(previous) = previous {
        assert_ne!(previous, targets);
        check(&reopened, &previous, count + 1).await;
    }
    for (key, bytes) in expected {
        let (_, mut reader) = reopened.open_object_verified(&key).await.unwrap().unwrap();
        let mut actual = Vec::new();
        reader.read_to_end(&mut actual).await.unwrap();
        assert_eq!(actual, bytes);
    }
}

// Create only the shard directories. All objects and records remain new.
fn warm_prefix(path: &Path, kind: &str) {
    let prefix = path.join("blobs").join(kind).join("b3");
    for byte in 0..=u8::MAX {
        std::fs::create_dir_all(prefix.join(format!("{byte:02x}"))).unwrap();
    }
    #[cfg(unix)]
    for directory in prefix.ancestors().take(3) {
        std::fs::File::open(directory).unwrap().sync_all().unwrap();
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "run through benchmark run bulk-closure"]
async fn benchmark_bulk_closure() {
    let temp = tempfile::tempdir().unwrap();
    let repo = match std::env::var("CASITA_BULK_BACKEND").unwrap().as_str() {
        "local" => Repository::local(temp.path()).await.unwrap().into_builtin(),
        "memory" => Repository::memory().unwrap().into_builtin(),
        _ => panic!("unknown backend"),
    };
    let case = std::env::var("CASITA_BULK_CASE").unwrap();
    let n = std::env::var("CASITA_BULK_ROOTS").unwrap().parse().unwrap();
    if case.starts_with("bao-") {
        bao_publication(repo, temp.path(), &case).await;
        return;
    }
    if case.starts_with("durable-") {
        if case.starts_with("durable-warm-") {
            warm_prefix(temp.path(), "packs");
        }
        let session = repo.mutation_session().await.unwrap();
        let mut targets = BTreeSet::new();
        measure(&repo, async {
            for i in 0..n {
                let (objects, keys) = envelopes(&session, 1, false, true, i).await;
                targets.extend(keys.clone());
                let commit = session.publish_closures(objects, keys).await.unwrap();
                assert_eq!(commit.objects_inserted, 2);
            }
        })
        .await;
        assert_eq!(targets.len(), n);
        drop(session);
        repo.flush().await.unwrap();
        drop(repo);
        crate::flush_repository_leases().await.unwrap();
        let reopened = Repository::local(temp.path()).await.unwrap().into_builtin();
        check(&reopened, &targets, 2).await;
        return;
    }
    if matches!(case.as_str(), "project16" | "project512" | "glibc") {
        application(&repo, &case).await;
    } else {
        run(&repo, &case, n).await;
    }
    repo.flush().await.unwrap();
}

#[tokio::test]
async fn bulk_limits_apply_per_root_even_when_the_proofs_spill() {
    for budget in [2, 8, 256] {
        let mut repo = Repository::memory()
            .unwrap()
            .into_builtin()
            .with_spill_limits(SpillLimits {
                max_memory_objects: budget,
                ..Default::default()
            });
        repo.limits.max_traversal_objects = 2;
        let session = repo.mutation_session().await.unwrap();
        let (objects, targets) = envelopes(&session, 17, false, false, 1).await;
        session
            .publish_closures(objects, targets.clone())
            .await
            .unwrap();
        check(&repo, &targets, 2).await;
        drop(session);

        repo.limits.max_traversal_objects = 1;
        let session = repo.mutation_session().await.unwrap();
        let (objects, targets) = envelopes(&session, 17, true, true, 2).await;
        let before = repo.metadata().snapshot().await.unwrap().revision();
        assert!(matches!(
            session.publish_closures(objects, targets).await,
            Err(RepositoryError::LimitExceeded(_))
        ));
        assert_eq!(repo.metadata().snapshot().await.unwrap().revision(), before);
    }
}

#[tokio::test]
async fn shared_subtree_beyond_the_page_must_be_complete() {
    let repo = Repository::memory().unwrap().into_builtin();
    let session = repo.mutation_session().await.unwrap();
    let absent = BlobId::new(crate::Digest::hash(b"absent"));
    let mut node = Node::File {
        digest: absent,
        size: 6,
        executable: false,
    };
    let mut objects = Vec::new();
    for _ in 0..=closure::PublicationPage::LEVELS {
        let tree = directory(vec![("child".into(), node)]);
        node = tree_node(&tree);
        objects.push(session.stage_directory(&tree).await.unwrap());
    }
    let parent = objects[0].record().key().clone();
    let mut targets = BTreeSet::new();
    for name in ["one", "two"] {
        let tree = directory(vec![(name.into(), node.clone())]);
        let root = session.stage_directory(&tree).await.unwrap();
        targets.insert(root.record().key().clone());
        objects.push(root);
    }
    let first = targets.first().unwrap().clone();
    let before = repo.metadata().snapshot().await.unwrap().revision();
    assert!(matches!(
        session.publish_closures(objects, targets).await,
        Err(RepositoryError::RootNotPublishable {
            root,
            status: ClosureStatus::Missing { from: Some(from), missing },
        }) if root == first && from == parent && missing == ObjectKey::blob(absent)
    ));
    assert_eq!(repo.metadata().snapshot().await.unwrap().revision(), before);
}

#[tokio::test]
async fn shared_child_still_requires_each_parents_declared_size() {
    let repo = Repository::memory().unwrap().into_builtin();
    let session = repo.mutation_session().await.unwrap();
    let blob = session.stage_blob(b"payload").await.unwrap();
    let child = file(&blob);
    session.publish_unrooted(vec![blob]).await.unwrap();
    let (mut objects, mut targets) = envelopes(&session, 17, true, true, 3).await;
    let valid = directory(vec![("valid".into(), child.clone())]);
    objects.push(session.stage_directory(&valid).await.unwrap());
    targets.insert(ObjectKey::directory(valid.digest()));
    let mut invalid = child;
    if let Node::File { size, .. } = &mut invalid {
        *size += 1;
    }
    let tree = directory(vec![("wrong".into(), invalid)]);
    let bad = ObjectKey::directory(tree.digest());
    targets.insert(bad.clone());
    objects.push(session.stage_directory(&tree).await.unwrap());
    let before = repo.metadata().snapshot().await.unwrap().revision();
    assert!(matches!(
        session.publish_closures(objects, targets).await,
        Err(RepositoryError::RootNotPublishable {
            root,
            status: ClosureStatus::Invalid { object, .. },
        }) if root == bad && object == bad
    ));
    assert_eq!(repo.metadata().snapshot().await.unwrap().revision(), before);
}

#[tokio::test]
async fn witnessed_children_still_require_valid_parent_relations() {
    let repo = Repository::memory().unwrap().into_builtin();
    let session = repo.mutation_session().await.unwrap();
    let child = Directory::new();
    let object = session.stage_directory(&child).await.unwrap();
    session
        .publish_closures(
            vec![object],
            BTreeSet::from([ObjectKey::directory(child.digest())]),
        )
        .await
        .unwrap();
    let mut invalid = tree_node(&child);
    if let Node::Directory { size, .. } = &mut invalid {
        *size += 1;
    }
    let valid = directory(vec![("valid".into(), tree_node(&child))]);
    let wrong = directory(vec![("wrong".into(), invalid)]);
    let bad = ObjectKey::directory(wrong.digest());
    let keys = BTreeSet::from([ObjectKey::directory(valid.digest()), bad.clone()]);
    let objects = vec![
        session.stage_directory(&valid).await.unwrap(),
        session.stage_directory(&wrong).await.unwrap(),
    ];
    let before = repo.metadata().snapshot().await.unwrap().revision();
    assert!(matches!(
        session.publish_closures(objects, keys).await,
        Err(RepositoryError::RootNotPublishable {
            root,
            status: ClosureStatus::Invalid { object, .. },
        }) if root == bad && object == bad
    ));
    assert_eq!(repo.metadata().snapshot().await.unwrap().revision(), before);
}

#[tokio::test]
async fn shared_files_crossing_page_boundaries_use_bounded_reads() {
    for width in [254, 255, 256, 257, 511, 512, 513] {
        let repo = Repository::memory().unwrap().into_builtin();
        let session = repo.mutation_session().await.unwrap();
        let (roots, targets) = shared_fanout(&session, width, 2).await;
        METRICS
            .scope(RefCell::default(), async {
                session
                    .publish_closures(roots, targets.clone())
                    .await
                    .unwrap();
                METRICS.with(|m| {
                    let metrics = m.borrow();
                    assert_eq!(metrics.phases["format"].1, 2);
                    assert_eq!(metrics.phases["validated"].2, 2);
                    let points = metrics.phases.get("point").map_or(0, |p| p.1);
                    assert!(points <= if width % TRAVERSAL_PAGE == 1 { 2 } else { 0 });
                    // Each uncached file is read by the presence check,
                    // the format verifier and the frontier of both roots.
                    let cached = (TRAVERSAL_PAGE - 2) as u64;
                    assert_eq!(
                        metrics.phases["records"].2 + points,
                        cached + 6 * (width as u64 - cached)
                    );
                    assert!(
                        metrics.phases["records"].1
                            <= 1 + 6 * width.div_ceil(TRAVERSAL_PAGE) as u64
                    );
                });
            })
            .await;
        check(&repo, &targets, width + 1).await;
    }
}

#[tokio::test]
async fn batched_direct_links_preserve_access_order_and_duplicates() {
    let repo = Repository::memory().unwrap().into_builtin();
    let session = repo.mutation_session().await.unwrap();
    let yes = session.stage_blob(b"declared").await.unwrap();
    let no = session.stage_blob(b"undeclared").await.unwrap();
    let key = yes.record().key().clone();
    let other = no.record().key().clone();
    let records = HashMap::from([
        (key.clone(), yes.record().clone()),
        (other.clone(), no.record().clone()),
    ]);
    let view = RepositoryDirectLinkView {
        payloads: &repo.payloads,
        records: RecordSource::Cached(&records),
        allowed: std::slice::from_ref(&key),
    };
    let found = view
        .record_batch(&[key.clone(), other, key.clone()])
        .await
        .unwrap();
    assert_eq!(
        found,
        [Some(yes.record().clone()), None, Some(yes.record().clone())]
    );
    assert_eq!(
        view.record_batch(&vec![key.clone(); TRAVERSAL_PAGE + 1])
            .await
            .unwrap(),
        vec![Some(yes.record().clone()); TRAVERSAL_PAGE + 1]
    );
}

#[tokio::test]
async fn a_late_duplicate_file_must_match_its_own_declared_size() {
    let repo = Repository::memory().unwrap().into_builtin();
    let session = repo.mutation_session().await.unwrap();
    let blob = session.stage_blob(b"content").await.unwrap();
    let child = file(&blob);
    session.publish_unrooted(vec![blob]).await.unwrap();
    let mut entries = (0..TRAVERSAL_PAGE + 1)
        .map(|i| (format!("file-{i}"), child.clone()))
        .collect::<Vec<_>>();
    let mut wrong = child;
    if let Node::File { size, .. } = &mut wrong {
        *size += 1;
    }
    entries.push(("last".into(), wrong));
    let tree = directory(entries);
    let key = ObjectKey::directory(tree.digest());
    let objects = vec![session.stage_directory(&tree).await.unwrap()];
    let before = repo.metadata().snapshot().await.unwrap().revision();
    assert!(matches!(
        session.publish_closures(objects, BTreeSet::from([key.clone()])).await,
        Err(RepositoryError::RootNotPublishable {
            root,
            status: ClosureStatus::Invalid { object, .. },
        }) if root == key && object == key
    ));
    assert_eq!(repo.metadata().snapshot().await.unwrap().revision(), before);
}
