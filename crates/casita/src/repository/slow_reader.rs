//! Test-only slow read for the flat, numbered pin-window fixtures.
use std::cell::{Cell, RefCell};
use std::path::Path;
use std::time::{Duration, Instant};

#[derive(Default, serde::Serialize)]
pub(crate) struct Measurements {
    delay_ms: u64,
    pause_nanos: u128,
    staged: usize,
    staged_before_resume: usize,
    peers_before_resume: usize,
    // Paired samples in completion order for the other first-group files.
    peer_stage_nanos: Vec<u128>,
    peer_wait_nanos: Vec<u128>,
}

tokio::task_local! {
    static RUN: (usize, RefCell<Measurements>);
    static WAIT: Cell<Duration>;
}

pub(crate) async fn run<F: Future>(
    delay_ms: Option<u64>,
    width: usize,
    import: F,
) -> (F::Output, Option<Measurements>) {
    let Some(delay_ms) = delay_ms else {
        return (import.await, None);
    };
    let stats = Measurements {
        delay_ms,
        ..Default::default()
    };
    RUN.scope((width, RefCell::new(stats)), async {
        let result = import.await;
        (result, Some(RUN.with(|(_, stats)| stats.take())))
    })
    .await
}

// Only time the group rendezvous. Ledger admission and uploads are separate.
pub(super) async fn wait<F: Future>(waiting: F) -> F::Output {
    let started = WAIT.try_with(|_| Instant::now()).ok();
    let result = waiting.await;
    if let Some(started) = started {
        WAIT.with(|wait| wait.set(wait.get() + started.elapsed()));
    }
    result
}

pub(super) async fn stage<F: Future>(path: &Path, stage: F) -> F::Output {
    let Ok((width, delay_ms)) = RUN.try_with(|(width, stats)| (*width, stats.borrow().delay_ms))
    else {
        return stage.await;
    };
    let index: usize = path
        .file_stem()
        .unwrap()
        .to_str()
        .unwrap()
        .strip_prefix("file-")
        .unwrap()
        .parse()
        .unwrap();
    let result = if index == 0 {
        let started = Instant::now();
        if delay_ms != 0 {
            tokio::time::sleep(Duration::from_millis(delay_ms)).await;
        }
        RUN.with(|(_, stats)| {
            let mut s = stats.borrow_mut();
            s.pause_nanos = started.elapsed().as_nanos();
            s.staged_before_resume = s.staged;
            s.peers_before_resume = s.peer_stage_nanos.len();
        });
        stage.await
    } else if index < width {
        WAIT.scope(Cell::default(), async {
            let started = Instant::now();
            let result = stage.await;
            RUN.with(|(_, stats)| {
                let mut s = stats.borrow_mut();
                s.peer_stage_nanos.push(started.elapsed().as_nanos());
                s.peer_wait_nanos.push(WAIT.with(Cell::get).as_nanos());
            });
            result
        })
        .await
    } else {
        stage.await
    };
    RUN.with(|(_, stats)| stats.borrow_mut().staged += 1);
    result
}

#[tokio::test]
async fn only_first_group_peers_contribute_timings() {
    let (_, stats) = run(Some(1), 2, async {
        let mut first = Box::pin(stage(Path::new("file-000000.bin"), async {}));
        assert!(futures::poll!(&mut first).is_pending());
        stage(Path::new("file-000002.bin"), async {}).await;
        stage(Path::new("file-000001.bin"), wait(tokio::task::yield_now())).await;
        first.await;
    })
    .await;
    let stats = stats.unwrap();
    assert_eq!(
        (
            stats.staged,
            stats.staged_before_resume,
            stats.peers_before_resume
        ),
        (3, 2, 1)
    );
    assert_eq!(stats.peer_wait_nanos.len(), 1);
    assert_eq!(stats.peer_stage_nanos.len(), 1);
    assert!(stats.peer_wait_nanos[0] <= stats.peer_stage_nanos[0]);
}
