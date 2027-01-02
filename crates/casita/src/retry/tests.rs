use super::testing::RetryIntervalRecording;
use super::{ExponentialRetryBackoff, RetryInterval, RetryPolicy};
use std::num::NonZeroU32;
use std::time::Duration;
use tokio::time::Instant;

fn policy(attempts: u32) -> RetryPolicy {
    ExponentialRetryBackoff::starting_at(Duration::from_millis(1))
        .capped_at(Duration::from_millis(5))
        .for_attempts(NonZeroU32::new(attempts).unwrap())
}

#[tokio::test(start_paused = true)]
async fn schedulers_advance_independently_and_cap_the_delay() {
    let policy = policy(6);
    let mut first = policy.start();
    let mut second = policy.start();
    let waits = [1, 2, 4, 5, 5].map(|ms| RetryInterval::new(Duration::from_millis(ms)));
    assert_eq!(policy.expected_waits(), waits);
    let start = Instant::now();
    let recording = RetryIntervalRecording::capture(async {
        let mut numbers = Vec::new();
        while let Some(attempt) = first.next().await {
            numbers.push(attempt.number().get());
        }
        numbers
    })
    .await;
    assert_eq!(recording.intervals(), waits);
    assert_eq!(recording.into_output(), [1, 2, 3, 4, 5, 6]);
    assert_eq!(start.elapsed(), policy.expected_total_delay());
    assert!(first.next().await.is_none());
    assert!(first.reserve().is_none());
    assert_eq!(second.next().await.unwrap().number().get(), 1);
    assert_eq!(start.elapsed(), policy.expected_total_delay());
}

#[test]
fn doubling_saturates_before_duration_overflows() {
    let initial = Duration::MAX - Duration::from_secs(1);
    let intervals = ExponentialRetryBackoff::starting_at(initial).intervals();
    let expected = [initial, Duration::MAX, Duration::MAX].map(RetryInterval::new);
    assert!(intervals.take(expected.len()).eq(expected));
}

#[tokio::test(start_paused = true)]
async fn initial_attempt_counts_and_exhaustion_never_sleeps() {
    let start = Instant::now();
    let mut retries = policy(1).start();
    assert_eq!(retries.next().await.unwrap().number().get(), 1);
    assert!(retries.next().await.is_none());
    assert_eq!(start.elapsed(), Duration::ZERO);
}

#[tokio::test(start_paused = true)]
async fn reserving_allows_preparation_before_the_wait() {
    let mut retries = policy(2).start();
    let start = Instant::now();
    let first = retries.reserve().unwrap().begin().await;
    assert_eq!(first.number().get(), 1);
    let retry = retries.reserve().unwrap();
    assert_eq!(start.elapsed(), Duration::ZERO);
    tokio::time::advance(Duration::from_millis(10)).await;
    let prepared = Instant::now();
    assert_eq!(retry.begin().await.number().get(), 2);
    assert_eq!(prepared.elapsed(), Duration::from_millis(1));
    assert!(retries.reserve().is_none());
}

#[tokio::test(start_paused = true)]
async fn skipped_and_cancelled_reservations_consume_their_place() {
    let mut retries = policy(4).start();
    let start = Instant::now();
    retries.next().await.unwrap();
    let _ = retries.reserve().unwrap();
    assert!(futures::poll!(std::pin::pin!(retries.next())).is_pending());
    assert_eq!(start.elapsed(), Duration::ZERO);
    assert_eq!(retries.next().await.unwrap().number().get(), 4);
    assert_eq!(start.elapsed(), Duration::from_millis(4));
    assert!(retries.next().await.is_none());
}

#[tokio::test(start_paused = true)]
async fn fixed_waits_do_not_accumulate_backoff() {
    let interval = RetryInterval::new(Duration::from_millis(7));
    let start = Instant::now();
    for _ in 0..3 {
        interval.wait().await;
    }
    assert_eq!(start.elapsed(), interval.duration() * 3);
}

#[test]
#[should_panic]
fn a_zero_initial_delay_cannot_create_a_busy_loop() {
    let _ = ExponentialRetryBackoff::starting_at(Duration::ZERO);
}

#[test]
#[should_panic]
fn a_zero_cap_cannot_create_a_busy_loop() {
    let _ = ExponentialRetryBackoff::starting_at(Duration::from_secs(1)).capped_at(Duration::ZERO);
}

#[tokio::test(start_paused = true)]
async fn a_lower_cap_applies_from_the_first_wait() {
    let cap = Duration::from_millis(25);
    let mut retries = ExponentialRetryBackoff::starting_at(Duration::from_millis(100))
        .capped_at(cap)
        .for_attempts(NonZeroU32::new(4).unwrap())
        .start();
    retries.next().await.unwrap();
    for _ in 0..3 {
        let start = Instant::now();
        retries.next().await.unwrap();
        assert_eq!(start.elapsed(), cap);
    }
    assert!(retries.next().await.is_none());
}

#[tokio::test(start_paused = true)]
async fn replacing_a_lower_cap_preserves_the_requested_initial_delay() {
    let initial = Duration::from_millis(100);
    let cap = Duration::from_millis(150);
    let mut retries = ExponentialRetryBackoff::starting_at(initial)
        .capped_at(Duration::from_millis(25))
        .capped_at(cap)
        .for_attempts(NonZeroU32::new(3).unwrap())
        .start();
    retries.next().await.unwrap();
    let start = Instant::now();
    retries.next().await.unwrap();
    assert_eq!(start.elapsed(), initial);
    retries.next().await.unwrap();
    assert_eq!(start.elapsed(), initial + cap);
}

#[tokio::test(start_paused = true)]
async fn nested_recordings_isolate_waits_and_restore_the_outer_scope() {
    let outer = RetryInterval::new(Duration::from_millis(1));
    let inner = RetryInterval::new(Duration::from_millis(2));
    let recording = RetryIntervalRecording::capture(async {
        outer.wait().await;
        let nested = RetryIntervalRecording::capture(inner.wait()).await;
        outer.wait().await;
        nested
    })
    .await;
    assert_eq!(recording.intervals(), [outer, outer]);
    assert_eq!(recording.into_output().intervals(), [inner]);
}
