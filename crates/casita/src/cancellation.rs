//! Cooperative cancellation for long-running operations.
//!
//! Dropping a future already cancels an operation, but it reports no outcome
//! and cannot stop work running on a blocking worker. An operation that accepts
//! a [`Cancellation`] polls it at points where stopping leaves its repository
//! consistent, and then fails with its own cancelled error.

use std::panic::AssertUnwindSafe;
use std::sync::Arc;

/// A callback that returns true once its operation should stop.
pub(crate) type CancelledFn = dyn Fn() -> bool + Send + Sync;

/// Whether an operation can be cancelled cooperatively, and how to ask.
// Polling the callback cannot leave its owner inconsistent, so asserting unwind
// safety keeps requests unwind safe without requiring callbacks to be.
pub(crate) enum Cancellation {
    /// No callback is installed: the operation is never cancelled cooperatively.
    Never,
    /// The callback is polled at the operation's cancellation points.
    Check(AssertUnwindSafe<Arc<CancelledFn>>),
}

impl Cancellation {
    /// An operation that is never cancelled cooperatively.
    pub(crate) const fn never() -> Self {
        Self::Never
    }

    /// An operation that stops once `cancelled` returns true.
    pub(crate) fn from_fn(cancelled: impl Fn() -> bool + Send + Sync + 'static) -> Self {
        let cancelled: Arc<CancelledFn> = Arc::new(cancelled);
        Self::Check(AssertUnwindSafe(cancelled))
    }

    /// Whether cancellation has been requested.
    pub(crate) fn is_cancelled(&self) -> bool {
        match self {
            Self::Never => false,
            Self::Check(cancelled) => (cancelled.0)(),
        }
    }

    /// Fail with [`Cancelled`] once cancellation has been requested.
    pub(crate) fn check(&self) -> Result<(), Cancelled> {
        if self.is_cancelled() {
            Err(Cancelled)
        } else {
            Ok(())
        }
    }
}

impl Clone for Cancellation {
    fn clone(&self) -> Self {
        match self {
            Self::Never => Self::Never,
            Self::Check(cancelled) => Self::Check(AssertUnwindSafe(Arc::clone(&cancelled.0))),
        }
    }
}

impl std::fmt::Debug for Cancellation {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Never => f.write_str("Cancellation::Never"),
            Self::Check(_) => f.write_str("Cancellation::Check(..)"),
        }
    }
}

/// A cancellation check fired. Each operation's error type converts this into
/// its own cancelled variant, so `cancellation.check()?` works anywhere.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct Cancelled;

#[cfg(test)]
mod tests {
    use std::sync::atomic::{AtomicBool, Ordering};

    use super::*;

    #[test]
    fn never_is_not_cancelled() {
        let cancellation = Cancellation::never();
        assert!(!cancellation.is_cancelled());
        assert_eq!(cancellation.check(), Ok(()));
    }

    #[test]
    fn clones_share_one_callback() {
        let requested = Arc::new(AtomicBool::new(false));
        let cancellation = Cancellation::from_fn({
            let requested = requested.clone();
            move || requested.load(Ordering::SeqCst)
        });
        let clone = cancellation.clone();
        assert_eq!(clone.check(), Ok(()));
        requested.store(true, Ordering::SeqCst);
        assert_eq!(cancellation.check(), Err(Cancelled));
        assert_eq!(clone.check(), Err(Cancelled));
    }

    #[test]
    fn debug_names_the_mode() {
        assert_eq!(
            format!("{:?}", Cancellation::never()),
            "Cancellation::Never"
        );
        assert_eq!(
            format!("{:?}", Cancellation::from_fn(|| false)),
            "Cancellation::Check(..)"
        );
    }
}
