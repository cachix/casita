//! Test-only small-file scheduling experiment for the RustFS pin probe.
//! Align EOF before closing blob writers, while the bytes are already in
//! their normal buffers and before the chunker requests upload permits.
use std::cell::RefCell;
use std::io;
use std::pin::Pin;
use std::sync::{Arc, Weak};
use std::task::{Context, Poll, ready};

use futures::future::BoxFuture;
use tokio::io::{AsyncRead, ReadBuf};
use tokio::sync::watch;

const STREAMING: u64 = crate::blob::DEFAULT_AVG_CHUNK_SIZE as u64 / 2;

#[derive(Default)]
struct Group {
    open: Weak<watch::Sender<()>>,
    readers: usize,
    waits: usize,
}

tokio::task_local! {
    static GROUP: RefCell<Group>;
}

pub(crate) async fn run<F: Future>(import: F) -> (F::Output, usize, usize) {
    GROUP
        .scope(RefCell::default(), async {
            let result = import.await;
            GROUP.with(|g| {
                let g = g.borrow();
                (result, g.readers, g.waits)
            })
        })
        .await
}

pub(super) fn reader<R: AsyncRead + Unpin>(source: R, size: u64) -> impl AsyncRead + Unpin {
    let member = if (1..STREAMING).contains(&size) {
        GROUP
            .try_with(|group| {
                let mut group = group.borrow_mut();
                group.readers += 1;
                // Only already open files participate. No target count to fill,
                // and no new members once the first reader starts waiting.
                if let Some(open) = group.open.upgrade() {
                    return open;
                }
                let open = Arc::new(watch::channel(()).0);
                group.open = Arc::downgrade(&open);
                open
            })
            .ok()
    } else {
        None
    };
    Reader {
        source,
        member,
        seen: 0,
        waiting: None,
    }
}

struct Reader<R> {
    source: R,
    member: Option<Arc<watch::Sender<()>>>,
    seen: u64,
    waiting: Option<BoxFuture<'static, ()>>,
}

impl<R: AsyncRead + Unpin> AsyncRead for Reader<R> {
    fn poll_read(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        if buf.remaining() == 0 {
            return Poll::Ready(Ok(()));
        }
        if self.waiting.is_none() {
            let before = buf.filled().len();
            if let Err(error) = ready!(Pin::new(&mut self.source).poll_read(cx, buf)) {
                self.member = None;
                return Poll::Ready(Err(error));
            }
            let read = buf.filled().len() - before;
            self.seen += read as u64;
            // A file can grow after open. Let it stream independently before
            // it can acquire any chunk upload permits.
            if self.seen >= STREAMING {
                self.member = None;
            }
            if read != 0 {
                return Poll::Ready(Ok(()));
            }
            let Some(member) = self.member.take() else {
                return Poll::Ready(Ok(()));
            };
            if Arc::strong_count(&member) == 1 {
                return Poll::Ready(Ok(()));
            }
            GROUP.with(|group| {
                let mut g = group.borrow_mut();
                if g.open.ptr_eq(&Arc::downgrade(&member)) {
                    g.open = Weak::new();
                }
                g.waits += 1;
            });
            // The last reader finishing, failing or being cancelled closes
            // the channel. The waiters themselves hold no senders.
            let mut done = member.subscribe();
            self.waiting = Some(Box::pin(async move {
                let _ = done.changed().await;
            }));
        }
        ready!(self.waiting.as_mut().unwrap().as_mut().poll(cx));
        self.waiting = None;
        Poll::Ready(Ok(()))
    }
}

#[tokio::test]
async fn eof_waits_only_for_current_siblings_and_cancellation_releases_it() {
    use tokio::io::AsyncReadExt;
    let ((), readers, waits) = run(async {
        let mut first = reader(&b"abc"[..], 3);
        let sibling = reader(tokio::io::empty(), 1);
        let mut data = Vec::new();
        let mut reading = Box::pin(first.read_to_end(&mut data));
        assert!(futures::poll!(&mut reading).is_pending());
        let mut late = reader(tokio::io::empty(), 1);
        let mut buf = [0];
        assert!(futures::poll!(Box::pin(late.read(&mut buf))).is_ready());
        drop(sibling);
        assert!(futures::poll!(&mut reading).is_ready());
        drop(reading);
        assert_eq!(data, b"abc");
    })
    .await;
    assert_eq!((readers, waits), (3, 1));
}

#[tokio::test]
async fn streaming_files_and_growth_release_small_siblings() {
    use tokio::io::AsyncReadExt;
    let ((), readers, waits) = run(async {
        let mut first = reader(tokio::io::empty(), 1);
        let _large = reader(tokio::io::empty(), STREAMING);
        let mut growing = reader(tokio::io::repeat(1), STREAMING - 1);
        let mut buf = [0];
        let mut eof = Box::pin(first.read(&mut buf));
        assert!(futures::poll!(&mut eof).is_pending());
        growing
            .read_exact(&mut vec![0; STREAMING as usize])
            .await
            .unwrap();
        assert!(matches!(futures::poll!(&mut eof), Poll::Ready(Ok(0))));
    })
    .await;
    assert_eq!((readers, waits), (2, 1));
}

#[tokio::test]
async fn last_eof_releases_the_group_without_a_timer() {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    let ((), readers, waits) = run(async {
        let (mut delayed, stream) = tokio::io::duplex(8);
        let mut slow = reader(stream, 1);
        let mut fast = reader(&b"ready"[..], 5);
        let mut data = Vec::new();
        let mut reading = Box::pin(fast.read_to_end(&mut data));
        assert!(futures::poll!(&mut reading).is_pending());
        delayed.write_all(b"x").await.unwrap();
        drop(delayed);
        let mut other = Vec::new();
        assert_eq!(slow.read_to_end(&mut other).await.unwrap(), 1);
        assert!(matches!(futures::poll!(&mut reading), Poll::Ready(Ok(5))));
        drop(reading);
        assert_eq!(data, b"ready");
        assert_eq!(other, b"x");
    })
    .await;
    assert_eq!((readers, waits), (2, 1));
}
