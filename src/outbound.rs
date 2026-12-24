// SPDX-License-Identifier: Apache-2.0

//! The events on their way from a parse to its client.
//!
//! The parse adds events, the transport takes them when the client has room
//! for more, and [`EventQueue::settle`] throws away what a client no longer
//! wants. Only the last can free the memory of a client that does not read:
//! the transport does not poll the stream of such a client, so nothing the
//! stream itself does would ever run.

use std::collections::VecDeque;
use std::future::Future as _;
use std::pin::Pin;
use std::sync::atomic::Ordering;
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::task::{Context, Poll, Waker};
use std::time::{Duration, Instant};

use prost::Message as _;
use tokio::sync::{AcquireError, Notify, Semaphore, SemaphorePermit, TryAcquireError};
use tokio::time::Sleep;
use tokio_stream::Stream;
use tonic::Status;

use crate::metrics::Metrics;
use crate::parse::InputStats;
use crate::proto::v1 as pb;

/// Queued event bytes a batch gathers before the transport gets it. tonic
/// packs the messages that are ready together into one HTTP/2 DATA frame, and
/// h2 (0.4.18 and later) charges every DATA frame under 256 bytes against a
/// per-connection budget that refills only as the application reads. A client
/// that sends its document before it reads the responses would otherwise get
/// one small frame per event and close the connection with GOAWAY
/// `too_many_data_frames` after about a hundred of them.
const BATCH_BYTES: usize = 256;

/// The longest a small batch waits for more events, so a sparse stream still
/// reaches the client while the upload continues.
const BATCH_WAIT: Duration = Duration::from_millis(2);

/// How often the events of an idle client are weighed against the backlog.
const BACKLOG_CHECK: Duration = Duration::from_millis(500);

/// One item on the way to the client.
struct Queued {
    /// Its encoded size.
    size: u64,
    /// The queue bytes it holds: its size, but no more than the whole queue.
    cost: u32,
    item: Result<pb::ParseXmlResponse, Status>,
}

/// What the parse and the stream share.
struct Waiting {
    items: VecDeque<Queued>,
    /// The encoded size of all `items`.
    held: u64,
    /// The last item of the call was added: its `ParseStatus` or a status.
    /// Nothing is added after it.
    ended: bool,
    /// The parse has ended and given its slot back, so `held` counts towards
    /// the backlog as well.
    finished: bool,
    /// The parse gave up on the client, which took nothing for the stall
    /// window.
    stalled: bool,
    /// When the transport last took an event, or the call began.
    taken: Instant,
    /// Wakes the stream when there is something new to take.
    stream: Option<Waker>,
}

/// The parse's end of the event queue. Its clones are the same queue.
#[derive(Clone)]
pub struct EventQueue {
    waiting: Arc<Mutex<Waiting>>,
    /// Queue bytes not yet taken by a waiting event. Closed once no event can
    /// reach the client any more.
    bytes: Arc<Semaphore>,
    /// Told when the last item left the queue, or the client did.
    settled: Arc<Notify>,
    metrics: Arc<Metrics>,
    pub capacity: usize,
    pub stall: Duration,
    /// When the caller's deadline passes, if it stated one.
    deadline: Option<Instant>,
    /// How many bytes of events the calls whose parse has ended may leave
    /// waiting together before those of idle clients are freed. A running
    /// parse holds a slot, which bounds its own.
    backlog: u64,
}

/// What became of one event the parse tried to send.
pub enum Delivery {
    Sent,
    /// The client is still connected and took nothing for the stall window.
    Stalled,
    /// The caller's deadline passed while the event waited.
    DeadlineExceeded,
    /// The client is gone, or the call has already ended.
    Gone,
}

impl EventQueue {
    pub fn new(
        capacity: usize,
        stall: Duration,
        deadline: Option<Instant>,
        backlog: u64,
        metrics: Arc<Metrics>,
    ) -> Self {
        Self {
            waiting: Arc::new(Mutex::new(Waiting {
                items: VecDeque::new(),
                held: 0,
                ended: false,
                finished: false,
                stalled: false,
                taken: Instant::now(),
                stream: None,
            })),
            bytes: Arc::new(Semaphore::new(capacity)),
            settled: Arc::new(Notify::new()),
            metrics,
            capacity,
            stall,
            deadline,
            backlog,
        }
    }

    /// The stream the transport takes the events from. There is one.
    pub fn stream(&self, stats: InputStats) -> ParseStream {
        ParseStream {
            queue: self.clone(),
            stats,
            finished: false,
            releasing: false,
            wait: None,
        }
    }

    /// The state is consistent between any two statements that hold the lock,
    /// so a panic elsewhere in the holder does not spoil it.
    fn lock(&self) -> MutexGuard<'_, Waiting> {
        self.waiting.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// Send one event to the client.
    ///
    /// The event waits for its encoded size in queue bytes, which is real
    /// backpressure for a client that is merely slow, and the wait is bounded
    /// by the stall window, which is an exit for one that has stopped reading
    /// without closing the stream. The caller's deadline ends the wait too:
    /// the stall window can be far longer than what is left of it. An event
    /// larger than the whole queue waits for the queue to empty and then goes
    /// alone.
    pub fn deliver(
        &self,
        handle: &tokio::runtime::Handle,
        event: pb::ParseXmlResponse,
    ) -> Delivery {
        let size = event.encoded_len().max(1);
        let cost = u32::try_from(size.min(self.capacity)).unwrap_or(u32::MAX);
        // Most events find room, and need no timer then. There is one parse,
        // so nobody waits in front of it.
        let permit = match self.bytes.try_acquire_many(cost) {
            Ok(permit) => Ok(Ok(permit)),
            Err(TryAcquireError::Closed) => return Delivery::Gone,
            Err(TryAcquireError::NoPermits) => self.wait_for_room(handle, cost),
        };
        match permit {
            Err(refusal) => {
                self.lock().stalled = matches!(refusal, Delivery::Stalled);
                refusal
            }
            Ok(Err(_)) => Delivery::Gone,
            Ok(Ok(permit)) => {
                permit.forget();
                let last = matches!(event.event, Some(pb::parse_xml_response::Event::Status(_)));
                if self.add(
                    Queued {
                        size: size as u64,
                        cost,
                        item: Ok(event),
                    },
                    last,
                ) {
                    Delivery::Sent
                } else {
                    Delivery::Gone
                }
            }
        }
    }

    /// Wait until the client has taken enough for `cost` queue bytes.
    fn wait_for_room(
        &self,
        handle: &tokio::runtime::Handle,
        cost: u32,
    ) -> Result<Result<SemaphorePermit<'_>, AcquireError>, Delivery> {
        handle.block_on(async {
            let stalls = tokio::time::Instant::now() + self.stall;
            let (gives_up, refusal) = match self.deadline.map(tokio::time::Instant::from) {
                Some(deadline) if deadline < stalls => (deadline, Delivery::DeadlineExceeded),
                _ => (stalls, Delivery::Stalled),
            };
            tokio::time::timeout_at(gives_up, self.bytes.acquire_many(cost))
                .await
                .map_err(|_| refusal)
        })
    }

    /// End the call with a status, behind the events that wait. It holds no
    /// queue bytes, so it never waits itself. The first end of a call counts:
    /// this does nothing after another. An event that still waits for room is
    /// refused, so that the parse behind it gives its slot back.
    pub fn end(&self, status: Status) {
        if self.add(
            Queued {
                size: 0,
                cost: 0,
                item: Err(status),
            },
            true,
        ) {
            self.bytes.close();
        }
    }

    /// End the call with a status in place of the events that wait, which are
    /// freed. A call that had failed already keeps the status that says why.
    /// One whose parse had succeeded loses its trailer with its events, and
    /// one whose client has taken every event is left alone.
    ///
    /// With `idle_since` it is done only to make room: not when the client has
    /// taken something since, and not when what all finished calls have left
    /// fits the backlog. Whether they do is decided in one step with counting
    /// these as gone, so that calls that look at the same time do not all go
    /// for the room that one of them makes.
    fn abandon(&self, status: Status, idle_since: Option<Instant>) -> bool {
        let mut waiting = self.lock();
        if waiting.ended && waiting.held == 0 {
            return true;
        }
        if let Some(idle_since) = idle_since {
            let held = waiting.held;
            if idle_since != waiting.taken || !self.leave_backlog(held) {
                return false;
            }
            waiting.finished = false;
        }
        let mut dropped = std::mem::take(&mut waiting.items);
        let held = waiting.held;
        self.release(&mut waiting, held);
        let last = match dropped.pop_back() {
            Some(failed) if failed.item.is_err() => failed,
            _ => Queued {
                size: 0,
                cost: 0,
                item: Err(status),
            },
        };
        waiting.items.push_back(last);
        waiting.ended = true;
        self.bytes.close();
        self.metrics.parses_unread.fetch_add(1, Ordering::Relaxed);
        let stream = waiting.stream.take();
        // Freeing thousands of events takes a while; the stream need not wait
        // for that.
        drop(waiting);
        if let Some(stream) = stream {
            stream.wake();
        }
        drop(dropped);
        true
    }

    /// Take `held` bytes off the backlog if it is past its bound.
    fn leave_backlog(&self, held: u64) -> bool {
        let backlog = &self.metrics.event_bytes_finished;
        let mut all = backlog.load(Ordering::Relaxed);
        while all > self.backlog {
            match backlog.compare_exchange_weak(
                all,
                all - held,
                Ordering::Relaxed,
                Ordering::Relaxed,
            ) {
                Ok(_) => return true,
                Err(changed) => all = changed,
            }
        }
        false
    }

    /// Wait until the client has taken everything or left. The parse has ended
    /// by now and its slot is free, so its events must not wait for good:
    ///
    /// - When the caller's deadline passes, they are freed.
    /// - Until then they are kept, however slowly the client reads, while
    ///   there is room for them. Once finished calls have left more than
    ///   `backlog` bytes waiting, those whose client took nothing for the
    ///   stall window lose theirs.
    ///
    /// The stall window alone would not do. The transport sees a client read
    /// only when that gives it room again, for many clients half a window at
    /// a time, and one that works on each event may take minutes for that.
    pub async fn settle(&self) {
        let ended = Instant::now();
        // Past the deadline the events are freed right below, so they must not
        // count against the calls that may keep theirs.
        if self.deadline.is_none_or(|deadline| deadline > ended) {
            self.finish();
        }
        loop {
            // Registered before the look at the queue, so that what happens
            // between the two is not missed.
            let settled = self.settled.notified();
            let (taken, idle_from) = {
                let waiting = self.lock();
                // A status alone is not worth waiting for.
                if waiting.held == 0 {
                    return;
                }
                // The window starts at the end of the parse at the earliest: a
                // client may upload everything before it reads. For one that
                // the parse waited for in vain it has passed already.
                let from = if waiting.stalled {
                    waiting.taken
                } else {
                    waiting.taken.max(ended)
                };
                (waiting.taken, from + self.stall)
            };
            let now = Instant::now();
            if self.deadline.is_some_and(|deadline| deadline <= now) {
                self.abandon(
                    Status::deadline_exceeded(
                        "the request deadline passed while events waited for the client to read",
                    ),
                    None,
                );
                return;
            }
            let look_again = if idle_from > now {
                idle_from
            } else if self.metrics.event_bytes_finished.load(Ordering::Relaxed) > self.backlog {
                let status = Status::deadline_exceeded(format!(
                    "the server needed the room of the events that waited: no event taken for {} s \
                     after the parse ended",
                    self.stall.as_secs()
                ));
                if self.abandon(status, Some(taken)) {
                    return;
                }
                continue;
            } else {
                now + BACKLOG_CHECK
            };
            let look_again = self
                .deadline
                .map_or(look_again, |deadline| deadline.min(look_again));
            tokio::select! {
                () = settled => {}
                () = tokio::time::sleep_until(look_again.into()) => {}
            }
        }
    }

    /// The slot is free, so what waits counts towards the backlog from here.
    /// Nothing is added after it.
    fn finish(&self) {
        let mut waiting = self.lock();
        waiting.finished = true;
        self.metrics
            .event_bytes_finished
            .fetch_add(waiting.held, Ordering::Relaxed);
    }

    /// The status for a client that took nothing for the stall window.
    pub fn stalled(&self) -> Status {
        Status::deadline_exceeded(format!(
            "client stopped reading: no event taken for {} s while events waited in the \
             {}-byte event queue; read the response while uploading",
            self.stall.as_secs(),
            self.capacity
        ))
    }

    /// Add an item, unless the call has ended.
    fn add(&self, queued: Queued, last: bool) -> bool {
        let mut waiting = self.lock();
        if waiting.ended {
            return false;
        }
        waiting.ended = last;
        waiting.held += queued.size;
        self.metrics
            .event_bytes_waiting
            .fetch_add(queued.size, Ordering::Relaxed);
        waiting.items.push_back(queued);
        let stream = waiting.stream.take();
        drop(waiting);
        if let Some(stream) = stream {
            stream.wake();
        }
        true
    }

    /// Count `size` waiting bytes as gone.
    fn release(&self, waiting: &mut Waiting, size: u64) {
        waiting.held -= size;
        self.metrics
            .event_bytes_waiting
            .fetch_sub(size, Ordering::Relaxed);
        if waiting.finished {
            self.metrics
                .event_bytes_finished
                .fetch_sub(size, Ordering::Relaxed);
        }
    }
}

/// The response stream of one parse.
///
/// It returns each event's queue bytes as the transport takes the event, and
/// ends after the `ParseStatus` trailer or the error status the call ended
/// with. Dropping it, which tonic does when the client cancels or
/// disconnects, tells the parse to stop.
///
/// Events go out in batches of at least `BATCH_BYTES`, after `BATCH_WAIT`,
/// or at once when the stream is ending, so the transport writes a few full
/// DATA frames rather than one per event.
pub struct ParseStream {
    queue: EventQueue,
    stats: InputStats,
    finished: bool,
    /// A batch is going out: every event waiting is handed over before the
    /// stream gathers again.
    releasing: bool,
    /// Runs while a small batch waits for more events.
    wait: Option<Pin<Box<Sleep>>>,
}

impl Stream for ParseStream {
    type Item = Result<pb::ParseXmlResponse, Status>;

    fn poll_next(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        let this = &mut *self;
        if this.finished {
            return Poll::Ready(None);
        }
        let mut waiting = this.queue.lock();
        if waiting.items.is_empty() {
            waiting.stream = Some(cx.waker().clone());
            return Poll::Pending;
        }
        if !this.releasing && !waiting.ended && waiting.held < BATCH_BYTES as u64 {
            let wait = this
                .wait
                .get_or_insert_with(|| Box::pin(tokio::time::sleep(BATCH_WAIT)));
            if wait.as_mut().poll(cx).is_pending() {
                waiting.stream = Some(cx.waker().clone());
                return Poll::Pending;
            }
        }
        this.releasing = true;
        this.wait = None;
        let Some(Queued { size, cost, item }) = waiting.items.pop_front() else {
            return Poll::Pending;
        };
        this.queue.release(&mut waiting, size);
        waiting.taken = Instant::now();
        if cost > 0 {
            this.queue.bytes.add_permits(cost as usize);
        }
        if waiting.items.is_empty() {
            this.releasing = false;
            this.finished = waiting.ended;
        }
        drop(waiting);
        if this.finished {
            this.queue.settled.notify_waiters();
        }
        Poll::Ready(Some(item))
    }
}

impl Drop for ParseStream {
    fn drop(&mut self) {
        if !self.finished {
            self.stats.cancel();
        }
        self.queue.bytes.close();
        let mut waiting = self.queue.lock();
        let dropped = std::mem::take(&mut waiting.items);
        let held = waiting.held;
        self.queue.release(&mut waiting, held);
        waiting.ended = true;
        drop(waiting);
        drop(dropped);
        self.queue.settled.notify_waiters();
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use tokio_stream::StreamExt as _;
    use tonic::Code;

    const STALL: Duration = Duration::from_secs(30);

    fn text(length: usize) -> pb::ParseXmlResponse {
        pb::ParseXmlResponse {
            event: Some(pb::parse_xml_response::Event::TextItem(pb::TextItem {
                text: "x".repeat(length),
                ..pb::TextItem::default()
            })),
        }
    }

    fn trailer() -> pb::ParseXmlResponse {
        pb::ParseXmlResponse {
            event: Some(pb::parse_xml_response::Event::Status(
                pb::ParseStatus::default(),
            )),
        }
    }

    /// Delivers from a thread that may block, as the parse does.
    async fn deliver(queue: &EventQueue, event: pb::ParseXmlResponse) -> Delivery {
        let queue = queue.clone();
        let handle = tokio::runtime::Handle::current();
        tokio::task::spawn_blocking(move || queue.deliver(&handle, event))
            .await
            .expect("deliver")
    }

    /// A server with no room for the events of idle clients.
    fn queue(stall: Duration, deadline: Option<Duration>) -> (EventQueue, ParseStream) {
        queue_with_backlog(stall, deadline, 0)
    }

    fn queue_with_backlog(
        stall: Duration,
        deadline: Option<Duration>,
        backlog: u64,
    ) -> (EventQueue, ParseStream) {
        let queue = EventQueue::new(
            64 * 1024,
            stall,
            deadline.map(|after| Instant::now() + after),
            backlog,
            Metrics::new(),
        );
        let stream = queue.stream(InputStats::with_limit(1));
        (queue, stream)
    }

    fn held(queue: &EventQueue) -> u64 {
        queue.metrics.event_bytes_waiting.load(Ordering::Relaxed)
    }

    /// Neither counter keeps what a call has given back.
    fn assert_nothing_waits(queue: &EventQueue) {
        assert_eq!(held(queue), 0);
        let finished = &queue.metrics.event_bytes_finished;
        assert_eq!(finished.load(Ordering::Relaxed), 0);
    }

    async fn ending(stream: &mut ParseStream) -> (usize, Option<Status>) {
        let mut events = 0;
        while let Some(item) = stream.next().await {
            match item {
                Ok(_) => events += 1,
                Err(status) => {
                    assert!(stream.next().await.is_none(), "the status is the end");
                    return (events, Some(status));
                }
            }
        }
        (events, None)
    }

    #[tokio::test]
    async fn events_of_a_finished_parse_are_freed_when_the_deadline_passes() {
        let (queue, mut stream) = queue(STALL, Some(Duration::from_millis(200)));
        for _ in 0..10 {
            assert!(matches!(deliver(&queue, text(1000)).await, Delivery::Sent));
        }
        assert!(matches!(deliver(&queue, trailer()).await, Delivery::Sent));
        assert!(held(&queue) > 10_000);
        tokio::time::timeout(Duration::from_secs(10), queue.settle())
            .await
            .expect("the deadline ends the wait, not the stall window");
        assert_eq!(queue.metrics.parses_unread.load(Ordering::Relaxed), 1);
        assert_nothing_waits(&queue);
        let (events, status) = ending(&mut stream).await;
        assert_eq!(events, 0, "a parse whose events are gone has no trailer");
        assert_eq!(status.expect("a status").code(), Code::DeadlineExceeded);
    }

    #[tokio::test]
    async fn events_of_a_finished_parse_are_freed_after_the_stall_window() {
        let (queue, mut stream) = queue(Duration::from_millis(1000), None);
        for _ in 0..4 {
            assert!(matches!(deliver(&queue, text(1000)).await, Delivery::Sent));
        }
        queue.end(Status::invalid_argument("malformed"));
        let settling = queue.clone();
        let settling = tokio::spawn(async move { settling.settle().await });
        // Taking one starts the window again.
        tokio::time::sleep(Duration::from_millis(600)).await;
        assert!(stream.next().await.expect("an event").is_ok());
        tokio::time::sleep(Duration::from_millis(600)).await;
        assert!(held(&queue) > 3000, "the client is slow, not gone");
        tokio::time::timeout(Duration::from_secs(10), settling)
            .await
            .expect("the window ends")
            .expect("settle");
        assert_nothing_waits(&queue);
        let (events, status) = ending(&mut stream).await;
        assert_eq!(events, 0);
        assert_eq!(
            status.expect("a status").code(),
            Code::InvalidArgument,
            "why the parse failed outlives its events"
        );
    }

    /// An idle client loses its events only when the server needs the room.
    #[tokio::test]
    async fn events_of_an_idle_client_wait_while_there_is_room() {
        let stall = Duration::from_millis(100);
        let (queue, mut stream) = queue_with_backlog(stall, None, 5_000);
        assert!(matches!(deliver(&queue, text(1000)).await, Delivery::Sent));
        assert!(matches!(deliver(&queue, trailer()).await, Delivery::Sent));
        let settling = queue.clone();
        let settling = tokio::spawn(async move { settling.settle().await });
        tokio::time::sleep(3 * stall + BACKLOG_CHECK).await;
        assert!(held(&queue) > 1000, "there is room");
        // A running parse is bounded by its slot, whatever it holds.
        let (mut running, _running_stream) = queue_with_backlog(stall, None, 5_000);
        running.metrics = Arc::clone(&queue.metrics);
        assert!(matches!(
            deliver(&running, text(100_000)).await,
            Delivery::Sent
        ));
        tokio::time::sleep(2 * BACKLOG_CHECK).await;
        assert!(held(&queue) > 101_000, "both calls keep their events");
        running.abandon(running.stalled(), None);
        assert!(held(&queue) > 1000);
        // Another finished call's events.
        let finished = &queue.metrics.event_bytes_finished;
        finished.fetch_add(5_000, Ordering::Relaxed);
        tokio::time::timeout(Duration::from_secs(10), settling)
            .await
            .expect("the backlog is looked at again")
            .expect("settle");
        assert_eq!(held(&queue), 0);
        assert_eq!(finished.load(Ordering::Relaxed), 5_000);
        let (events, status) = ending(&mut stream).await;
        assert_eq!(events, 0);
        assert_eq!(status.expect("a status").code(), Code::DeadlineExceeded);
    }

    /// An event larger than the queue takes the whole queue, and its own size
    /// of the room for all clients.
    #[tokio::test]
    async fn an_event_larger_than_the_queue_counts_with_its_size() {
        let stall = Duration::from_millis(100);
        let (queue, mut stream) = queue_with_backlog(stall, None, 128 * 1024);
        assert!(matches!(
            deliver(&queue, text(1024 * 1024)).await,
            Delivery::Sent
        ));
        assert!(held(&queue) > 1024 * 1024);
        assert_eq!(queue.bytes.available_permits(), 0);
        queue.end(Status::invalid_argument("malformed"));
        tokio::time::timeout(Duration::from_secs(10), queue.settle())
            .await
            .expect("more waits than there is room for");
        assert_nothing_waits(&queue);
        assert_eq!(ending(&mut stream).await.0, 0);

        let (queue, mut stream) = queue_with_backlog(stall, None, 128 * 1024);
        assert!(matches!(
            deliver(&queue, text(1024 * 1024)).await,
            Delivery::Sent
        ));
        assert!(stream.next().await.expect("an event").is_ok());
        assert_nothing_waits(&queue);
        assert_eq!(queue.bytes.available_permits(), queue.capacity);
    }

    /// A call that finds the backlog too large keeps its events when another
    /// has made the room before it goes.
    #[tokio::test]
    async fn no_more_events_are_freed_than_needed() {
        let (queue, _stream) = queue_with_backlog(STALL, None, 1_500);
        assert!(matches!(deliver(&queue, text(1000)).await, Delivery::Sent));
        assert!(matches!(deliver(&queue, trailer()).await, Delivery::Sent));
        let taken = queue.lock().taken;
        queue.finish();
        // Another call made room after this one saw that there was none.
        assert!(!queue.abandon(queue.stalled(), Some(taken)));
        assert!(held(&queue) > 1000);
        let finished = &queue.metrics.event_bytes_finished;
        finished.fetch_add(1_000, Ordering::Relaxed);
        assert!(queue.abandon(queue.stalled(), Some(taken)));
        assert_eq!(held(&queue), 0);
        assert_eq!(finished.load(Ordering::Relaxed), 1_000);
    }

    /// A status on its own is nothing to free.
    #[tokio::test]
    async fn a_client_that_took_every_event_lost_none() {
        let (queue, mut stream) = queue(STALL, None);
        assert!(matches!(deliver(&queue, text(1000)).await, Delivery::Sent));
        queue.end(Status::invalid_argument("malformed"));
        assert!(stream.next().await.expect("an event").is_ok());
        assert!(queue.abandon(queue.stalled(), None));
        assert_eq!(queue.metrics.parses_unread.load(Ordering::Relaxed), 0);
        let (events, status) = ending(&mut stream).await;
        assert_eq!(
            (events, status.expect("a status").code()),
            (0, Code::InvalidArgument)
        );
    }

    /// The parse has waited for this client for the whole window already.
    #[tokio::test]
    async fn a_client_that_stalled_the_parse_gets_no_second_window() {
        let stall = Duration::from_secs(1);
        let (queue, _stream) = queue(stall, None);
        assert!(matches!(
            deliver(&queue, text(60_000)).await,
            Delivery::Sent
        ));
        assert!(matches!(
            deliver(&queue, text(60_000)).await,
            Delivery::Stalled
        ));
        queue.end(queue.stalled());
        let ended = Instant::now();
        tokio::time::timeout(Duration::from_secs(10), queue.settle())
            .await
            .expect("no reason to wait");
        assert!(ended.elapsed() < stall / 2);
        assert_nothing_waits(&queue);
    }

    /// A client may upload everything before it reads, and a parse may find
    /// nothing to send for a long time. Neither counts against the client.
    #[tokio::test]
    async fn the_stall_window_of_a_finished_parse_starts_when_it_ends() {
        let stall = Duration::from_secs(1);
        let (queue, mut stream) = queue(stall, None);
        assert!(matches!(deliver(&queue, text(1000)).await, Delivery::Sent));
        tokio::time::sleep(2 * stall).await;
        assert!(matches!(deliver(&queue, trailer()).await, Delivery::Sent));
        let settling = queue.clone();
        let settling = tokio::spawn(async move { settling.settle().await });
        tokio::time::sleep(stall / 4).await;
        let (events, status) = ending(&mut stream).await;
        assert_eq!((events, status.is_none()), (2, true));
        settling.await.expect("settle");
    }

    #[tokio::test]
    async fn a_client_that_takes_everything_or_leaves_ends_the_wait() {
        let (queue, mut stream) = queue(STALL, None);
        assert!(matches!(deliver(&queue, text(1000)).await, Delivery::Sent));
        assert!(matches!(deliver(&queue, trailer()).await, Delivery::Sent));
        let settling = queue.clone();
        let settling = tokio::spawn(async move { settling.settle().await });
        tokio::time::sleep(Duration::from_millis(50)).await;
        let (events, status) = ending(&mut stream).await;
        assert_eq!((events, status.is_none()), (2, true));
        tokio::time::timeout(Duration::from_secs(5), settling)
            .await
            .expect("the wait ends with the last event")
            .expect("settle");
        queue.abandon(Status::internal("too late to matter"), None);
        assert_nothing_waits(&queue);

        let (queue, stream) = self::queue(STALL, None);
        assert!(matches!(deliver(&queue, text(1000)).await, Delivery::Sent));
        let settling = queue.clone();
        let settling = tokio::spawn(async move { settling.settle().await });
        tokio::time::sleep(Duration::from_millis(50)).await;
        drop(stream);
        tokio::time::timeout(Duration::from_secs(5), settling)
            .await
            .expect("the wait ends with the client")
            .expect("settle");
        assert_nothing_waits(&queue);
        assert!(matches!(deliver(&queue, text(1)).await, Delivery::Gone));
    }

    #[tokio::test]
    async fn an_abandoned_call_takes_no_more_events_and_wakes_its_stream() {
        let (queue, mut stream) = queue(STALL, None);
        let reading = tokio::spawn(async move { ending(&mut stream).await });
        tokio::time::sleep(Duration::from_millis(50)).await;
        queue.abandon(Status::deadline_exceeded("gone"), None);
        let (events, status) = tokio::time::timeout(Duration::from_secs(5), reading)
            .await
            .expect("the waiting stream is woken")
            .expect("read");
        assert_eq!((events, status.expect("a status").message()), (0, "gone"));
        assert!(matches!(deliver(&queue, text(1)).await, Delivery::Gone));
        assert_nothing_waits(&queue);
    }

    #[tokio::test]
    async fn a_client_that_took_an_event_just_now_is_not_idle() {
        let (queue, mut stream) = queue(STALL, None);
        assert!(matches!(deliver(&queue, text(1000)).await, Delivery::Sent));
        assert!(matches!(deliver(&queue, text(1000)).await, Delivery::Sent));
        assert!(matches!(deliver(&queue, trailer()).await, Delivery::Sent));
        let taken = queue.lock().taken;
        queue.finish();
        assert!(stream.next().await.expect("an event").is_ok());
        assert!(!queue.abandon(queue.stalled(), Some(taken)));
        let (events, status) = ending(&mut stream).await;
        assert_eq!((events, status.is_none()), (2, true));
    }

    /// The upload can end a call while the parse waits for room.
    #[tokio::test]
    async fn an_end_refuses_the_event_that_waits_for_room() {
        let (queue, mut stream) = queue(STALL, None);
        assert!(matches!(
            deliver(&queue, text(60_000)).await,
            Delivery::Sent
        ));
        let waiting = queue.clone();
        let waiting = tokio::spawn(async move { deliver(&waiting, text(60_000)).await });
        tokio::time::sleep(Duration::from_millis(50)).await;
        queue.end(Status::invalid_argument("options twice"));
        let refused = tokio::time::timeout(Duration::from_secs(5), waiting)
            .await
            .expect("the parse goes on at once")
            .expect("deliver");
        assert!(matches!(refused, Delivery::Gone));
        let (events, status) = ending(&mut stream).await;
        assert_eq!(
            (events, status.expect("a status").code()),
            (1, Code::InvalidArgument)
        );
    }

    #[tokio::test]
    async fn the_first_end_of_a_call_counts() {
        let (queue, mut stream) = queue(STALL, None);
        assert!(matches!(deliver(&queue, text(1)).await, Delivery::Sent));
        queue.end(Status::invalid_argument("first"));
        queue.end(Status::internal("second"));
        let (events, status) = ending(&mut stream).await;
        assert_eq!((events, status.expect("a status").message()), (1, "first"));
    }
}
