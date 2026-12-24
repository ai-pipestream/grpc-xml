// SPDX-License-Identifier: Apache-2.0

//! The bounds on what a client uploads: how large one request message may
//! be, and how many bytes of chunks wait for the parser.

use std::sync::Arc;

use tokio::sync::{OwnedSemaphorePermit, Semaphore};
use tonic::Status;

/// Largest document chunk one request message may carry: 1 MiB. The options
/// are a request message too, so it holds for their `taxonomy` as well.
pub(crate) const MAX_CHUNK_BYTES: usize = 1024 * 1024;

/// What a request message may take on top of its chunk: the field tags and
/// lengths around it, and the options beside a taxonomy.
pub(crate) const MESSAGE_ALLOWANCE_BYTES: usize = 64 * 1024;

/// What a waiting chunk costs beside its bytes: its allocation and its place
/// in the queue. Without it a client sending one byte per message would have
/// millions of small allocations queued inside the budget.
const CHUNK_OVERHEAD_BYTES: usize = 64;

/// Bound, in bytes, of the chunks between the request stream and the parser,
/// the one it is reading included: two of the largest, so that the next is
/// there when the parser is done with one. In bytes and not in messages, so
/// that what one parse can make the server hold does not depend on the chunk
/// size the client picks.
pub(crate) const INBOUND_QUEUE_BYTES: usize = 2 * (MAX_CHUNK_BYTES + CHUNK_OVERHEAD_BYTES);

/// One chunk on the way to the parser, holding its share of the inbound
/// budget until it is dropped.
pub(crate) struct QueuedChunk {
    pub(crate) bytes: Vec<u8>,
    _share: OwnedSemaphorePermit,
}

impl QueuedChunk {
    /// Wait until the queue has room for `bytes`.
    ///
    /// What counts is the allocation, not its length: a message may carry the
    /// chunk field twice, and the last one is then read into the allocation
    /// of the first. One larger than the whole budget waits for the queue to
    /// empty and then goes alone.
    pub(crate) async fn admit(bytes: Vec<u8>, budget: &Arc<Semaphore>) -> Option<Self> {
        let cost = (bytes.capacity() + CHUNK_OVERHEAD_BYTES).min(INBOUND_QUEUE_BYTES);
        let share = Arc::clone(budget)
            .acquire_many_owned(u32::try_from(cost).ok()?)
            .await
            .ok()?;
        Some(Self {
            bytes,
            _share: share,
        })
    }
}

/// Refuse a chunk or a taxonomy over [`MAX_CHUNK_BYTES`].
pub(crate) fn within_limit(bytes: &[u8]) -> Result<(), Status> {
    if bytes.len() <= MAX_CHUNK_BYTES {
        return Ok(());
    }
    Err(over_limit(&format!("got {} bytes", bytes.len())))
}

/// The status for a request message that could not be read.
///
/// tonic reports a message over the size limit as `OUT_OF_RANGE`; gRPC's own
/// code for it, and this service's for every other limit, is
/// `RESOURCE_EXHAUSTED`.
pub(crate) fn request_error(status: Status) -> Status {
    if status.code() == tonic::Code::OutOfRange {
        over_limit(status.message())
    } else {
        status
    }
}

fn over_limit(detail: &str) -> Status {
    Status::resource_exhausted(format!(
        "a request message is over the limit; send chunks of at most {MAX_CHUNK_BYTES} bytes: \
         {detail}"
    ))
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use prost::Message as _;

    use super::*;
    use crate::proto::v1 as pb;

    #[tokio::test]
    async fn waiting_chunks_are_bounded_in_bytes_and_count_their_overhead() {
        let budget = Arc::new(Semaphore::new(INBOUND_QUEUE_BYTES));
        let admit = |len: usize| QueuedChunk::admit(vec![b'x'; len], &budget);
        let blocked = |len: usize| {
            let wait = admit(len);
            async move {
                tokio::time::timeout(Duration::from_millis(20), wait)
                    .await
                    .is_err()
            }
        };

        // Two of the largest chunks fill the queue; the next one waits for
        // one of them to go.
        let first = admit(MAX_CHUNK_BYTES).await;
        let second = admit(MAX_CHUNK_BYTES).await;
        assert!(first.is_some() && second.is_some());
        assert!(blocked(1).await, "the queue is full");
        drop(first);
        assert!(!blocked(MAX_CHUNK_BYTES).await, "the bytes came back");

        // An allocation larger than the queue waits for it to empty and then
        // goes alone.
        assert!(blocked(2 * INBOUND_QUEUE_BYTES).await);
        drop(second);
        let alone = tokio::time::timeout(Duration::from_secs(5), admit(2 * INBOUND_QUEUE_BYTES));
        let alone = alone.await.expect("the queue is empty");
        assert!(alone.is_some());
        assert!(blocked(1).await);
        drop(alone);

        // One-byte chunks do not pile up as millions of allocations.
        let mut tiny = Vec::new();
        while let Ok(chunk) = tokio::time::timeout(Duration::from_millis(20), admit(1)).await {
            tiny.push(chunk);
        }
        assert!((1_000..40_000).contains(&tiny.len()), "{}", tiny.len());
    }

    /// A message may carry its chunk field twice. The last value wins, and it
    /// is read into the allocation of the first.
    #[tokio::test]
    async fn a_short_chunk_in_a_large_allocation_costs_the_allocation() {
        let mut wire = Vec::new();
        for chunk in [vec![b'x'; MAX_CHUNK_BYTES], vec![b'x']] {
            pb::ParseXmlRequest {
                payload: Some(pb::parse_xml_request::Payload::Chunk(chunk)),
            }
            .encode(&mut wire)
            .expect("encode");
        }
        let message = pb::ParseXmlRequest::decode(wire.as_slice()).expect("decode");
        let Some(pb::parse_xml_request::Payload::Chunk(chunk)) = message.payload else {
            panic!("the message carries a chunk");
        };
        assert_eq!(chunk.len(), 1);

        let budget = Arc::new(Semaphore::new(INBOUND_QUEUE_BYTES));
        let queued = QueuedChunk::admit(chunk, &budget).await;
        assert!(queued.is_some());
        assert!(
            budget.available_permits() <= INBOUND_QUEUE_BYTES - MAX_CHUNK_BYTES,
            "{} bytes left",
            budget.available_permits()
        );
    }
}
