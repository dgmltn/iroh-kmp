use std::sync::{Arc, Mutex, MutexGuard};

use iroh_blobs::{api::TempTag, Hash};
use tokio::sync::watch;

use super::{node::NodeInner, queue::Mailbox, BlobListing};
use crate::error::IrohError;

/// A provider event for a live share, in the order the provider reported it.
#[derive(uniffi::Enum)]
pub enum ShareEvent {
    /// A peer opened a connection to this node.
    ClientConnected {
        connection_id: u64,
        endpoint_id: Option<String>,
    },
    /// The provider started sending one blob of the collection for a request. `item` is the
    /// blob's position in [`BlobShare::listing`]'s items; `None` marks the two blobs a
    /// collection carries for itself (its list of hashes and its file names). `size` is the
    /// blob's full size, even when the request asks for only part of it.
    TransferStarted {
        connection_id: u64,
        request_id: u64,
        item: Option<u64>,
        size: u64,
    },
    /// Bytes up to `end_offset` of the current blob have been sent.
    TransferProgress {
        connection_id: u64,
        request_id: u64,
        end_offset: u64,
    },
    /// A request finished successfully.
    ///
    /// `bytes_sent` counts the blob data the provider sent for it, including the collection's
    /// two small blobs of its own, but not the hashes that let the receiver verify that data.
    /// It cannot tell a listing from a delivery: to learn a file's size a receiver asks for its
    /// last 1 KiB, which for a file of 1 KiB or less is the whole file.
    ///
    /// `is_download` is true when the request asked for file data beyond that size probe, so
    /// use it, not a byte count, to recognise a delivery. A request for only the names, or for
    /// exactly the last chunk of each file it names, is not a download. A resumed download that
    /// needs only the last chunk of each file looks the same as a size probe and reports false.
    TransferCompleted {
        connection_id: u64,
        request_id: u64,
        bytes_sent: u64,
        is_download: bool,
    },
    /// A request ended early, for example because the peer disconnected.
    TransferAborted { connection_id: u64, request_id: u64 },
    /// A peer's connection closed. Each request reports on its own, so this can arrive before
    /// that connection's last `TransferCompleted` or `TransferAborted`.
    ConnectionClosed { connection_id: u64 },
}

/// Progress events are dropped once this many events are waiting, so an app that never reads
/// cannot grow the queue without bound through a long transfer.
const PROGRESS_BACKLOG: usize = 256;

/// A node's provider events, handed to whichever share is live.
pub(super) type EventQueue = Mailbox<ShareEvent>;

impl Mailbox<ShareEvent> {
    /// Queues `event`. Lifecycle events are always kept; `TransferProgress` is dropped while
    /// the reader is behind.
    pub(super) fn push_event(&self, event: ShareEvent) {
        self.push_with(|events| {
            if !matches!(event, ShareEvent::TransferProgress { .. })
                || events.len() < PROGRESS_BACKLOG
            {
                events.push_back(event);
            }
        });
    }
}

enum Slot {
    Free,
    /// `serve` is importing files; nothing is served yet.
    Importing,
    /// Serving the collection `root`, which holds `files` files.
    Serving {
        root: Hash,
        files: u64,
    },
}

/// What a node may serve: the root of its live share, or nothing. The provider serves any
/// blob in the store to anyone who asks for it by hash, and the store keeps every blob it was
/// given, so without this check a stopped share, or anything the node fetched, would stay
/// downloadable by anyone who knows the hash.
pub(super) struct LiveSlot(Mutex<Slot>);

impl LiveSlot {
    pub(super) fn new() -> Self {
        Self(Mutex::new(Slot::Free))
    }

    fn lock(&self) -> MutexGuard<'_, Slot> {
        self.0.lock().unwrap_or_else(|e| e.into_inner())
    }

    /// Claims the slot for a new share; false when one is already being imported or served.
    pub(super) fn reserve(&self) -> bool {
        let mut slot = self.lock();
        if !matches!(*slot, Slot::Free) {
            return false;
        }
        *slot = Slot::Importing;
        true
    }

    /// Starts serving the collection `root` of `files` files in the slot `reserve` claimed.
    pub(super) fn publish(&self, root: Hash, files: u64) {
        *self.lock() = Slot::Serving { root, files };
    }

    pub(super) fn release(&self) {
        *self.lock() = Slot::Free;
    }

    /// The number of files in the collection if a request for `hash` may be answered, or
    /// `None` if it must be refused.
    pub(super) fn files_served(&self, hash: &Hash) -> Option<u64> {
        match *self.lock() {
            Slot::Serving { root, files } if root == *hash => Some(files),
            _ => None,
        }
    }
}

/// What a live share keeps alive.
struct Held {
    /// Keeps the collection from being garbage collected.
    _tag: TempTag,
    /// Keeps the node serving even if the app dropped its handle to it.
    _node: Arc<NodeInner>,
}

/// A collection being served by a [`crate::BlobNode`]. Peers can fetch it with the ticket until
/// [`BlobShare::stop`] is called, the share is dropped, or the node shuts down. The share keeps
/// its node running, so dropping the node's handle does not end it.
#[derive(uniffi::Object)]
pub struct BlobShare {
    ticket: String,
    listing: BlobListing,
    /// Taken by the first release; `None` once the share is stopped.
    held: Mutex<Option<Held>>,
    events: Arc<EventQueue>,
    live: Arc<LiveSlot>,
    stopped: watch::Sender<bool>,
}

impl BlobShare {
    pub(super) fn new(
        ticket: String,
        listing: BlobListing,
        tag: TempTag,
        node: Arc<NodeInner>,
        events: Arc<EventQueue>,
        live: Arc<LiveSlot>,
    ) -> Self {
        Self {
            ticket,
            listing,
            held: Mutex::new(Some(Held {
                _tag: tag,
                _node: node,
            })),
            events,
            live,
            stopped: watch::channel(false).0,
        }
    }
}

#[uniffi::export]
impl BlobShare {
    /// The ticket a peer needs to fetch this share.
    pub fn ticket(&self) -> String {
        self.ticket.clone()
    }

    /// The files in the share, sorted by name.
    pub fn listing(&self) -> BlobListing {
        self.listing.clone()
    }

    /// The next provider event; `None` once the share is stopped or the node shut down.
    ///
    /// Only requests for this share produce transfer events. Unread `TransferProgress` events
    /// are dropped when the reader falls behind; every other event is kept until it is read,
    /// without bound.
    #[uniffi::method(async_runtime = "tokio")]
    pub async fn next(&self) -> Result<Option<ShareEvent>, IrohError> {
        let mut stopped = self.stopped.subscribe();
        if *stopped.borrow() {
            return Ok(None);
        }
        tokio::select! {
            event = self.events.pop() => Ok(event),
            _ = stopped.wait_for(|stopped| *stopped) => Ok(None),
        }
    }

    /// Stops serving the collection: the node refuses every new request for it, so the ticket
    /// no longer works. Transfers already under way run to completion. Idempotent.
    #[uniffi::method(async_runtime = "tokio")]
    pub async fn stop(&self) -> Result<(), IrohError> {
        self.release();
        Ok(())
    }
}

impl BlobShare {
    fn release(&self) {
        // Only the first release may free the slot: by a later one (a second `stop`, or the
        // drop of an already-stopped handle) the node may be serving a newer share.
        let held = self.held.lock().unwrap_or_else(|e| e.into_inner()).take();
        let Some(held) = held else { return };
        self.live.release();
        self.stopped.send_replace(true);
        // Last, as this may be the node's final reference, which starts its shutdown.
        drop(held);
    }
}

/// A share the app lost track of must not wedge the node, so dropping it stops it.
impl Drop for BlobShare {
    fn drop(&mut self) {
        self.release();
    }
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use super::*;

    fn progress(end_offset: u64) -> ShareEvent {
        ShareEvent::TransferProgress {
            connection_id: 1,
            request_id: 1,
            end_offset,
        }
    }

    #[tokio::test]
    async fn unread_queue_never_blocks_and_keeps_lifecycle_events() {
        let queue = EventQueue::new();
        let total = PROGRESS_BACKLOG as u64 * 10;
        tokio::time::timeout(Duration::from_secs(5), async {
            for i in 0..total {
                queue.push_event(ShareEvent::TransferStarted {
                    connection_id: 1,
                    request_id: i,
                    item: Some(0),
                    size: 1,
                });
                queue.push_event(progress(i));
                queue.push_event(ShareEvent::TransferCompleted {
                    connection_id: 1,
                    request_id: i,
                    bytes_sent: 1,
                    is_download: true,
                });
            }
        })
        .await
        .expect("pushing must not block");
        queue.close();

        let (mut started, mut completed) = (0, 0);
        let mut last_started = None;
        while let Some(event) = queue.pop().await {
            match event {
                ShareEvent::TransferStarted { request_id, .. } => {
                    assert_eq!(request_id, started);
                    last_started = Some(request_id);
                    started += 1;
                }
                ShareEvent::TransferCompleted { request_id, .. } => {
                    assert_eq!(request_id, completed);
                    completed += 1;
                }
                ShareEvent::TransferProgress { .. } => {}
                _ => {}
            }
        }
        assert_eq!((started, completed), (total, total));
        assert_eq!(last_started, Some(total - 1));
    }

    #[tokio::test]
    async fn progress_is_dropped_when_the_reader_is_behind() {
        let queue = EventQueue::new();
        for i in 0..PROGRESS_BACKLOG as u64 * 4 {
            queue.push_event(progress(i));
        }
        queue.close();
        let mut kept = 0;
        while queue.pop().await.is_some() {
            kept += 1;
        }
        assert_eq!(kept, PROGRESS_BACKLOG);
    }

    #[tokio::test]
    async fn clear_discards_unread_events() {
        let queue = EventQueue::new();
        queue.push_event(ShareEvent::ConnectionClosed { connection_id: 1 });
        queue.clear();
        queue.close();
        assert!(queue.pop().await.is_none());
    }
}
