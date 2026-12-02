use std::{
    collections::HashMap,
    sync::{
        atomic::{AtomicU64, Ordering},
        Arc, Mutex, MutexGuard,
    },
    time::Duration,
};

use iroh_blobs::{
    api::{
        blobs::{ExportMode, ExportOptions, ExportProgressItem},
        remote::GetProgressItem,
        Store,
    },
    format::collection::Collection,
    get::request::get_hash_seq_and_sizes,
    hashseq::HashSeq,
    protocol::{ChunkRanges, GetRequest},
    ticket::BlobTicket,
    Hash,
};
use n0_future::StreamExt;
use tokio::{
    sync::Notify,
    task::{AbortHandle, JoinHandle},
};

use super::{
    dial,
    node::{shut_down, BlobNode},
    parse_hash,
    queue::{CloseOnDrop, Mailbox},
    request_failed, sum_sizes, with_cause, BlobItem, BlobListing, RESPONSE_TIMEOUT, STALL_TIMEOUT,
};
use crate::error::IrohError;

/// The largest hash sequence we will parse from a peer: 1M files at 32 bytes each.
const MAX_HASH_SEQ_BYTES: u64 = 32 * 1024 * 1024;
/// The largest metadata blob (the collection's file names) we will download. `list` holds it in
/// memory whole, and a hostile sender could otherwise make it any size.
const MAX_METADATA_BYTES: u64 = 16 * 1024 * 1024;

/// A step of a running [`BlobFetch`].
#[derive(uniffi::Enum, Debug, Clone, PartialEq, Eq)]
pub enum FetchEvent {
    /// Sent once, first. `already_local` counts bytes the store held before this fetch.
    Started { total_size: u64, already_local: u64 },
    /// Bytes of the whole transfer present so far, including `already_local`. Only the latest
    /// value is kept for a reader that falls behind, and it never decreases.
    Progress { bytes: u64 },
    /// The collection is complete in the store. `bytes_read` is what this fetch downloaded.
    Done { bytes_read: u64 },
}

/// How long the network may keep a `list` or `fetch` waiting. Tests shorten these.
#[derive(Clone, Copy)]
pub(super) struct Deadlines {
    /// For the sender to describe the collection, once connected.
    pub(super) response: Duration,
    /// For a download to go without receiving any bytes.
    pub(super) stall: Duration,
}

impl Deadlines {
    const DEFAULT: Self = Self {
        response: RESPONSE_TIMEOUT,
        stall: STALL_TIMEOUT,
    };
}

#[derive(Default)]
struct FetchesState {
    /// `None` from a fetch's registration until its task is spawned.
    running: HashMap<u64, Option<JoinHandle<()>>>,
    /// Set by `stop_all`; no fetch starts after it.
    closed: bool,
}

/// The fetch tasks a node has running, so `BlobNode::shutdown` can stop and await them: each
/// holds clones of the endpoint and store, which must be gone before the store is reopened.
#[derive(Default)]
pub(crate) struct Fetches {
    next_id: AtomicU64,
    state: Mutex<FetchesState>,
    /// Signalled when an entry of `running` is filled in or removed.
    changed: Notify,
}

impl Fetches {
    fn lock(&self) -> MutexGuard<'_, FetchesState> {
        self.state.lock().unwrap_or_else(|e| e.into_inner())
    }

    #[cfg(test)]
    pub(super) fn tracked(&self) -> usize {
        self.lock().running.len()
    }

    /// True once the node has begun shutting down.
    pub(crate) fn is_closed(&self) -> bool {
        self.lock().closed
    }

    /// Refuses new fetches, aborts every running one and waits until each has dropped its
    /// clones.
    pub(crate) async fn stop_all(&self) {
        loop {
            // Created before the state is read, so a change made after the read still wakes it.
            let changed = self.changed.notified();
            let (tasks, unspawned) = {
                let mut state = self.lock();
                state.closed = true;
                let tasks: Vec<_> = state
                    .running
                    .extract_if(|_, task| task.is_some())
                    .filter_map(|(_, task)| task)
                    .collect();
                (tasks, !state.running.is_empty())
            };
            for task in &tasks {
                task.abort();
            }
            for task in tasks {
                let _ = task.await;
            }
            if !unspawned {
                return;
            }
            // A fetch registered before the close is still being spawned; `track` hands its
            // task over, aborted, or `Untrack` reports that it never ran.
            changed.await;
        }
    }

    /// Hands over the task of the fetch registered as `id`, unless it has already ended.
    fn track(&self, id: u64, task: JoinHandle<()>) {
        let mut state = self.lock();
        let closed = state.closed;
        if let Some(slot) = state.running.get_mut(&id) {
            if closed {
                task.abort();
            }
            *slot = Some(task);
        }
        drop(state);
        self.changed.notify_waiters();
    }
}

/// Removes a fetch from the node's tracking when its task ends, however it ends.
struct Untrack {
    fetches: Arc<Fetches>,
    id: u64,
}

impl Drop for Untrack {
    fn drop(&mut self) {
        self.fetches.lock().running.remove(&self.id);
        self.fetches.changed.notify_waiters();
    }
}

type FetchQueue = Mailbox<Result<FetchEvent, IrohError>>;

impl Mailbox<Result<FetchEvent, IrohError>> {
    /// Queues a progress value. A reader that has not taken the previous one gets this one in
    /// its place, so an unread fetch holds at most one, and the download never waits.
    fn push_progress(&self, bytes: u64) {
        self.push_with(|events| match events.back_mut() {
            Some(Ok(FetchEvent::Progress { bytes: pending })) => *pending = bytes,
            _ => events.push_back(Ok(FetchEvent::Progress { bytes })),
        });
    }
}

/// A download of a collection into a node's store. Dropping it stops the download.
#[derive(uniffi::Object)]
pub struct BlobFetch {
    events: Arc<FetchQueue>,
    task: AbortHandle,
}

#[uniffi::export]
impl BlobFetch {
    /// The next event. A failed transfer is returned as `Err`, once. `None` means the fetch is
    /// over: after `Done`, or after `cancel`, an error or the node's shutdown, so only `Done`
    /// means the collection is complete.
    #[uniffi::method(async_runtime = "tokio")]
    pub async fn next(&self) -> Result<Option<FetchEvent>, IrohError> {
        self.events.pop().await.transpose()
    }

    /// Stops the download. Partial data stays in the store for a later fetch.
    pub fn cancel(&self) {
        self.task.abort();
    }
}

impl Drop for BlobFetch {
    fn drop(&mut self) {
        self.task.abort();
    }
}

#[uniffi::export]
impl BlobNode {
    /// Names, sizes and hashes of the collection behind `ticket`, without downloading file data.
    ///
    /// Fails if the sender cannot be reached within 30 seconds, if it then takes more than 30
    /// seconds to describe the collection, or if the collection's file names take more than
    /// 16 MiB.
    #[uniffi::method(async_runtime = "tokio")]
    pub async fn list(&self, ticket: String) -> Result<BlobListing, IrohError> {
        self.list_with(ticket, Deadlines::DEFAULT).await
    }

    /// Starts downloading everything behind `ticket` into this node's store, skipping what
    /// the store already holds. Returns at once: only unparseable ticket text, or a node that
    /// has shut down, fails here; every network or transfer failure arrives from
    /// `BlobFetch::next`.
    ///
    /// The fetch fails if the sender cannot be reached within 30 seconds, takes more than 30
    /// seconds to describe the collection, sends nothing for 60 seconds once the download is
    /// under way, or if the collection's file names take more than 16 MiB.
    #[uniffi::method(async_runtime = "tokio")]
    pub async fn fetch(&self, ticket: String) -> Result<Arc<BlobFetch>, IrohError> {
        self.fetch_with(ticket, Deadlines::DEFAULT).await
    }

    /// Copies one fully fetched blob to `target`, an absolute path, creating parent folders.
    /// Fails if `target` exists or the blob is not complete in the store.
    #[uniffi::method(async_runtime = "tokio")]
    pub async fn export(&self, hash: String, target: String) -> Result<(), IrohError> {
        self.ensure_running()?;
        let hash = parse_hash(&hash)?;
        let target = std::path::PathBuf::from(target);
        if !target.is_absolute() {
            return Err(IrohError::msg(format!(
                "the export target must be an absolute path, got {}",
                target.display()
            )));
        }
        // Not atomic with the copy below; a file created in between is the caller's race.
        if tokio::fs::symlink_metadata(&target).await.is_ok() {
            return Err(IrohError::msg(format!(
                "{} already exists",
                target.display()
            )));
        }
        let store = self.store();
        let state = store.observe(hash).await.map_err(with_cause)?;
        if !state.is_complete() {
            return Err(IrohError::msg(format!("blob {hash} is not fully fetched")));
        }
        if let Some(parent) = target.parent() {
            tokio::fs::create_dir_all(parent)
                .await
                .map_err(|e| IrohError::msg(format!("cannot create {}: {e}", parent.display())))?;
        }
        let mut stream = store
            .export_with_opts(ExportOptions {
                hash,
                target,
                mode: ExportMode::Copy,
            })
            .stream()
            .await;
        while let Some(item) = stream.next().await {
            match item {
                ExportProgressItem::Error(e) => {
                    let cause = with_cause(e);
                    return Err(IrohError::msg(format!("error exporting {hash}: {cause}")));
                }
                ExportProgressItem::Done => return Ok(()),
                _ => {}
            }
        }
        Err(IrohError::msg("the export ended without a result"))
    }
}

impl BlobNode {
    pub(super) async fn list_with(
        &self,
        ticket: String,
        deadlines: Deadlines,
    ) -> Result<BlobListing, IrohError> {
        self.ensure_running()?;
        let ticket = collection_ticket(&ticket)?;
        let hash = ticket.hash();
        let store = self.store();

        let local = store
            .remote()
            .local(ticket.hash_and_format())
            .await
            .map_err(with_cause)?;
        let sizes = if local.is_complete() {
            stored_sizes(store, hash).await?.1
        } else {
            let connection = dial(self.endpoint(), ticket.addr().clone()).await?;
            let describe = async {
                let (_, sizes) =
                    get_hash_seq_and_sizes(&connection, &hash, MAX_HASH_SEQ_BYTES, None)
                        .await
                        .map_err(|e| request_failed(ticket.addr().id, e))?;
                check_metadata_size(&sizes)?;
                // The names live in the metadata blob, which is the hash sequence's first child.
                let request = GetRequest::builder()
                    .root(ChunkRanges::all())
                    .child(0, ChunkRanges::all())
                    .build(hash);
                let mut progress = store
                    .remote()
                    .execute_get(connection.clone(), request)
                    .stream();
                loop {
                    match progress.next().await {
                        Some(GetProgressItem::Done(_)) => break,
                        Some(GetProgressItem::Error(e)) => return Err(with_cause(e)),
                        Some(GetProgressItem::Progress(_)) => {}
                        None => return Err(IrohError::msg("the listing ended unexpectedly")),
                    }
                }
                Ok(sizes.to_vec())
            };
            tokio::time::timeout(deadlines.response, describe)
                .await
                .map_err(|_| no_answer(&ticket, deadlines.response))??
        };

        let collection = Collection::load(hash, store).await.map_err(with_cause)?;
        // `sizes` has one entry per hash sequence child: the metadata blob, then the files.
        if sizes.len() != collection.len() + 1 {
            return Err(IrohError::msg(
                "the collection's sizes do not match its files",
            ));
        }
        let items: Vec<BlobItem> = collection
            .iter()
            .zip(&sizes[1..])
            .map(|((name, hash), size)| BlobItem {
                name: name.clone(),
                size: *size,
                hash: hash.to_hex().to_string(),
            })
            .collect();
        let total_size = sum_sizes(items.iter().map(|i| i.size))?;
        Ok(BlobListing { items, total_size })
    }

    pub(super) async fn fetch_with(
        &self,
        ticket: String,
        deadlines: Deadlines,
    ) -> Result<Arc<BlobFetch>, IrohError> {
        let ticket = collection_ticket(&ticket)?;
        let events = Arc::new(FetchQueue::new());
        let endpoint = self.endpoint().clone();
        let store = self.store().clone();
        let fetches = self.fetches().clone();
        let id = fetches.next_id.fetch_add(1, Ordering::Relaxed);
        {
            // Registered before the spawn, and with the lock released for it: a runtime that is
            // shutting down drops the task inside `spawn`, and the task's `Untrack` takes the
            // lock. Registering under the same lock as the check keeps a shutdown from slipping
            // in between.
            let mut state = fetches.lock();
            if state.closed {
                return Err(shut_down());
            }
            state.running.insert(id, None);
        }
        let task = tokio::spawn({
            let untrack = Untrack {
                fetches: fetches.clone(),
                id,
            };
            let events = events.clone();
            async move {
                let _untrack = untrack;
                let _close = CloseOnDrop(events.clone());
                if let Err(e) = run_fetch(endpoint, store, ticket, deadlines, &events).await {
                    events.push(Err(e));
                }
            }
        });
        let abort = task.abort_handle();
        fetches.track(id, task);
        Ok(Arc::new(BlobFetch {
            events,
            task: abort,
        }))
    }
}

fn collection_ticket(text: &str) -> Result<BlobTicket, IrohError> {
    let ticket: BlobTicket = text.trim().parse().map_err(IrohError::msg)?;
    if !ticket.format().is_hash_seq() {
        return Err(IrohError::msg("not a collection ticket"));
    }
    Ok(ticket)
}

fn no_answer(ticket: &BlobTicket, after: Duration) -> IrohError {
    IrohError::msg(format!(
        "the sender {} did not describe the collection within {} seconds",
        ticket.addr().id,
        after.as_secs()
    ))
}

/// Refuses a collection whose metadata blob, child 0 of the hash sequence, is over the cap.
fn check_metadata_size(sizes: &[u64]) -> Result<(), IrohError> {
    match sizes.first() {
        Some(&size) if size > MAX_METADATA_BYTES => Err(IrohError::msg(format!(
            "the collection's file names take {size} bytes, more than the {} MiB allowed",
            MAX_METADATA_BYTES / (1024 * 1024)
        ))),
        Some(_) => Ok(()),
        None => Err(IrohError::msg("the collection has no metadata")),
    }
}

/// Sizes of a complete hash sequence held locally: the sequence itself, then each child.
async fn stored_sizes(store: &Store, hash: Hash) -> Result<(u64, Vec<u64>), IrohError> {
    let size_of = |hash: Hash| async move {
        let state = store.observe(hash).await.map_err(with_cause)?;
        state
            .validated_size()
            .ok_or_else(|| IrohError::msg(format!("blob {hash} has no known size")))
    };
    let root = size_of(hash).await?;
    let seq = store.get_bytes(hash).await.map_err(with_cause)?;
    let seq = HashSeq::try_from(seq).map_err(with_cause)?;
    let mut children = Vec::with_capacity(seq.len());
    for child in seq.iter() {
        children.push(size_of(child).await?);
    }
    Ok((root, children))
}

async fn run_fetch(
    endpoint: iroh::Endpoint,
    store: Store,
    ticket: BlobTicket,
    deadlines: Deadlines,
    events: &FetchQueue,
) -> Result<(), IrohError> {
    let content = ticket.hash_and_format();
    let local = store.remote().local(content).await.map_err(with_cause)?;
    let already_local = local.local_bytes();

    if local.is_complete() {
        let (root, children) = stored_sizes(&store, ticket.hash()).await?;
        let total_size = sum_sizes(std::iter::once(root).chain(children))?;
        events.push(Ok(FetchEvent::Started {
            total_size,
            already_local: total_size,
        }));
        events.push(Ok(FetchEvent::Done { bytes_read: 0 }));
        return Ok(());
    }

    let connection = dial(&endpoint, ticket.addr().clone()).await?;
    let (seq, sizes) = tokio::time::timeout(
        deadlines.response,
        get_hash_seq_and_sizes(&connection, &ticket.hash(), MAX_HASH_SEQ_BYTES, None),
    )
    .await
    .map_err(|_| no_answer(&ticket, deadlines.response))?
    .map_err(|e| request_failed(ticket.addr().id, e))?;
    check_metadata_size(&sizes)?;
    // The sizes cover the children only; the hash sequence is 32 bytes per entry.
    let total_size = sum_sizes(sizes.iter().copied().chain([32 * seq.len() as u64]))?;
    events.push(Ok(FetchEvent::Started {
        total_size,
        already_local,
    }));

    let mut progress = store
        .remote()
        .execute_get(connection, local.missing())
        .stream();
    let mut reported = 0;
    loop {
        let item = tokio::time::timeout(deadlines.stall, progress.next())
            .await
            .map_err(|_| {
                IrohError::msg(format!(
                    "the sender stopped responding: nothing received for {} seconds",
                    deadlines.stall.as_secs()
                ))
            })?;
        match item {
            Some(GetProgressItem::Progress(bytes)) => {
                let bytes = already_local.saturating_add(bytes);
                if bytes > reported {
                    reported = bytes;
                    events.push_progress(bytes);
                }
            }
            Some(GetProgressItem::Done(stats)) => {
                events.push(Ok(FetchEvent::Done {
                    bytes_read: stats.payload_bytes_read,
                }));
                return Ok(());
            }
            Some(GetProgressItem::Error(e)) => return Err(with_cause(e)),
            None => return Err(IrohError::msg("the download ended unexpectedly")),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn unread_progress_is_coalesced_between_reliable_events() {
        let queue = FetchQueue::new();
        queue.push(Ok(FetchEvent::Started {
            total_size: 100,
            already_local: 0,
        }));
        for bytes in 1..=100 {
            queue.push_progress(bytes);
        }
        queue.push(Ok(FetchEvent::Done { bytes_read: 100 }));
        queue.close();
        let mut events = Vec::new();
        while let Some(event) = queue.pop().await {
            events.push(event.unwrap());
        }
        assert_eq!(
            events,
            [
                FetchEvent::Started {
                    total_size: 100,
                    already_local: 0
                },
                FetchEvent::Progress { bytes: 100 },
                FetchEvent::Done { bytes_read: 100 },
            ]
        );
    }

    #[test]
    fn oversized_metadata_is_refused() {
        assert!(check_metadata_size(&[MAX_METADATA_BYTES, 1]).is_ok());
        assert!(check_metadata_size(&[MAX_METADATA_BYTES + 1, 1]).is_err());
        assert!(check_metadata_size(&[]).is_err());
    }
}
