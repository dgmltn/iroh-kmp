use std::{
    collections::{hash_map::Entry, BTreeMap, HashMap},
    path::{Path, PathBuf},
    sync::{
        atomic::{AtomicU64, Ordering},
        Arc, Mutex, MutexGuard,
    },
    time::Duration,
};

use iroh::{protocol::Router, Endpoint};
use iroh_blobs::{
    api::{
        blobs::{AddPathOptions, AddProgressItem, ImportMode},
        Store, TempTag,
    },
    format::collection::Collection,
    protocol::{ChunkRanges, ChunkRangesExt, ChunkRangesSeq},
    provider::events::{
        AbortReason, ConnectMode, EventMask, EventSender, ObserveMode, ProviderMessage,
        RequestMode, RequestUpdate,
    },
    store::fs::FsStore,
    ticket::BlobTicket,
    BlobFormat, BlobsProtocol,
};
use n0_future::{BufferedStreamExt, StreamExt};
use tokio::{
    sync::{mpsc, watch, Mutex as AsyncMutex},
    task::{JoinHandle, JoinSet},
};
use walkdir::WalkDir;

use super::{
    fetch::Fetches,
    queue::CloseOnDrop,
    share::{BlobShare, EventQueue, LiveSlot, ShareEvent},
    sum_sizes, with_cause, BlobItem, BlobListing,
};
use crate::{
    config::{builder_from_options, EndpointOptions, RelayModeOption},
    error::IrohError,
};

/// How long to wait for the endpoint to learn its relay before issuing a ticket without it.
const ONLINE_TIMEOUT: Duration = Duration::from_secs(30);
/// Files imported concurrently; hashing is disk and CPU bound, so more than this just thrashes.
const IMPORT_PARALLELISM: usize = 4;
/// How long opening a store may take, including any wait for a node in this process that is
/// still closing it. iroh-blobs never returns from opening a store whose database it cannot
/// open (a read-only folder, or one in use by another process), so this is the backstop that
/// turns such a hang into an error.
pub(super) const STORE_OPEN_TIMEOUT: Duration = Duration::from_secs(10);

pub(super) fn shut_down() -> IrohError {
    IrohError::msg("the node has been shut down")
}

/// Store folders held by a node in this process, keyed by canonical path. The value is set to
/// true while that node is shutting down.
static OPEN_STORES: Mutex<BTreeMap<PathBuf, Arc<watch::Sender<bool>>>> =
    Mutex::new(BTreeMap::new());

fn open_stores() -> MutexGuard<'static, BTreeMap<PathBuf, Arc<watch::Sender<bool>>>> {
    OPEN_STORES.lock().unwrap_or_else(|e| e.into_inner())
}

/// A node's exclusive hold on its store folder. Opening a store that is already open hangs
/// inside iroh-blobs instead of failing, so a second node on the same folder is refused here.
struct StoreClaim {
    dir: PathBuf,
    closing: Arc<watch::Sender<bool>>,
}

impl StoreClaim {
    /// Claims `dir`, waiting for a node that is shutting down to let go of it. Fails at once if
    /// a running node holds it.
    async fn acquire(dir: PathBuf) -> Result<Self, IrohError> {
        loop {
            let mut released = {
                let mut open = open_stores();
                match open.get(&dir) {
                    None => {
                        let closing = Arc::new(watch::channel(false).0);
                        open.insert(dir.clone(), closing.clone());
                        return Ok(Self { dir, closing });
                    }
                    Some(closing) if !*closing.borrow() => {
                        return Err(IrohError::msg(format!(
                            "the store in {} is already open in another BlobNode",
                            dir.display()
                        )))
                    }
                    Some(closing) => closing.subscribe(),
                }
            };
            // The channel closes when the holder drops its claim.
            while released.changed().await.is_ok() {}
        }
    }

    /// Marks the store as on its way to closed, so a new open waits for it instead of failing.
    fn closing(&self) {
        self.closing.send_replace(true);
    }
}

impl Drop for StoreClaim {
    fn drop(&mut self) {
        let mut open = open_stores();
        if open
            .get(&self.dir)
            .is_some_and(|claim| Arc::ptr_eq(claim, &self.closing))
        {
            open.remove(&self.dir);
        }
    }
}

/// What `shutdown` tears down. Taken once, so a second `shutdown` is a no-op.
struct Running {
    router: Router,
    events_task: JoinHandle<()>,
    claim: StoreClaim,
    /// Dropped once the store is closed and its folder freed, which ends the wait of every
    /// receiver of [`NodeInner::stopped`].
    stopped: watch::Sender<()>,
}

impl Running {
    async fn stop(self) -> Result<(), IrohError> {
        // The router's shutdown also shuts down the blobs protocol, which closes the store, so
        // the store needs no separate shutdown (a second one errors).
        let result = self.router.shutdown().await.map_err(with_cause);
        // Aborting drops the provider's event sender and every per-request task, and closes
        // the event queue, which ends any pending `BlobShare::next`.
        self.events_task.abort();
        let _ = self.events_task.await;
        // Only now is the store closed, so only now may another node open it.
        drop(self.claim);
        drop(self.stopped);
        result
    }
}

/// The state behind a [`BlobNode`], shared with the node's live share so the share keeps the
/// node serving after the app drops its handle to the node.
pub(super) struct NodeInner {
    endpoint: Endpoint,
    blobs: BlobsProtocol,
    relays_enabled: bool,
    events: Arc<EventQueue>,
    live: Arc<LiveSlot>,
    fetches: Arc<Fetches>,
    importing: ImportCounters,
    running: AsyncMutex<Option<Running>>,
    /// Closed when the teardown has finished, for a `shutdown` that finds it already begun.
    stopped: watch::Receiver<()>,
    /// The runtime the node was opened on, where `Drop` hands its asynchronous teardown.
    runtime: tokio::runtime::Handle,
}

impl NodeInner {
    async fn shutdown(&self) -> Result<(), IrohError> {
        let Some(running) = self.running.lock().await.take() else {
            // An earlier `shutdown`, perhaps one whose caller stopped waiting, began the
            // teardown. Waiting for it keeps the promise that a returned `shutdown` means the
            // store is closed.
            let mut stopped = self.stopped.clone();
            while stopped.changed().await.is_ok() {}
            return Ok(());
        };
        // A task, not inline: a caller that stops waiting would otherwise cut the teardown
        // short and free the folder while the store is still open.
        self.spawn_teardown(running).await.map_err(with_cause)?
    }

    fn spawn_teardown(&self, running: Running) -> JoinHandle<Result<(), IrohError>> {
        running.claim.closing();
        let fetches = self.fetches.clone();
        self.runtime.spawn(async move {
            // In-flight fetches hold the endpoint and store; wait them out before closing either.
            fetches.stop_all().await;
            running.stop().await
        })
    }
}

/// A node can be freed by a garbage collector on any thread, with no runtime and nobody to
/// await anything, so the teardown `shutdown` would do runs as a task on the node's runtime.
/// If that runtime is gone, the task is dropped unrun, which still releases everything.
impl Drop for NodeInner {
    fn drop(&mut self) {
        if let Some(running) = self.running.get_mut().take() {
            drop(self.spawn_teardown(running));
        }
    }
}

/// How far the import behind a `serve` has got: `bytes` of the files' `total` bytes hashed.
#[derive(uniffi::Record, Debug, Clone, Copy, PartialEq, Eq)]
pub struct ImportProgress {
    pub bytes: u64,
    pub total: u64,
}

/// The running totals of the import under way, read by `BlobNode::import_progress`.
#[derive(Default)]
struct ImportCounters {
    bytes: AtomicU64,
    total: AtomicU64,
}

impl ImportCounters {
    fn start(&self, total: u64) {
        self.bytes.store(0, Ordering::Relaxed);
        self.total.store(total, Ordering::Relaxed);
    }
}

/// An endpoint plus a blob store that can serve files to peers speaking the iroh-blobs protocol,
/// and (with the fetch API) download from them.
#[derive(uniffi::Object)]
pub struct BlobNode {
    inner: Arc<NodeInner>,
}

#[uniffi::export]
impl BlobNode {
    /// Binds a new endpoint that accepts only the blobs ALPN and opens (or creates) the
    /// store in `store_dir`. `options: None` means the n0 preset with a fresh secret key.
    /// `options.alpns` is ignored.
    ///
    /// A store folder can be open in only one node at a time. Opening one that a running node in
    /// this process holds fails at once. Opening one whose node in this process is shutting down
    /// waits for that node to close it, and fails if that takes more than 10 seconds. Opening
    /// one that cannot be opened (for example a read-only folder, or one open in another
    /// process) fails after 10 seconds.
    #[uniffi::constructor(async_runtime = "tokio")]
    pub async fn open(
        store_dir: String,
        options: Option<EndpointOptions>,
    ) -> Result<Arc<Self>, IrohError> {
        Self::open_with(store_dir, options, STORE_OPEN_TIMEOUT).await
    }

    /// This node's endpoint id, in the same hex form as `IrohEndpoint::id`.
    pub fn id(&self) -> String {
        self.inner.endpoint.id().to_string()
    }

    /// Imports the files and folders at `paths` and serves them as one collection. Symlinks
    /// inside folders are skipped.
    ///
    /// One share at a time per node: a second call while one is live is an error. The node
    /// serves only its live share; it never serves anything it fetched.
    #[uniffi::method(async_runtime = "tokio")]
    pub async fn serve(&self, paths: Vec<String>) -> Result<Arc<BlobShare>, IrohError> {
        self.ensure_running()?;
        let inner = &self.inner;
        if !inner.live.reserve() {
            return Err(IrohError::msg(
                "a share is already being served; stop it first",
            ));
        }
        let reservation = Reservation(&inner.live);
        inner.events.clear();
        let (ticket, listing, tag) = inner.import(paths).await?;
        inner.live.publish(tag.hash(), listing.items.len() as u64);
        std::mem::forget(reservation);
        Ok(Arc::new(BlobShare::new(
            ticket,
            listing,
            tag,
            inner.clone(),
            inner.events.clone(),
            inner.live.clone(),
        )))
    }

    /// How far the import behind the latest `serve` has got, for showing progress while that
    /// call is still running. Both numbers are 0 before the first `serve` has listed its files,
    /// and `bytes` equals `total` once it has returned. The store reports its progress when it
    /// chooses, so `bytes` can move in large steps.
    pub fn import_progress(&self) -> ImportProgress {
        ImportProgress {
            bytes: self.inner.importing.bytes.load(Ordering::Relaxed),
            total: self.inner.importing.total.load(Ordering::Relaxed),
        }
    }

    /// Stops the router and the store. Does not delete `store_dir`. A live share stops with it,
    /// and every later call on the node fails.
    #[uniffi::method(async_runtime = "tokio")]
    pub async fn shutdown(&self) -> Result<(), IrohError> {
        self.inner.shutdown().await
    }
}

impl BlobNode {
    /// [`BlobNode::open`], giving up on opening the store after `store_open_timeout`.
    pub(super) async fn open_with(
        store_dir: String,
        options: Option<EndpointOptions>,
        store_open_timeout: Duration,
    ) -> Result<Arc<Self>, IrohError> {
        let mut options = options.unwrap_or_else(|| EndpointOptions {
            alpns: vec![],
            secret_key: None,
            relay_mode: None,
            address_lookup: true,
            bind_addr: None,
            external_addrs: None,
            warm_up_online: true,
        });
        let relays_enabled = !matches!(options.relay_mode, Some(RelayModeOption::Disabled));
        options.alpns.clear();
        let warm_up = options.warm_up_online;

        // The store first, so a store that cannot be opened leaves no endpoint behind.
        let opened = open_store(&store_dir, store_open_timeout).await?;
        let bound = match builder_from_options(options) {
            Ok(builder) => builder.alpns(vec![iroh_blobs::ALPN.to_vec()]).bind().await,
            Err(e) => {
                opened.close().await;
                return Err(e);
            }
        };
        let endpoint = match bound {
            Ok(endpoint) => endpoint,
            Err(e) => {
                opened.close().await;
                return Err(with_cause(e));
            }
        };
        let (store, claim) = opened.into_parts();
        if warm_up && relays_enabled {
            let ep = endpoint.clone();
            tokio::spawn(async move {
                let _ = ep.online().await;
            });
        }

        let (stopped_tx, stopped) = watch::channel(());
        let (provider_tx, provider_rx) = mpsc::channel(32);
        let events = Arc::new(EventQueue::new());
        let live = Arc::new(LiveSlot::new());
        let events_task = tokio::spawn(flatten_events(provider_rx, events.clone(), live.clone()));
        let blobs = BlobsProtocol::new(
            &store,
            Some(EventSender::new(
                provider_tx,
                EventMask {
                    connected: ConnectMode::Notify,
                    // Every get is put to `flatten_events`, which answers only those for the
                    // live share. The other request kinds name arbitrary blobs and are refused.
                    get: RequestMode::InterceptLog,
                    get_many: RequestMode::Disabled,
                    push: RequestMode::Disabled,
                    observe: ObserveMode::Intercept,
                    ..EventMask::DEFAULT
                },
            )),
        );
        let router = Router::builder(endpoint.clone())
            .accept(iroh_blobs::ALPN, blobs.clone())
            .spawn();

        Ok(Arc::new(Self {
            inner: Arc::new(NodeInner {
                endpoint,
                blobs,
                relays_enabled,
                events,
                live,
                fetches: Arc::default(),
                importing: ImportCounters::default(),
                running: AsyncMutex::new(Some(Running {
                    router,
                    events_task,
                    claim,
                    stopped: stopped_tx,
                })),
                stopped,
                runtime: tokio::runtime::Handle::current(),
            }),
        }))
    }
}

/// Frees the live slot if `serve` fails or its future is dropped before the share exists.
struct Reservation<'a>(&'a LiveSlot);

impl Drop for Reservation<'_> {
    fn drop(&mut self) {
        self.0.release();
    }
}

/// A store opened for a node that does not exist yet. If the node is never made, the store is
/// closed before its folder is freed, even when `open` is cancelled.
struct OpenedStore {
    parts: Option<(FsStore, StoreClaim)>,
    runtime: tokio::runtime::Handle,
}

impl OpenedStore {
    fn into_parts(mut self) -> (FsStore, StoreClaim) {
        // Only `close` and `Drop` empty `parts`, and both consume or end the value.
        self.parts.take().expect("the store is still held")
    }

    /// Closes the store, then frees its folder, in a task that a cancelled caller cannot stop.
    fn spawn_close(&mut self) -> Option<JoinHandle<()>> {
        let (store, claim) = self.parts.take()?;
        claim.closing();
        Some(self.runtime.spawn(async move {
            store.shutdown().await.ok();
            drop(claim);
        }))
    }

    async fn close(mut self) {
        if let Some(task) = self.spawn_close() {
            let _ = task.await;
        }
    }
}

/// Spawns rather than awaits, so it needs no runtime on the dropping thread; if the runtime is
/// gone, the task is dropped unrun, which still releases everything.
impl Drop for OpenedStore {
    fn drop(&mut self) {
        drop(self.spawn_close());
    }
}

/// Opens the store in `store_dir`, creating the folder, and claims it for this node.
async fn open_store(store_dir: &str, timeout: Duration) -> Result<OpenedStore, IrohError> {
    tokio::fs::create_dir_all(store_dir)
        .await
        .map_err(|e| IrohError::msg(format!("cannot create {store_dir}: {e}")))?;
    let dir = tokio::fs::canonicalize(store_dir)
        .await
        .map_err(|e| IrohError::msg(format!("{store_dir}: {e}")))?;
    // One deadline for both steps, so each failure can say which step it was stuck in.
    let deadline = tokio::time::Instant::now() + timeout;
    let claim = tokio::time::timeout_at(deadline, StoreClaim::acquire(dir.clone()))
        .await
        .map_err(|_| {
            IrohError::msg(format!(
                "the store in {} is still closing in another BlobNode in this process, which did \
                 not finish within {} seconds",
                dir.display(),
                timeout.as_secs()
            ))
        })??;
    let store = tokio::time::timeout_at(deadline, FsStore::load(&dir))
        .await
        .map_err(|_| {
            IrohError::msg(format!(
                "the store in {} did not open within {} seconds; it may be read-only or in use \
                 by another process",
                dir.display(),
                timeout.as_secs()
            ))
        })?
        .map_err(|e| {
            let cause = with_cause(e);
            IrohError::msg(format!(
                "cannot open the store in {}: {cause}",
                dir.display()
            ))
        })?;
    Ok(OpenedStore {
        parts: Some((store, claim)),
        runtime: tokio::runtime::Handle::current(),
    })
}

impl BlobNode {
    pub(crate) fn endpoint(&self) -> &Endpoint {
        &self.inner.endpoint
    }

    pub(crate) fn store(&self) -> &Store {
        self.inner.blobs.store()
    }

    pub(crate) fn fetches(&self) -> &Arc<Fetches> {
        &self.inner.fetches
    }

    /// Fails once `shutdown` has begun, so later calls do not reach a closed store.
    pub(crate) fn ensure_running(&self) -> Result<(), IrohError> {
        if self.inner.fetches.is_closed() {
            return Err(shut_down());
        }
        Ok(())
    }
}

#[cfg(test)]
impl BlobNode {
    /// Serves `root` as though a share for it were live, for collections built by hand.
    pub(super) fn serve_root_for_tests(&self, root: iroh_blobs::Hash, files: u64) {
        assert!(self.inner.live.reserve(), "a share is already live");
        self.inner.live.publish(root, files);
    }
}

impl NodeInner {
    async fn import(
        &self,
        paths: Vec<String>,
    ) -> Result<(String, BlobListing, TempTag), IrohError> {
        let (sources, total) = tokio::task::spawn_blocking(move || {
            let sources = collect_sources(&paths)?;
            // A file that cannot be measured fails its own import below, with a better error.
            let total = sources
                .iter()
                .map(|(_, path)| path.metadata().map_or(0, |m| m.len()))
                .sum::<u64>();
            Ok::<_, IrohError>((sources, total))
        })
        .await
        .map_err(with_cause)??;
        let counters = &self.importing;
        counters.start(total);
        let store = self.blobs.store();

        let mut imported = n0_future::stream::iter(sources)
            .map(|(name, path)| {
                let store = store.clone();
                async move {
                    let mut stream = store
                        .add_path_with_opts(AddPathOptions {
                            path,
                            mode: ImportMode::TryReference,
                            format: BlobFormat::Raw,
                        })
                        .stream()
                        .await;
                    let mut size = 0;
                    // How much of this file the counters already hold.
                    let mut counted = 0;
                    loop {
                        match stream.next().await {
                            Some(AddProgressItem::Size(s)) => size = s,
                            Some(AddProgressItem::OutboardProgress(offset)) => {
                                if offset > counted {
                                    counters
                                        .bytes
                                        .fetch_add(offset - counted, Ordering::Relaxed);
                                    counted = offset;
                                }
                            }
                            Some(AddProgressItem::Done(tag)) => {
                                counters
                                    .bytes
                                    .fetch_add(size.saturating_sub(counted), Ordering::Relaxed);
                                break Ok((name, tag, size));
                            }
                            Some(AddProgressItem::Error(e)) => {
                                let cause = with_cause(e);
                                break Err(IrohError::msg(format!(
                                    "error importing {name}: {cause}"
                                )));
                            }
                            Some(_) => {}
                            None => {
                                break Err(IrohError::msg(format!(
                                    "import of {name} ended without a result"
                                )))
                            }
                        }
                    }
                }
            })
            .buffered_unordered(IMPORT_PARALLELISM)
            .collect::<Vec<_>>()
            .await
            .into_iter()
            .collect::<Result<Vec<_>, IrohError>>()?;
        imported.sort_by(|a, b| a.0.cmp(&b.0));

        let items: Vec<BlobItem> = imported
            .iter()
            .map(|(name, tag, size)| BlobItem {
                name: name.clone(),
                size: *size,
                hash: tag.hash().to_hex().to_string(),
            })
            .collect();
        let total_size = sum_sizes(items.iter().map(|i| i.size))?;

        // The per-file tags can be dropped once the collection's tag exists; the collection
        // protects the blobs it references.
        let (collection, tags): (Collection, Vec<_>) = imported
            .into_iter()
            .map(|(name, tag, _)| ((name, tag.hash()), tag))
            .unzip();
        let tag = collection.store(store).await.map_err(with_cause)?;
        drop(tags);

        if self.relays_enabled {
            let _ = tokio::time::timeout(ONLINE_TIMEOUT, self.endpoint.online()).await;
        }
        let ticket = BlobTicket::new(self.endpoint.addr(), tag.hash(), BlobFormat::HashSeq);
        Ok((ticket.to_string(), BlobListing { items, total_size }, tag))
    }
}

/// Lists every regular file under `paths` with its collection name: the path relative to the
/// input's parent, `/`-separated, so a folder keeps its own name. Symlinks inside folders are
/// skipped, not followed. Blocks on the file system.
fn collect_sources(paths: &[String]) -> Result<Vec<(String, PathBuf)>, IrohError> {
    if paths.is_empty() {
        return Err(IrohError::msg("no paths to share"));
    }
    let mut sources: HashMap<String, PathBuf> = HashMap::new();
    for input in paths {
        let path = Path::new(input)
            .canonicalize()
            .map_err(|e| IrohError::msg(format!("{input}: {e}")))?;
        let root = path
            .parent()
            .ok_or_else(|| IrohError::msg(format!("{input} has no parent directory")))?;
        for entry in WalkDir::new(&path) {
            let entry = entry.map_err(IrohError::msg)?;
            if !entry.file_type().is_file() {
                continue;
            }
            let file = entry.into_path();
            let relative = file.strip_prefix(root).map_err(IrohError::msg)?;
            let name = collection_name(relative, &file)?;
            match sources.entry(name) {
                Entry::Occupied(other) => {
                    return Err(IrohError::msg(format!(
                        "two inputs are both named {:?}: {} and {}",
                        other.key(),
                        other.get().display(),
                        file.display()
                    )))
                }
                Entry::Vacant(slot) => {
                    slot.insert(file);
                }
            }
        }
    }
    if sources.is_empty() {
        return Err(IrohError::msg("the paths contain no regular files"));
    }
    Ok(sources.into_iter().collect())
}

/// The `/`-separated collection name for `relative`, the part of `file` below its input's
/// parent. Names that a receiver could not map back to a path are refused.
fn collection_name(relative: &Path, file: &Path) -> Result<String, IrohError> {
    let unsupported = |part: &dyn std::fmt::Debug| {
        IrohError::msg(format!(
            "unsupported path component {part:?} in {}",
            file.display()
        ))
    };
    let parts = relative
        .components()
        .map(|c| match c {
            std::path::Component::Normal(part) => part
                .to_str()
                .filter(|p| !p.contains('/') && !p.contains('\\'))
                .ok_or_else(|| unsupported(&part)),
            other => Err(unsupported(&other)),
        })
        .collect::<Result<Vec<_>, _>>()?;
    Ok(parts.join("/"))
}

/// Whether a get request for a collection of `files` files asks for file data beyond a size
/// probe. In a collection's request the ranges at offset 0 are for the hash sequence, at 1 for
/// the file names, and from 2 on for the files in order. A size probe asks for exactly the last
/// chunk of each file, as `get_hash_seq_and_sizes` does.
///
/// The ranges can name any offset, so the walk stops at the collection's last file, or sooner,
/// at the last offset the request spells out, after which its last ranges repeat.
fn asks_for_file_data(ranges: &ChunkRangesSeq, files: u64) -> bool {
    let probe = ChunkRanges::last_chunk();
    let wants_data = |asked: &ChunkRanges| !asked.is_empty() && *asked != probe;
    let end = files.saturating_add(2);
    let mut offsets = ranges.iter_infinite();
    for offset in 0..end {
        let Some(asked) = offsets.next() else {
            return false;
        };
        if offset >= 2 && wants_data(asked) {
            return true;
        }
        if offsets.is_at_end() {
            // `asked` now applies to every later offset, so to any file not yet looked at.
            let next_file = offset.max(1) + 1;
            return next_file < end && wants_data(asked);
        }
    }
    false
}

/// Turns the provider's message stream, plus each request's own update stream, into one
/// ordered-per-source queue of [`ShareEvent`]s, and decides which requests are answered: only
/// gets for the live share's root. Pushing never blocks, so the provider is never held up by a
/// slow reader. Ends when the provider drops its sender; when aborted, dropping the `JoinSet`
/// cancels the per-request tasks. Either way the queue is closed on the way out.
async fn flatten_events(
    mut messages: mpsc::Receiver<ProviderMessage>,
    out: Arc<EventQueue>,
    live: Arc<LiveSlot>,
) {
    let _close = CloseOnDrop(out.clone());
    let mut requests = JoinSet::new();
    loop {
        tokio::select! {
            message = messages.recv() => {
                let Some(message) = message else { break };
                match message {
                    ProviderMessage::ClientConnectedNotify(msg) => {
                        out.push_event(ShareEvent::ClientConnected {
                            connection_id: msg.connection_id,
                            endpoint_id: msg.endpoint_id.map(|id| id.to_string()),
                        });
                    }
                    ProviderMessage::ConnectionClosed(msg) => {
                        out.push_event(ShareEvent::ConnectionClosed {
                            connection_id: msg.inner.connection_id,
                        });
                    }
                    ProviderMessage::GetRequestReceived(msg) => {
                        let Some(files) = live.files_served(&msg.inner.request.hash) else {
                            msg.tx.send(Err(AbortReason::Permission)).await.ok();
                            continue;
                        };
                        let is_download = asks_for_file_data(&msg.inner.request.ranges, files);
                        msg.tx.send(Ok(())).await.ok();
                        let (connection_id, request_id) =
                            (msg.inner.connection_id, msg.inner.request_id);
                        let out = out.clone();
                        let mut rx = msg.rx;
                        requests.spawn(async move {
                            while let Ok(Some(update)) = rx.recv().await {
                                out.push_event(match update {
                                    // Child 0 of the request is the hash sequence and child 1
                                    // the names; the files follow in listing order.
                                    RequestUpdate::Started(m) => ShareEvent::TransferStarted {
                                        connection_id,
                                        request_id,
                                        item: m.index.checked_sub(2),
                                        size: m.size,
                                    },
                                    RequestUpdate::Progress(m) => ShareEvent::TransferProgress {
                                        connection_id,
                                        request_id,
                                        end_offset: m.end_offset,
                                    },
                                    RequestUpdate::Completed(m) => ShareEvent::TransferCompleted {
                                        connection_id,
                                        request_id,
                                        bytes_sent: m.stats.payload_bytes_sent,
                                        is_download,
                                    },
                                    RequestUpdate::Aborted(_) => ShareEvent::TransferAborted {
                                        connection_id,
                                        request_id,
                                    },
                                });
                            }
                        });
                    }
                    ProviderMessage::ObserveRequestReceived(msg) => {
                        msg.tx.send(Err(AbortReason::Permission)).await.ok();
                    }
                    // Anything else that asks for an answer is refused when it is dropped here.
                    _ => {}
                }
            }
            Some(_) = requests.join_next(), if !requests.is_empty() => {}
        }
    }
    while requests.join_next().await.is_some() {}
}

#[cfg(test)]
mod tests {
    use iroh_blobs::protocol::GetRequest;

    use super::*;

    fn ranges(request: GetRequest) -> ChunkRangesSeq {
        request.ranges
    }

    #[test]
    fn only_requests_for_file_data_beyond_the_size_probe_are_downloads() {
        let hash = iroh_blobs::Hash::new(b"x");
        let all = ChunkRanges::all;
        let probe = ChunkRangesSeq::from_ranges_infinite([all(), ChunkRanges::last_chunk()]);
        let names = ranges(
            GetRequest::builder()
                .root(all())
                .child(0, all())
                .build(hash),
        );
        let everything = ranges(GetRequest::all(hash));
        let second_file = ranges(GetRequest::builder().child(2, all()).build(hash));
        let partial = ranges(
            GetRequest::builder()
                .child(1, ChunkRanges::chunks(3..))
                .build(hash),
        );
        assert!(!asks_for_file_data(&probe, 3));
        assert!(!asks_for_file_data(&names, 3));
        assert!(asks_for_file_data(&everything, 3));
        assert!(asks_for_file_data(&second_file, 3));
        assert!(asks_for_file_data(&partial, 3));
        // Nothing past the collection's last file counts, however far the request reaches.
        assert!(asks_for_file_data(&second_file, 2));
        assert!(!asks_for_file_data(&second_file, 1));
        let far = ranges(GetRequest::builder().child(1 << 16, all()).build(hash));
        assert!(!asks_for_file_data(&far, 3));
        assert!(!asks_for_file_data(&everything, 0));
    }

    #[tokio::test]
    async fn a_shutdown_after_a_cancelled_one_waits_for_the_store_to_close() {
        let dir = tempfile::tempdir().unwrap();
        let store = dir.path().join("store");
        let node = BlobNode::open(
            store.to_str().unwrap().to_string(),
            super::super::tests::local(),
        )
        .await
        .unwrap();
        let mut first = Box::pin(node.shutdown());
        let polled = std::future::poll_fn(|cx| {
            std::task::Poll::Ready(std::future::Future::poll(first.as_mut(), cx))
        });
        assert!(polled.await.is_pending(), "shutdown finished in one poll");
        drop(first);
        tokio::time::timeout(Duration::from_secs(10), node.shutdown())
            .await
            .expect("the second shutdown hung")
            .unwrap();
        let dir = store.canonicalize().unwrap();
        assert!(
            !open_stores().contains_key(&dir),
            "shutdown returned while the store was still held"
        );
    }

    #[tokio::test]
    async fn an_open_that_outwaits_a_closing_holder_says_so() {
        let dir = tempfile::tempdir().unwrap();
        let store = dir.path().join("store");
        std::fs::create_dir(&store).unwrap();
        let held = StoreClaim::acquire(store.canonicalize().unwrap())
            .await
            .unwrap();
        held.closing();
        let opened = tokio::time::timeout(
            Duration::from_secs(10),
            BlobNode::open_with(
                store.to_str().unwrap().to_string(),
                super::super::tests::local(),
                Duration::from_secs(1),
            ),
        )
        .await
        .expect("an open behind a closing holder hung");
        let error = opened.err().expect("opened a store another node holds");
        assert!(error.to_string().contains("still closing"), "{error}");
        drop(held);
    }
}
