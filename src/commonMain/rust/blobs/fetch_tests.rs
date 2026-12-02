use std::{
    sync::Arc,
    time::{Duration, Instant},
};

use iroh::protocol::Router;
use iroh_blobs::{
    api::TempTag,
    format::collection::Collection,
    protocol::GetRequest,
    provider::events::{EventMask, EventSender, ProviderMessage, ThrottleMode},
    store::mem::MemStore,
    ticket::BlobTicket,
    BlobFormat, BlobsProtocol, Hash,
};

use super::{
    fetch::Deadlines,
    tests::{local, node, noise, path_in, tree},
    *,
};

/// Longer than any of these tests should take to fail, so a hang fails the test instead.
const HANG: Duration = Duration::from_secs(20);

pub(super) async fn drain(fetch: &BlobFetch) -> Result<Vec<FetchEvent>, IrohError> {
    let mut events = Vec::new();
    while let Some(event) = fetch.next().await? {
        events.push(event);
    }
    Ok(events)
}

fn names_and_sizes(listing: &BlobListing) -> Vec<(String, u64)> {
    listing
        .items
        .iter()
        .map(|i| (i.name.clone(), i.size))
        .collect()
}

fn path_str(path: std::path::PathBuf) -> String {
    path.to_str().unwrap().to_string()
}

/// A sender sharing `pics/b.bin` (64 KiB of 7s) and `pics/sub/a.bin` (empty), and a receiver.
async fn pair() -> (
    Arc<BlobNode>,
    Arc<BlobNode>,
    Arc<BlobShare>,
    Vec<tempfile::TempDir>,
) {
    let (sender, sender_dir) = node().await;
    let (receiver, receiver_dir) = node().await;
    let files = tree(&[("pics/b.bin", &[7u8; 65536]), ("pics/sub/a.bin", &[])]);
    let share = sender.serve(vec![path_in(&files, "pics")]).await.unwrap();
    (
        sender,
        receiver,
        share,
        vec![sender_dir, receiver_dir, files],
    )
}

#[tokio::test]
async fn list_matches_what_was_served_without_fetching_files() {
    let (_sender, receiver, share, _keep) = pair().await;
    let out = tempfile::tempdir().unwrap();
    let listing = receiver.list(share.ticket()).await.unwrap();
    assert_eq!(names_and_sizes(&listing), names_and_sizes(&share.listing()));
    assert_eq!(listing.total_size, 65536);
    assert_eq!(
        listing.items.iter().map(|i| &i.hash).collect::<Vec<_>>(),
        share
            .listing()
            .items
            .iter()
            .map(|i| &i.hash)
            .collect::<Vec<_>>()
    );
    // The file data is not in the receiver's store yet.
    assert!(receiver
        .export(
            listing.items[0].hash.clone(),
            path_str(out.path().join("b.bin"))
        )
        .await
        .is_err());
    assert!(!out.path().join("b.bin").exists());
}

#[tokio::test]
async fn fetch_then_export_round_trips_bytes() {
    let (_sender, receiver, share, _keep) = pair().await;
    let out = tempfile::tempdir().unwrap();
    // Not `receiver.list`: that would put the collection's index in the store first.
    let listing = share.listing();
    let fetch = receiver.fetch(share.ticket()).await.unwrap();
    let events = drain(&fetch).await.unwrap();
    assert!(matches!(
        events.first(),
        Some(FetchEvent::Started {
            already_local: 0,
            ..
        })
    ));
    assert!(matches!(events.last(), Some(FetchEvent::Done { .. })));
    let Some(FetchEvent::Started { total_size, .. }) = events.first() else {
        unreachable!()
    };
    let mut last = 0;
    for event in &events {
        if let FetchEvent::Progress { bytes } = event {
            assert!(*bytes >= last, "progress went backwards");
            last = *bytes;
        }
    }
    assert_eq!(last, *total_size);

    for item in &listing.items {
        receiver
            .export(item.hash.clone(), path_str(out.path().join(&item.name)))
            .await
            .unwrap();
    }
    assert_eq!(
        std::fs::read(out.path().join("pics/b.bin")).unwrap(),
        vec![7u8; 65536]
    );
    assert_eq!(
        std::fs::read(out.path().join("pics/sub/a.bin")).unwrap(),
        Vec::<u8>::new()
    );
    assert!(fetch.next().await.unwrap().is_none());
}

#[tokio::test]
async fn export_never_overwrites_and_writes_only_the_target() {
    let (_sender, receiver, share, _keep) = pair().await;
    let out = tempfile::tempdir().unwrap();
    let out = |name: &str| path_str(out.path().join(name));
    let listing = receiver.list(share.ticket()).await.unwrap();
    drain(&receiver.fetch(share.ticket()).await.unwrap())
        .await
        .unwrap();
    let hash = listing.items[0].hash.clone();

    std::fs::write(out("keep.txt"), b"mine").unwrap();
    assert!(receiver
        .export(hash.clone(), out("keep.txt"))
        .await
        .is_err());
    assert_eq!(std::fs::read(out("keep.txt")).unwrap(), b"mine");
    assert!(receiver.export("zz".into(), out("x")).await.is_err());
    assert!(!std::path::Path::new(&out("x")).exists());
    let absent = Hash::new(b"absent").to_hex().to_string();
    assert!(receiver.export(absent, out("y")).await.is_err());
    assert!(!std::path::Path::new(&out("y")).exists());
    // A failed export does not leave parent folders behind either.
    let absent = Hash::new(b"absent").to_hex().to_string();
    assert!(receiver.export(absent, out("deep/er/z")).await.is_err());
    assert!(!std::path::Path::new(&out("deep")).exists());
}

#[tokio::test]
async fn hostile_names_come_back_verbatim_and_touch_nothing() {
    let (sender, sender_dir) = node().await;
    let (receiver, receiver_dir) = node().await;
    let store = sender.store();
    let first = store.add_bytes(b"one".to_vec()).temp_tag().await.unwrap();
    let second = store.add_bytes(b"two".to_vec()).temp_tag().await.unwrap();
    let mut collection = Collection::default();
    collection.push("../evil".into(), first.hash());
    collection.push("/abs/evil".into(), second.hash());
    let tag = collection.store(store).await.unwrap();
    sender.serve_root_for_tests(tag.hash(), 2);
    let ticket = BlobTicket::new(sender.endpoint().addr(), tag.hash(), BlobFormat::HashSeq);

    let names: Vec<_> = receiver
        .list(ticket.to_string())
        .await
        .unwrap()
        .items
        .into_iter()
        .map(|i| i.name)
        .collect();
    assert_eq!(names, ["../evil", "/abs/evil"]);
    drain(&receiver.fetch(ticket.to_string()).await.unwrap())
        .await
        .unwrap();

    for base in [receiver_dir.path(), sender_dir.path()] {
        assert!(!base.join("evil").exists());
        assert!(!base.join("store/evil").exists());
        assert!(!base.parent().unwrap().join("evil").exists());
    }
    assert!(!std::path::Path::new("/abs/evil").exists());
}

#[tokio::test]
async fn unreachable_sender_fails_within_the_dial_timeout() {
    let (sender, receiver, share, _keep) = pair().await;
    let ticket = share.ticket();
    sender.shutdown().await.unwrap();
    let started = Instant::now();
    let fetch = receiver.fetch(ticket.clone()).await.unwrap();
    let (listed, fetched) = tokio::join!(receiver.list(ticket), fetch.next());
    assert!(listed.is_err());
    assert!(fetched.is_err());
    assert!(started.elapsed() < Duration::from_secs(45));
    assert!(fetch.next().await.unwrap().is_none());
}

/// An endpoint that accepts blobs connections and never answers on them.
async fn silent_peer() -> (iroh::Endpoint, iroh::EndpointAddr) {
    let endpoint = crate::config::builder_from_options(local().unwrap())
        .unwrap()
        .alpns(vec![iroh_blobs::ALPN.to_vec()])
        .bind()
        .await
        .unwrap();
    let accept = endpoint.clone();
    tokio::spawn(async move {
        let mut held = Vec::new();
        while let Some(incoming) = accept.accept().await {
            if let Ok(connection) = incoming.await {
                held.push(connection);
            }
        }
    });
    let addr = endpoint.addr();
    (endpoint, addr)
}

#[tokio::test]
async fn a_silent_sender_fails_list_and_fetch_within_the_response_deadline() {
    let (receiver, _dir) = node().await;
    let (_silent, addr) = silent_peer().await;
    let ticket = BlobTicket::new(addr, Hash::new(b"x"), BlobFormat::HashSeq).to_string();
    let started = Instant::now();
    let fetch = receiver.fetch(ticket.clone()).await.unwrap();
    let (listed, fetched) =
        tokio::time::timeout(RESPONSE_TIMEOUT + Duration::from_secs(10), async {
            tokio::join!(receiver.list(ticket), fetch.next())
        })
        .await
        .expect("list and fetch against a silent sender hung");
    assert!(listed.is_err());
    assert!(fetched.is_err());
    assert!(started.elapsed() < RESPONSE_TIMEOUT + Duration::from_secs(5));
}

/// A provider serving one file of `data` that stops sending once it has sent `budget` bytes,
/// without closing anything. Returns what must stay alive, and the ticket.
async fn stalling_sender(budget: u64, data: Vec<u8>) -> (Router, MemStore, Vec<TempTag>, String) {
    let store = MemStore::new();
    let file = store.add_bytes(data).temp_tag().await.unwrap();
    let mut collection = Collection::default();
    collection.push("big.bin".into(), file.hash());
    let root = collection.store(&store).await.unwrap();
    let (tx, mut rx) = tokio::sync::mpsc::channel(32);
    let events = EventSender::new(
        tx,
        EventMask {
            throttle: ThrottleMode::Intercept,
            ..EventMask::DEFAULT
        },
    );
    tokio::spawn(async move {
        let (mut sent, mut withheld) = (0, Vec::new());
        while let Some(message) = rx.recv().await {
            if let ProviderMessage::Throttle(message) = message {
                sent += message.inner.size;
                if sent <= budget {
                    message.tx.send(Ok(())).await.ok();
                } else {
                    withheld.push(message.tx);
                }
            }
        }
    });
    let endpoint = crate::config::builder_from_options(local().unwrap())
        .unwrap()
        .alpns(vec![iroh_blobs::ALPN.to_vec()])
        .bind()
        .await
        .unwrap();
    let router = Router::builder(endpoint.clone())
        .accept(iroh_blobs::ALPN, BlobsProtocol::new(&store, Some(events)))
        .spawn();
    let ticket = BlobTicket::new(endpoint.addr(), root.hash(), BlobFormat::HashSeq).to_string();
    (router, store, vec![file, root], ticket)
}

#[tokio::test]
async fn a_sender_that_stops_sending_fails_the_fetch() {
    let (receiver, _dir) = node().await;
    let (_router, _store, _tags, ticket) =
        stalling_sender(1024 * 1024, noise(4 * 1024 * 1024)).await;
    let stall = Duration::from_secs(2);
    let fetch = receiver
        .fetch_with(
            ticket,
            Deadlines {
                response: RESPONSE_TIMEOUT,
                stall,
            },
        )
        .await
        .unwrap();
    let started = Instant::now();
    let error = tokio::time::timeout(HANG, drain(&fetch))
        .await
        .expect("a stalled fetch never failed")
        .expect_err("a stalled fetch succeeded");
    assert!(error.to_string().contains("stopped responding"), "{error}");
    assert!(started.elapsed() >= stall);
}

/// Total size of the files under `path`.
fn disk_usage(path: &std::path::Path) -> u64 {
    walkdir::WalkDir::new(path)
        .into_iter()
        .flatten()
        .filter(|e| e.file_type().is_file())
        .map(|e| e.metadata().unwrap().len())
        .sum()
}

#[tokio::test]
async fn an_oversized_metadata_blob_is_refused_before_it_is_downloaded() {
    let (sender, _sender_dir) = node().await;
    let (receiver, receiver_dir) = node().await;
    let store = sender.store();
    let file = store.add_bytes(b"one".to_vec()).temp_tag().await.unwrap();
    let mut collection = Collection::default();
    collection.push("a".repeat(17 * 1024 * 1024), file.hash());
    let root = collection.store(store).await.unwrap();
    let ticket = BlobTicket::new(sender.endpoint().addr(), root.hash(), BlobFormat::HashSeq);
    // Serve it as the live share, so only the cap can refuse it.
    sender.serve_root_for_tests(root.hash(), 1);
    let before = disk_usage(receiver_dir.path());

    let listed = tokio::time::timeout(HANG, receiver.list(ticket.to_string()))
        .await
        .expect("list hung");
    assert!(listed.is_err());
    let fetch = receiver.fetch(ticket.to_string()).await.unwrap();
    let fetched = tokio::time::timeout(HANG, drain(&fetch))
        .await
        .expect("fetch hung");
    assert!(fetched.is_err());
    let grown = disk_usage(receiver_dir.path()).saturating_sub(before);
    assert!(
        grown < 1024 * 1024,
        "the receiver's store grew by {grown} bytes"
    );
}

#[tokio::test]
async fn interrupted_fetch_resumes_from_the_same_store() {
    let (sender, _sender_dir) = node().await;
    let receiver_dir = tempfile::tempdir().unwrap();
    let store_dir = path_str(receiver_dir.path().join("store"));
    let receiver = BlobNode::open(store_dir.clone(), local()).await.unwrap();
    let source = noise(64 * 1024 * 1024);
    let files = tree(&[("big.bin", &source)]);
    let share = sender
        .serve(vec![path_in(&files, "big.bin")])
        .await
        .unwrap();
    let ticket = share.ticket();

    let fetch = receiver.fetch(ticket.clone()).await.unwrap();
    loop {
        match fetch.next().await.unwrap() {
            Some(FetchEvent::Progress { bytes }) if bytes > 0 => break,
            Some(FetchEvent::Done { .. }) | None => panic!("finished before it could be cut off"),
            Some(_) => {}
        }
    }
    fetch.cancel();
    receiver.shutdown().await.unwrap();

    let receiver = BlobNode::open(store_dir, local()).await.unwrap();
    let events = drain(&receiver.fetch(ticket).await.unwrap()).await.unwrap();
    let FetchEvent::Started {
        total_size,
        already_local,
    } = events[0]
    else {
        panic!("first event was not Started")
    };
    assert!(already_local > 0 && already_local < total_size);
    let FetchEvent::Done { bytes_read } = *events.last().unwrap() else {
        panic!("last event was not Done")
    };
    assert!(bytes_read < total_size);

    let target = path_str(receiver_dir.path().join("out.bin"));
    receiver
        .export(share.listing().items[0].hash.clone(), target.clone())
        .await
        .unwrap();
    assert!(std::fs::read(target).unwrap() == source);
}

#[tokio::test]
async fn shutdown_stops_a_running_fetch_so_the_store_can_reopen() {
    let (sender, _sender_dir) = node().await;
    let receiver_dir = tempfile::tempdir().unwrap();
    let store_dir = path_str(receiver_dir.path().join("store"));
    let receiver = BlobNode::open(store_dir.clone(), local()).await.unwrap();
    let source = noise(64 * 1024 * 1024);
    let files = tree(&[("big.bin", &source)]);
    let share = sender
        .serve(vec![path_in(&files, "big.bin")])
        .await
        .unwrap();
    let ticket = share.ticket();

    let fetch = receiver.fetch(ticket.clone()).await.unwrap();
    loop {
        match fetch.next().await.unwrap() {
            Some(FetchEvent::Progress { bytes }) if bytes > 0 => break,
            Some(FetchEvent::Done { .. }) | None => panic!("finished before it could be cut off"),
            Some(_) => {}
        }
    }
    receiver.shutdown().await.unwrap();
    assert_eq!(receiver.fetches().tracked(), 0);

    let receiver = BlobNode::open(store_dir, local()).await.unwrap();
    let events = drain(&receiver.fetch(ticket).await.unwrap()).await.unwrap();
    assert!(matches!(events.last(), Some(FetchEvent::Done { .. })));
    let target = path_str(receiver_dir.path().join("out.bin"));
    receiver
        .export(share.listing().items[0].hash.clone(), target.clone())
        .await
        .unwrap();
    assert!(std::fs::read(target).unwrap() == source);
}

#[tokio::test]
async fn finished_and_dropped_fetches_are_not_tracked() {
    let (_sender, receiver, share, _keep) = pair().await;
    let fetch = receiver.fetch(share.ticket()).await.unwrap();
    drain(&fetch).await.unwrap();
    let dropped = receiver.fetch(share.ticket()).await.unwrap();
    drop(dropped);
    tokio::time::timeout(Duration::from_secs(5), async {
        while receiver.fetches().tracked() != 0 {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("fetch tasks leaked in the node's tracking");
}

#[tokio::test]
async fn fetch_of_a_complete_collection_does_not_dial() {
    let (sender, receiver, share, _keep) = pair().await;
    let ticket = share.ticket();
    drain(&receiver.fetch(ticket.clone()).await.unwrap())
        .await
        .unwrap();
    sender.shutdown().await.unwrap();

    let started = Instant::now();
    let events = drain(&receiver.fetch(ticket.clone()).await.unwrap())
        .await
        .unwrap();
    assert!(matches!(
        events[..],
        [
            FetchEvent::Started {
                already_local: _,
                total_size: _
            },
            FetchEvent::Done { bytes_read: 0 }
        ]
    ));
    let listing = receiver.list(ticket).await.unwrap();
    assert_eq!(names_and_sizes(&listing), names_and_sizes(&share.listing()));
    assert!(started.elapsed() < Duration::from_secs(10));
}

#[tokio::test]
async fn source_file_changed_while_served_fails_the_fetch() {
    let (sender, _sender_dir) = node().await;
    let (receiver, _receiver_dir) = node().await;
    let files = tree(&[("big.bin", &vec![1u8; 16 * 1024 * 1024])]);
    let share = sender
        .serve(vec![path_in(&files, "big.bin")])
        .await
        .unwrap();
    std::fs::write(files.path().join("big.bin"), vec![2u8; 16 * 1024 * 1024]).unwrap();
    let fetch = receiver.fetch(share.ticket()).await.unwrap();
    assert!(drain(&fetch).await.is_err());
}

#[tokio::test]
async fn sender_sees_the_transfer() {
    let (_sender, receiver, share, _keep) = pair().await;
    drain(&receiver.fetch(share.ticket()).await.unwrap())
        .await
        .unwrap();
    let events = read_until_completed(&share).await;
    let position = |f: fn(&ShareEvent) -> bool| events.iter().position(f).expect("event missing");
    let connected = position(|e| matches!(e, ShareEvent::ClientConnected { .. }));
    let started = position(|e| matches!(e, ShareEvent::TransferStarted { .. }));
    let completed = position(|e| matches!(e, ShareEvent::TransferCompleted { .. }));
    assert!(connected < started && started < completed);
}

async fn read_until_completed(share: &BlobShare) -> Vec<ShareEvent> {
    let mut events = Vec::new();
    tokio::time::timeout(Duration::from_secs(10), async {
        while let Some(event) = share.next().await.unwrap() {
            let done = matches!(event, ShareEvent::TransferCompleted { .. });
            events.push(event);
            if done {
                break;
            }
        }
    })
    .await
    .expect("no TransferCompleted within 10s");
    events
}

#[tokio::test]
async fn transfer_completes_when_nobody_reads_share_events() {
    let (sender, sender_dir) = node().await;
    let (receiver, _receiver_dir) = node().await;
    let _keep = sender_dir;
    let owned: Vec<(String, Vec<u8>)> = (0..100)
        .map(|i| {
            (
                format!("many/f{i:03}.txt"),
                format!("file {i}").into_bytes(),
            )
        })
        .collect();
    let files: Vec<(&str, &[u8])> = owned
        .iter()
        .map(|(n, b)| (n.as_str(), b.as_slice()))
        .collect();
    let files = tree(&files);
    let share = sender.serve(vec![path_in(&files, "many")]).await.unwrap();

    let fetch = receiver.fetch(share.ticket()).await.unwrap();
    let events = tokio::time::timeout(Duration::from_secs(60), drain(&fetch))
        .await
        .expect("fetch stalled while share events were unread")
        .unwrap();
    assert!(matches!(events.last(), Some(FetchEvent::Done { .. })));

    let seen = read_until_completed(&share).await;
    assert!(seen
        .iter()
        .any(|e| matches!(e, ShareEvent::TransferStarted { .. })));
    assert!(seen
        .iter()
        .any(|e| matches!(e, ShareEvent::TransferCompleted { .. })));
}

#[tokio::test]
async fn a_stopped_share_is_no_longer_served() {
    let (_sender, receiver, share, _keep) = pair().await;
    let ticket = share.ticket();
    share.stop().await.unwrap();
    let fetch = receiver.fetch(ticket.clone()).await.unwrap();
    let fetched = tokio::time::timeout(HANG, drain(&fetch))
        .await
        .expect("fetch hung");
    let error = fetched.expect_err("a stopped share was still served");
    assert!(error.to_string().contains("not sharing"), "{error}");
    let listed = tokio::time::timeout(HANG, receiver.list(ticket))
        .await
        .expect("list hung");
    assert!(listed.is_err());
}

#[tokio::test]
async fn a_node_does_not_serve_what_it_fetched() {
    let (_sender, receiver, share, _keep) = pair().await;
    drain(&receiver.fetch(share.ticket()).await.unwrap())
        .await
        .unwrap();
    let (third, _third_dir) = node().await;
    let root = parse_hash(&parse_blob_ticket(share.ticket()).unwrap().hash).unwrap();
    let ticket = BlobTicket::new(receiver.endpoint().addr(), root, BlobFormat::HashSeq);
    let fetch = third.fetch(ticket.to_string()).await.unwrap();
    let fetched = tokio::time::timeout(HANG, drain(&fetch))
        .await
        .expect("fetch hung");
    assert!(
        fetched.is_err(),
        "a receive-only node served what it fetched"
    );

    // Nor any single file of it, asked for by its own hash.
    let file = parse_hash(&share.listing().items[0].hash).unwrap();
    let connection = dial(third.endpoint(), receiver.endpoint().addr())
        .await
        .unwrap();
    let got = tokio::time::timeout(
        HANG,
        third
            .store()
            .remote()
            .execute_get(connection, GetRequest::blob(file)),
    )
    .await
    .expect("get hung");
    assert!(got.is_err(), "a receive-only node served a file by hash");
}

#[tokio::test]
async fn a_stopped_shares_ticket_fails_while_a_newer_share_is_live() {
    let (sender, _sender_dir) = node().await;
    let (receiver, _receiver_dir) = node().await;
    let files = tree(&[("old.bin", &[1u8; 5000]), ("new.bin", &[2u8; 5000])]);
    let old = sender
        .serve(vec![path_in(&files, "old.bin")])
        .await
        .unwrap();
    let old_ticket = old.ticket();
    old.stop().await.unwrap();
    let new = sender
        .serve(vec![path_in(&files, "new.bin")])
        .await
        .unwrap();

    let fetch = receiver.fetch(old_ticket).await.unwrap();
    let fetched = tokio::time::timeout(HANG, drain(&fetch))
        .await
        .expect("fetch hung");
    assert!(fetched.is_err(), "a stopped share was served");
    let fetch = receiver.fetch(new.ticket()).await.unwrap();
    let fetched = tokio::time::timeout(HANG, drain(&fetch))
        .await
        .expect("fetch hung");
    assert!(matches!(
        fetched.unwrap().last(),
        Some(FetchEvent::Done { .. })
    ));
}

#[tokio::test]
async fn a_share_keeps_serving_after_its_node_handle_is_dropped() {
    let sender_dir = tempfile::tempdir().unwrap();
    let store_dir = path_str(sender_dir.path().join("store"));
    let sender = BlobNode::open(store_dir.clone(), local()).await.unwrap();
    let (receiver, _receiver_dir) = node().await;
    let files = tree(&[("f.bin", &[5u8; 200_000])]);
    let share = sender.serve(vec![path_in(&files, "f.bin")]).await.unwrap();
    drop(sender);

    let fetch = receiver.fetch(share.ticket()).await.unwrap();
    let events = tokio::time::timeout(HANG, drain(&fetch))
        .await
        .expect("fetch hung")
        .unwrap();
    assert!(matches!(events.last(), Some(FetchEvent::Done { .. })));
    let event = tokio::time::timeout(HANG, share.next())
        .await
        .expect("share events stopped once the node handle was dropped")
        .unwrap();
    assert!(event.is_some());

    // Stopping the last share of a dropped node closes the node, so its store can reopen.
    share.stop().await.unwrap();
    drop(share);
    let reopened =
        tokio::time::timeout(node::STORE_OPEN_TIMEOUT, BlobNode::open(store_dir, local()))
            .await
            .expect("reopening the store hung");
    reopened.unwrap().shutdown().await.unwrap();
}

#[tokio::test]
async fn transfer_started_names_the_listing_item() {
    let (sender, _sender_dir) = node().await;
    let (receiver, _receiver_dir) = node().await;
    let files = tree(&[("note.bin", &[1u8; 10_000])]);
    let share = sender
        .serve(vec![path_in(&files, "note.bin")])
        .await
        .unwrap();
    drain(&receiver.fetch(share.ticket()).await.unwrap())
        .await
        .unwrap();

    // Two requests: the receiver's query for the sizes, then the download.
    let mut started = Vec::new();
    let mut completed = 0;
    tokio::time::timeout(HANG, async {
        while completed < 2 {
            match share.next().await.unwrap().expect("events ended") {
                ShareEvent::TransferStarted { item, size, .. } => started.push((item, size)),
                ShareEvent::TransferCompleted { .. } => completed += 1,
                _ => {}
            }
        }
    })
    .await
    .expect("the transfers did not complete");
    let files: Vec<_> = started.iter().filter(|(item, _)| item.is_some()).collect();
    assert!(!files.is_empty(), "{started:?}");
    assert!(
        files
            .iter()
            .all(|&&(item, size)| item == Some(0) && size == 10_000),
        "{started:?}"
    );
}

/// Reads share events until `count` requests have completed, and returns each one's
/// `(bytes_sent, is_download)`.
pub(super) async fn completions(share: &BlobShare, count: usize) -> Vec<(u64, bool)> {
    let mut done = Vec::new();
    tokio::time::timeout(HANG, async {
        while done.len() < count {
            if let ShareEvent::TransferCompleted {
                bytes_sent,
                is_download,
                ..
            } = share.next().await.unwrap().expect("events ended")
            {
                done.push((bytes_sent, is_download));
            }
        }
    })
    .await
    .expect("the requests did not complete");
    done
}

/// Serves `files`, then has one receiver list it and another fetch it, and returns the
/// completions each of them caused.
async fn list_then_fetch_completions(
    files: &[(&str, &[u8])],
) -> (Vec<(u64, bool)>, Vec<(u64, bool)>) {
    let (sender, _sender_dir) = node().await;
    let files = tree(files);
    let share = sender.serve(vec![path_in(&files, "share")]).await.unwrap();

    // Listing asks for the sizes and then the names.
    let (lister, _lister_dir) = node().await;
    lister.list(share.ticket()).await.unwrap();
    let listed = completions(&share, 2).await;

    // Fetching asks for the sizes and then everything missing.
    let (fetcher, _fetcher_dir) = node().await;
    let events = drain(&fetcher.fetch(share.ticket()).await.unwrap())
        .await
        .unwrap();
    assert!(matches!(events.last(), Some(FetchEvent::Done { .. })));
    let fetched = completions(&share, 2).await;
    (listed, fetched)
}

fn downloads(completions: &[(u64, bool)]) -> usize {
    completions.iter().filter(|(_, download)| *download).count()
}

#[tokio::test]
async fn transfer_completed_reports_the_bytes_sent() {
    let (listed, fetched) =
        list_then_fetch_completions(&[("share/note.bin", &noise(10_000))]).await;
    assert!(
        listed.iter().all(|&(sent, _)| sent > 0 && sent < 10_000),
        "{listed:?}"
    );
    assert_eq!(downloads(&listed), 0, "{listed:?}");
    assert!(
        fetched
            .iter()
            .any(|&(sent, download)| download && sent >= 10_000),
        "{fetched:?}"
    );
    assert_eq!(downloads(&fetched), 1, "{fetched:?}");
}

#[tokio::test]
async fn a_listing_of_small_files_is_not_a_download() {
    // A size probe asks for each file's last 1 KiB chunk, which is the whole of these files.
    let (listed, fetched) =
        list_then_fetch_completions(&[("share/small.bin", &noise(500)), ("share/empty.bin", &[])])
            .await;
    assert_eq!(downloads(&listed), 0, "{listed:?}");
    assert_eq!(downloads(&fetched), 1, "{fetched:?}");
}

#[tokio::test]
async fn an_unread_fetch_never_holds_up_the_download() {
    let (sender, _sender_dir) = node().await;
    let (receiver, _receiver_dir) = node().await;
    let files = tree(&[("big.bin", &noise(16 * 1024 * 1024))]);
    let share = sender
        .serve(vec![path_in(&files, "big.bin")])
        .await
        .unwrap();
    let fetch = receiver.fetch(share.ticket()).await.unwrap();
    tokio::time::timeout(Duration::from_secs(30), async {
        while receiver.fetches().tracked() != 0 {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("the download waited for its reader");
    let events = drain(&fetch).await.unwrap();
    assert!(matches!(
        events[..],
        [FetchEvent::Started { .. }, .., FetchEvent::Done { .. }]
    ));
    let progress = events
        .iter()
        .filter(|e| matches!(e, FetchEvent::Progress { .. }))
        .count();
    assert!(progress <= 1, "{progress} progress events were kept");
}

#[tokio::test]
async fn calls_after_shutdown_say_the_node_is_shut_down() {
    let (_sender, receiver, share, keep) = pair().await;
    drain(&receiver.fetch(share.ticket()).await.unwrap())
        .await
        .unwrap();
    receiver.shutdown().await.unwrap();
    let says_shut_down = |result: Result<(), IrohError>| {
        let msg = result.err().map(|e| e.to_string()).unwrap_or_default();
        assert!(msg.contains("shut down"), "got {msg:?}");
    };
    says_shut_down(receiver.list(share.ticket()).await.map(drop));
    says_shut_down(receiver.fetch(share.ticket()).await.map(drop));
    let target = path_str(keep[1].path().join("out.bin"));
    says_shut_down(
        receiver
            .export(share.listing().items[0].hash.clone(), target)
            .await,
    );
}

#[tokio::test]
async fn export_refuses_a_relative_target_before_touching_the_disk() {
    let (_sender, receiver, share, _keep) = pair().await;
    drain(&receiver.fetch(share.ticket()).await.unwrap())
        .await
        .unwrap();
    let top = format!("relative-export-{}", std::process::id());
    let exported = receiver
        .export(
            share.listing().items[0].hash.clone(),
            format!("{top}/x/out.bin"),
        )
        .await;
    let created = std::path::Path::new(&top).exists();
    let _ = std::fs::remove_dir_all(&top);
    assert!(exported.is_err());
    assert!(!created, "a folder was created for a refused export");
}

#[test]
fn a_fetch_started_as_the_runtime_shuts_down_returns() {
    let runtime = tokio::runtime::Runtime::new().unwrap();
    let (receiver, _dir) = runtime.block_on(node());
    let ticket = BlobTicket::new(
        receiver.endpoint().addr(),
        Hash::new(b"x"),
        BlobFormat::HashSeq,
    )
    .to_string();
    let handle = runtime.handle().clone();
    // A runtime that is shutting down drops a newly spawned task in place, inside the spawn.
    runtime.shutdown_background();

    let (done_tx, done_rx) = tokio::sync::oneshot::channel();
    std::thread::spawn(move || {
        let _entered = handle.enter();
        let mut fetch = std::pin::pin!(receiver.fetch(ticket));
        let polled = std::future::Future::poll(
            fetch.as_mut(),
            &mut std::task::Context::from_waker(std::task::Waker::noop()),
        );
        done_tx.send(polled.is_ready()).ok();
    });
    let waiter = tokio::runtime::Builder::new_current_thread()
        .enable_time()
        .build()
        .unwrap();
    let ready = waiter
        .block_on(async { tokio::time::timeout(Duration::from_secs(5), done_rx).await })
        .expect("starting a fetch on a runtime that is shutting down hung")
        .unwrap();
    assert!(ready, "the fetch did not return in one poll");
}
