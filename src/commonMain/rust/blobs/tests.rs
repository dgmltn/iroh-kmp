use std::{sync::Arc, time::Duration};

use iroh::SecretKey;
use iroh_blobs::{ticket::BlobTicket, BlobFormat, Hash};

use super::*;
use crate::{EndpointOptions, RelayModeOption};

fn sample_ticket() -> (iroh::PublicKey, BlobTicket) {
    let public_key = SecretKey::from_bytes(&[7u8; 32]).public();
    let ticket = BlobTicket::new(
        iroh::EndpointAddr::new(public_key),
        Hash::new(b"x"),
        BlobFormat::HashSeq,
    );
    (public_key, ticket)
}

#[test]
fn parse_rejects_non_tickets() {
    for bad in ["", "   ", "hello", "blobxyz", "endpoint_not_a_blob_ticket"] {
        assert!(parse_blob_ticket(bad.to_string()).is_err(), "{bad:?}");
    }
    let endpoint_ticket = iroh_tickets::endpoint::EndpointTicket::new(iroh::EndpointAddr::new(
        SecretKey::from_bytes(&[7u8; 32]).public(),
    ))
    .to_string();
    assert!(parse_blob_ticket(endpoint_ticket).is_err());
    assert!(parse_blob_ticket("blobé日本語🙂".to_string()).is_err());
    assert!(parse_blob_ticket("a".repeat(100_000)).is_err());
}

#[test]
fn parse_reads_a_real_ticket() {
    let (public_key, ticket) = sample_ticket();
    let info = parse_blob_ticket(ticket.to_string()).unwrap();
    assert_eq!(info.endpoint_id, public_key.to_string());
    assert_eq!(info.addr.id, public_key.to_string());
    assert_eq!(info.hash, Hash::new(b"x").to_hex().to_string());
    assert!(info.is_collection);
}

#[test]
fn parse_trims_surrounding_whitespace() {
    let (_, ticket) = sample_ticket();
    assert!(parse_blob_ticket(format!("  {ticket}\n")).is_ok());
}

#[test]
fn parse_hash_roundtrips_and_rejects_garbage() {
    let hex = Hash::new(b"x").to_hex().to_string();
    assert_eq!(parse_hash(&hex).unwrap(), Hash::new(b"x"));
    assert!(parse_hash("nothex").is_err());
    assert!(parse_hash("").is_err());
}

#[tokio::test]
async fn hash_of_file_matches_iroh_blobs() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("f.txt");
    std::fs::write(&path, b"hello blobs").unwrap();
    let path = path.to_str().unwrap().to_string();
    assert_eq!(
        blob_hash_of_file(path).await.unwrap(),
        Hash::new(b"hello blobs").to_hex().to_string()
    );
    assert!(blob_hash_of_file("/no/such/file".into()).await.is_err());
}

#[tokio::test]
async fn hash_of_file_handles_multi_chunk_files() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("big.bin");
    let data: Vec<u8> = (0..300_000u32).map(|i| (i % 251) as u8).collect();
    std::fs::write(&path, &data).unwrap();
    assert_eq!(
        blob_hash_of_file(path.to_str().unwrap().to_string())
            .await
            .unwrap(),
        Hash::new(&data).to_hex().to_string()
    );
}

pub(super) fn local() -> Option<EndpointOptions> {
    Some(EndpointOptions {
        alpns: vec![],
        secret_key: None,
        relay_mode: Some(RelayModeOption::Disabled),
        address_lookup: false,
        bind_addr: Some("127.0.0.1:0".into()),
        external_addrs: None,
        warm_up_online: false,
    })
}

pub(super) async fn node() -> (Arc<BlobNode>, tempfile::TempDir) {
    let dir = tempfile::tempdir().unwrap();
    let store = dir.path().join("store").to_str().unwrap().to_string();
    (BlobNode::open(store, local()).await.unwrap(), dir)
}

/// Writes each `(relative path, bytes)` under a fresh root directory.
pub(super) fn tree(files: &[(&str, &[u8])]) -> tempfile::TempDir {
    let root = tempfile::tempdir().unwrap();
    for (rel, bytes) in files {
        let path = root.path().join(rel);
        std::fs::create_dir_all(path.parent().unwrap()).unwrap();
        std::fs::write(path, bytes).unwrap();
    }
    root
}

pub(super) fn path_in(root: &tempfile::TempDir, rel: &str) -> String {
    root.path().join(rel).to_str().unwrap().to_string()
}

/// Deterministic bytes that do not compress, so transfers take real time.
pub(super) fn noise(len: usize) -> Vec<u8> {
    let mut state = 0x9E37_79B9_7F4A_7C15u64;
    (0..len)
        .map(|_| {
            state ^= state << 13;
            state ^= state >> 7;
            state ^= state << 17;
            (state >> 24) as u8
        })
        .collect()
}

#[test]
fn errors_keep_their_causes() {
    #[derive(Debug)]
    struct Outer(std::io::Error);
    impl std::fmt::Display for Outer {
        fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
            f.write_str("Error::Io")
        }
    }
    impl std::error::Error for Outer {
        fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
            Some(&self.0)
        }
    }
    let inner = std::io::Error::new(std::io::ErrorKind::PermissionDenied, "disk says no");
    assert_eq!(
        with_cause(Outer(inner)).to_string(),
        "Error::Io: disk says no"
    );
}

#[test]
fn reported_sizes_that_overflow_are_an_error() {
    assert_eq!(sum_sizes([1, 2, 3]).unwrap(), 6);
    assert!(sum_sizes([u64::MAX, 1]).is_err());
}

#[tokio::test]
async fn a_store_open_in_another_node_is_refused_until_that_node_shuts_down() {
    let dir = tempfile::tempdir().unwrap();
    let store = dir.path().join("store").to_str().unwrap().to_string();
    let first = BlobNode::open(store.clone(), local()).await.unwrap();
    let second = tokio::time::timeout(
        Duration::from_secs(2),
        BlobNode::open(store.clone(), local()),
    )
    .await
    .expect("a second open of the same store hung");
    assert!(second.is_err());
    first.shutdown().await.unwrap();
    let third = tokio::time::timeout(Duration::from_secs(10), BlobNode::open(store, local()))
        .await
        .expect("reopening after shutdown hung");
    third.unwrap().shutdown().await.unwrap();
}

#[tokio::test]
async fn a_cancelled_shutdown_still_closes_the_store_before_freeing_it() {
    let dir = tempfile::tempdir().unwrap();
    let store = dir.path().join("store").to_str().unwrap().to_string();
    let node = BlobNode::open(store.clone(), local()).await.unwrap();
    let mut shutdown = Box::pin(node.shutdown());
    let first_poll = std::future::poll_fn(|cx| {
        std::task::Poll::Ready(std::future::Future::poll(shutdown.as_mut(), cx))
    });
    assert!(
        first_poll.await.is_pending(),
        "shutdown finished in one poll, so it could not be cancelled"
    );
    drop(shutdown);
    let reopened = tokio::time::timeout(Duration::from_secs(2), BlobNode::open(store, local()))
        .await
        .expect("reopening after a cancelled shutdown hung");
    reopened.unwrap().shutdown().await.unwrap();
}

#[tokio::test]
async fn a_failed_open_closes_the_store_before_freeing_it() {
    let dir = tempfile::tempdir().unwrap();
    let store = dir.path().join("store").to_str().unwrap().to_string();
    let mut bad = local().unwrap();
    bad.bind_addr = Some("not an address".into());
    assert!(BlobNode::open(store.clone(), Some(bad)).await.is_err());
    let reopened = tokio::time::timeout(Duration::from_secs(2), BlobNode::open(store, local()))
        .await
        .expect("reopening after a failed open hung");
    reopened.unwrap().shutdown().await.unwrap();
}

#[cfg(unix)]
#[tokio::test]
async fn a_store_that_cannot_be_opened_fails_instead_of_hanging() {
    use std::os::unix::fs::{MetadataExt, PermissionsExt};
    let dir = tempfile::tempdir().unwrap();
    // Root writes through any permission, so the folder would not be read-only for it. A new
    // file is owned by the effective uid, which says whose permissions apply.
    let probe = dir.path().join("probe");
    std::fs::write(&probe, b"").unwrap();
    if std::fs::metadata(&probe).unwrap().uid() == 0 {
        eprintln!("SKIPPED: running as root, which can write to a read-only folder");
        return;
    }
    let read_only = dir.path().join("read-only");
    std::fs::create_dir(&read_only).unwrap();
    std::fs::set_permissions(&read_only, std::fs::Permissions::from_mode(0o555)).unwrap();
    let opened = tokio::time::timeout(
        node::STORE_OPEN_TIMEOUT + Duration::from_secs(5),
        BlobNode::open(read_only.to_str().unwrap().to_string(), local()),
    )
    .await;
    std::fs::set_permissions(&read_only, std::fs::Permissions::from_mode(0o755)).unwrap();
    assert!(opened.expect("opening a read-only store hung").is_err());
}

#[tokio::test]
async fn serve_one_file_is_a_one_item_collection() {
    let (node, _store) = node().await;
    let files = tree(&[("note.txt", b"hi")]);
    let share = node.serve(vec![path_in(&files, "note.txt")]).await.unwrap();
    let l = share.listing();
    assert_eq!(l.items.len(), 1);
    assert_eq!((l.items[0].name.as_str(), l.items[0].size), ("note.txt", 2));
    assert_eq!(l.items[0].hash, Hash::new(b"hi").to_hex().to_string());
    assert_eq!(l.total_size, 2);
    let info = parse_blob_ticket(share.ticket()).unwrap();
    assert!(info.is_collection);
    assert_eq!(info.endpoint_id, node.id());
    node.shutdown().await.unwrap();
}

#[tokio::test]
async fn import_progress_ends_at_the_total_of_what_was_served() {
    let (node, _store) = node().await;
    let before = node.import_progress();
    assert_eq!((before.bytes, before.total), (0, 0));
    let big: Vec<u8> = (0..300_000u32).map(|i| (i % 251) as u8).collect();
    let files = tree(&[("pics/a.bin", &big), ("pics/b.bin", &[1, 2, 3])]);
    let share = node.serve(vec![path_in(&files, "pics")]).await.unwrap();
    let after = node.import_progress();
    assert_eq!(after.total, share.listing().total_size);
    assert_eq!(after.bytes, after.total);
    node.shutdown().await.unwrap();
}

#[tokio::test]
async fn serve_folder_names_are_relative_and_sorted() {
    let (node, _store) = node().await;
    let files = tree(&[
        ("pics/b.bin", &[1, 2, 3]),
        ("pics/sub/a.bin", &[]),
        ("pics/sub/deep/c.bin", &[9]),
    ]);
    let share = node.serve(vec![path_in(&files, "pics")]).await.unwrap();
    let names: Vec<_> = share
        .listing()
        .items
        .iter()
        .map(|i| (i.name.clone(), i.size))
        .collect();
    assert_eq!(
        names,
        [
            ("pics/b.bin".into(), 3),
            ("pics/sub/a.bin".into(), 0),
            ("pics/sub/deep/c.bin".into(), 1)
        ]
    );
    node.shutdown().await.unwrap();
}

#[tokio::test]
async fn serve_rejects_bad_input() {
    let (node, _store) = node().await;
    assert!(node.serve(vec![]).await.is_err());
    assert!(node.serve(vec!["/no/such/path".into()]).await.is_err());
    let empty = tempfile::tempdir().unwrap();
    assert!(node
        .serve(vec![empty.path().to_str().unwrap().into()])
        .await
        .is_err());
    let a = tree(&[("same.txt", b"a")]);
    let b = tree(&[("same.txt", b"b")]);
    assert!(node
        .serve(vec![path_in(&a, "same.txt"), path_in(&b, "same.txt")])
        .await
        .is_err());
    // Failed attempts must not leave the node thinking a share is live.
    assert!(node.serve(vec![path_in(&a, "same.txt")]).await.is_ok());
    node.shutdown().await.unwrap();
}

#[cfg(unix)]
#[tokio::test]
async fn symlinks_inside_a_served_folder_are_skipped() {
    let (node, _store) = node().await;
    let files = tree(&[
        ("dir/real.txt", b"real"),
        ("outside.txt", b"outside"),
        ("elsewhere/inner.txt", b"inner"),
    ]);
    let dir = files.path().join("dir");
    std::os::unix::fs::symlink(files.path().join("outside.txt"), dir.join("file-link")).unwrap();
    std::os::unix::fs::symlink(files.path().join("elsewhere"), dir.join("dir-link")).unwrap();
    let share = node.serve(vec![path_in(&files, "dir")]).await.unwrap();
    let names: Vec<_> = share.listing().items.into_iter().map(|i| i.name).collect();
    assert_eq!(names, ["dir/real.txt"]);
    node.shutdown().await.unwrap();
}

#[cfg(unix)]
#[tokio::test]
async fn an_unsupported_name_is_reported_with_its_full_path() {
    let (node, _store) = node().await;
    let files = tree(&[("dir/back\\slash.txt", b"x")]);
    let error = node
        .serve(vec![path_in(&files, "dir")])
        .await
        .err()
        .expect("a name with a backslash was accepted")
        .to_string();
    let full = files
        .path()
        .canonicalize()
        .unwrap()
        .join("dir/back\\slash.txt");
    assert!(error.contains(full.to_str().unwrap()), "{error}");
    node.shutdown().await.unwrap();
}

#[tokio::test]
async fn a_cancelled_serve_does_not_wedge_the_node() {
    let (node, _store) = node().await;
    let files = tree(&[("big.bin", &noise(64 * 1024 * 1024)), ("small.txt", b"x")]);
    let cancelled = tokio::time::timeout(
        Duration::from_millis(5),
        node.serve(vec![path_in(&files, "big.bin")]),
    )
    .await;
    assert!(
        cancelled.is_err(),
        "the import finished before it could be cancelled"
    );
    let share = tokio::time::timeout(
        Duration::from_secs(30),
        node.serve(vec![path_in(&files, "small.txt")]),
    )
    .await
    .expect("serve after a cancelled serve hung");
    assert!(share.is_ok(), "{:?}", share.err());
    node.shutdown().await.unwrap();
}

#[tokio::test]
async fn second_share_while_one_is_live_is_refused_then_allowed_after_stop() {
    let (node, _store) = node().await;
    let files = tree(&[("f.txt", b"x")]);
    let p = path_in(&files, "f.txt");
    let first = node.serve(vec![p.clone()]).await.unwrap();
    assert!(node.serve(vec![p.clone()]).await.is_err());
    first.stop().await.unwrap();
    first.stop().await.unwrap();
    assert!(first.next().await.unwrap().is_none());
    assert!(node.serve(vec![p]).await.is_ok());
    node.shutdown().await.unwrap();
}

#[tokio::test]
async fn shutdown_ends_the_event_stream() {
    let (node, _store) = node().await;
    let files = tree(&[("f.txt", b"x")]);
    let share = node.serve(vec![path_in(&files, "f.txt")]).await.unwrap();
    node.shutdown().await.unwrap();
    assert!(share.next().await.unwrap().is_none());
    assert!(node.serve(vec![path_in(&files, "f.txt")]).await.is_err());
    node.shutdown().await.unwrap();
}

#[tokio::test]
async fn dropping_a_share_without_stop_frees_the_node() {
    let (node, _store) = node().await;
    let files = tree(&[("f.txt", b"x")]);
    let p = path_in(&files, "f.txt");
    let first = node.serve(vec![p.clone()]).await.unwrap();
    drop(first);
    assert!(node.serve(vec![p]).await.is_ok());
    node.shutdown().await.unwrap();
}

#[tokio::test]
async fn stale_share_handles_do_not_release_a_newer_share() {
    let (node, _store) = node().await;
    let files = tree(&[("f.txt", b"x")]);
    let p = path_in(&files, "f.txt");

    let a = node.serve(vec![p.clone()]).await.unwrap();
    a.stop().await.unwrap();
    let b = node.serve(vec![p.clone()]).await.unwrap();
    a.stop().await.unwrap();
    assert!(node.serve(vec![p.clone()]).await.is_err());
    drop(a);
    assert!(node.serve(vec![p.clone()]).await.is_err());
    b.stop().await.unwrap();
    assert!(node.serve(vec![p]).await.is_ok());
    node.shutdown().await.unwrap();
}

#[test]
fn dropping_nodes_and_shares_off_the_runtime_never_panics_and_closes_the_store() {
    let runtime = tokio::runtime::Runtime::new().unwrap();
    let dir = tempfile::tempdir().unwrap();
    let store = dir.path().join("store").to_str().unwrap().to_string();
    let files = tree(&[("f.txt", b"x")]);
    let (node, share) = runtime.block_on(async {
        let node = BlobNode::open(store.clone(), local()).await.unwrap();
        let share = node.serve(vec![path_in(&files, "f.txt")]).await.unwrap();
        (node, share)
    });
    std::thread::spawn(move || {
        drop(node);
        drop(share);
    })
    .join()
    .expect("dropping on a thread without a runtime panicked");
    // The teardown handed to the runtime frees the store for the next node.
    runtime.block_on(async {
        let reopened = tokio::time::timeout(
            node::STORE_OPEN_TIMEOUT,
            BlobNode::open(store.clone(), local()),
        )
        .await
        .expect("reopening the store hung");
        reopened.unwrap().shutdown().await.unwrap();
    });

    // Once the runtime itself is gone, the teardown cannot run; dropping must still be safe.
    let orphan = runtime.block_on(BlobNode::open(store, local())).unwrap();
    drop(runtime);
    std::thread::spawn(move || drop(orphan))
        .join()
        .expect("dropping a node whose runtime is gone panicked");
}
