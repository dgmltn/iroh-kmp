//! Interop with the stock `sendme` binary over the real network. Skipped when it is not on PATH.

use std::{
    path::{Path, PathBuf},
    process::Stdio,
    sync::Arc,
    time::{Duration, Instant},
};

use tokio::{
    io::{AsyncBufReadExt, BufReader},
    process::{Child, Command},
};

use super::{
    fetch_tests::{completions, drain},
    *,
};
use crate::blobs::tests::{path_in, tree};

const SENDME_STARTUP: Duration = Duration::from_secs(60);
const SENDME_RECEIVE: Duration = Duration::from_secs(120);

fn sendme_on_path() -> Option<PathBuf> {
    let path = std::env::var_os("PATH")?;
    let found = std::env::split_paths(&path)
        .map(|dir| dir.join("sendme"))
        .find(|candidate| candidate.is_file())?;
    let version = std::process::Command::new(&found)
        .arg("--version")
        .output()
        .ok()?;
    println!("{}", String::from_utf8_lossy(&version.stdout).trim());
    Some(found)
}

/// Kills the child on drop so a failing test never leaves `sendme` running.
struct Sendme(Child);

impl Drop for Sendme {
    fn drop(&mut self) {
        let _ = self.0.start_kill();
    }
}

/// Starts `sendme send` on `path` and returns it with the ticket it printed.
async fn send(sendme: &Path, cwd: &Path, path: &Path) -> (Sendme, String) {
    let mut child = Command::new(sendme)
        .args(["send", "--no-progress"])
        .arg(path)
        .current_dir(cwd)
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::null())
        .kill_on_drop(true)
        .spawn()
        .unwrap();
    let stdout = child.stdout.take().unwrap();
    let guard = Sendme(child);
    let mut lines = BufReader::new(stdout).lines();
    let ticket = tokio::time::timeout(SENDME_STARTUP, async {
        while let Some(line) = lines.next_line().await.unwrap() {
            if let Some(ticket) = line.trim().strip_prefix("sendme receive ") {
                return ticket.trim().to_string();
            }
        }
        panic!("sendme send exited without printing a ticket");
    })
    .await
    .expect("sendme send printed no ticket in time");
    // Keep draining so the child never blocks on a full pipe.
    tokio::spawn(async move { while let Ok(Some(_)) = lines.next_line().await {} });
    (guard, ticket)
}

/// Runs `sendme receive` in `cwd` and asserts that it succeeds.
async fn receive(sendme: &Path, cwd: &Path, ticket: &str) {
    let child = Command::new(sendme)
        .args(["receive", ticket])
        .current_dir(cwd)
        .stdin(Stdio::null())
        .stdout(Stdio::null())
        .stderr(Stdio::piped())
        .kill_on_drop(true)
        .spawn()
        .unwrap();
    let output = tokio::time::timeout(SENDME_RECEIVE, child.wait_with_output())
        .await
        .expect("sendme receive timed out")
        .unwrap();
    assert!(
        output.status.success(),
        "sendme receive failed: {}",
        String::from_utf8_lossy(&output.stderr)
    );
}

fn pseudo_random(len: usize) -> Vec<u8> {
    let mut state = 0x2545_F491_4F6C_DD1Du64;
    (0..len)
        .map(|_| {
            state ^= state << 13;
            state ^= state >> 7;
            state ^= state << 17;
            (state >> 24) as u8
        })
        .collect()
}

fn album() -> tempfile::TempDir {
    tree(&[
        ("album/a.txt", b"first track"),
        ("album/empty.txt", b""),
        ("album/inner/b.txt", b"nested track"),
    ])
}

const ALBUM_FILES: [&str; 3] = ["album/a.txt", "album/empty.txt", "album/inner/b.txt"];

async fn open_default(dir: &tempfile::TempDir) -> Arc<BlobNode> {
    BlobNode::open(path_in_dir(dir, "store"), None)
        .await
        .unwrap()
}

fn path_in_dir(dir: &tempfile::TempDir, rel: &str) -> String {
    dir.path().join(rel).to_str().unwrap().to_string()
}

#[tokio::test]
async fn receives_a_file_from_sendme_send() {
    let Some(sendme) = sendme_on_path() else {
        eprintln!("SKIPPED: `sendme` is not on PATH (cargo install sendme@0.37.1)");
        return;
    };
    let source = pseudo_random(1024 * 1024);
    let files = tree(&[("hello.bin", &source)]);
    let sender_cwd = tempfile::tempdir().unwrap();
    let (_sender, ticket) = send(&sendme, sender_cwd.path(), &files.path().join("hello.bin")).await;

    let dir = tempfile::tempdir().unwrap();
    let node = open_default(&dir).await;
    let listing = node.list(ticket.clone()).await.unwrap();
    let listed: Vec<_> = listing
        .items
        .iter()
        .map(|i| (i.name.as_str(), i.size))
        .collect();
    assert_eq!(listed, [("hello.bin", 1048576)]);

    drain(&node.fetch(ticket).await.unwrap()).await.unwrap();
    let target = path_in_dir(&dir, "out/hello.bin");
    node.export(listing.items[0].hash.clone(), target.clone())
        .await
        .unwrap();
    assert!(std::fs::read(target).unwrap() == source);
    node.shutdown().await.unwrap();
}

#[tokio::test]
async fn receives_a_folder_from_sendme_send() {
    let Some(sendme) = sendme_on_path() else {
        eprintln!("SKIPPED: `sendme` is not on PATH (cargo install sendme@0.37.1)");
        return;
    };
    let files = album();
    let sender_cwd = tempfile::tempdir().unwrap();
    let (_sender, ticket) = send(&sendme, sender_cwd.path(), &files.path().join("album")).await;

    let dir = tempfile::tempdir().unwrap();
    let node = open_default(&dir).await;
    let listing = node.list(ticket.clone()).await.unwrap();
    let names: Vec<_> = listing.items.iter().map(|i| i.name.as_str()).collect();
    assert_eq!(names, ALBUM_FILES);

    drain(&node.fetch(ticket).await.unwrap()).await.unwrap();
    for item in &listing.items {
        let target = path_in_dir(&dir, &format!("out/{}", item.name));
        node.export(item.hash.clone(), target.clone())
            .await
            .unwrap();
        let expected = std::fs::read(files.path().join(&item.name)).unwrap();
        assert!(std::fs::read(target).unwrap() == expected, "{}", item.name);
        assert_eq!(item.size, expected.len() as u64);
    }
    node.shutdown().await.unwrap();
}

#[tokio::test]
async fn sendme_receive_gets_a_served_file() {
    let Some(sendme) = sendme_on_path() else {
        eprintln!("SKIPPED: `sendme` is not on PATH (cargo install sendme@0.37.1)");
        return;
    };
    let source = pseudo_random(1024 * 1024);
    let files = tree(&[("hello.bin", &source)]);
    let dir = tempfile::tempdir().unwrap();
    let node = open_default(&dir).await;
    let share = node
        .serve(vec![path_in(&files, "hello.bin")])
        .await
        .unwrap();

    let cwd = tempfile::tempdir().unwrap();
    receive(&sendme, cwd.path(), &share.ticket()).await;
    assert!(std::fs::read(cwd.path().join("hello.bin")).unwrap() == source);
    // sendme asks for the sizes, then for everything.
    let completed = completions(&share, 2).await;
    assert_eq!(
        completed.iter().filter(|(_, download)| *download).count(),
        1,
        "{completed:?}"
    );
    node.shutdown().await.unwrap();
}

#[tokio::test]
async fn sendme_receive_gets_a_served_folder() {
    let Some(sendme) = sendme_on_path() else {
        eprintln!("SKIPPED: `sendme` is not on PATH (cargo install sendme@0.37.1)");
        return;
    };
    let files = album();
    let dir = tempfile::tempdir().unwrap();
    let node = open_default(&dir).await;
    let share = node.serve(vec![path_in(&files, "album")]).await.unwrap();

    let cwd = tempfile::tempdir().unwrap();
    receive(&sendme, cwd.path(), &share.ticket()).await;
    for name in ALBUM_FILES {
        let got = std::fs::read(cwd.path().join(name)).unwrap();
        assert!(
            got == std::fs::read(files.path().join(name)).unwrap(),
            "{name}"
        );
    }
    node.shutdown().await.unwrap();
}

#[tokio::test]
async fn list_fails_after_sendme_send_exits() {
    let Some(sendme) = sendme_on_path() else {
        eprintln!("SKIPPED: `sendme` is not on PATH (cargo install sendme@0.37.1)");
        return;
    };
    let files = tree(&[("hello.bin", b"short lived")]);
    let sender_cwd = tempfile::tempdir().unwrap();
    let (mut sender, ticket) =
        send(&sendme, sender_cwd.path(), &files.path().join("hello.bin")).await;
    sender.0.kill().await.unwrap();

    let dir = tempfile::tempdir().unwrap();
    let node = open_default(&dir).await;
    let started = Instant::now();
    assert!(node.list(ticket).await.is_err());
    assert!(started.elapsed() < Duration::from_secs(70));
    node.shutdown().await.unwrap();
}
