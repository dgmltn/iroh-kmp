# iroh-kmp

A full-featured [iroh](https://iroh.computer) SDK for **Kotlin Multiplatform**,
packaged as `app.azula.iroh`. It wraps the `iroh` 1.4 Rust crate in a small +
[UniFFI](https://mozilla.github.io/uniffi-rs/) crate and generates JNI-backed KMP
bindings with [Gobley](https://gobley.dev). Targets: `jvm`, `android`, and Apple
(`iosArm64`, `iosSimulatorArm64`, `iosX64`, `macosArm64`). The `jvm` jar carries
native libraries for macOS arm64, Linux x64/arm64 (glibc 2.34+) and Windows x64,
so JVM desktop apps on each load it with no extra setup.

## Why this exists

The published `computer.iroh:iroh` Maven artifact is UniFFI-**over-JNA**, and its
async calls never complete on Android (`Endpoint.bind` hangs, `id` stays null).
Gobley generates **JNI**-backed bindings, whose async (tokio) calls do complete on
Android. iroh-kmp started as a minimal transport for the azula app and now exposes
the core iroh API so it's usable as a standalone SDK.

## Install (Maven Central)

```kotlin
// build.gradle.kts / KMP dependencies
implementation("app.azula.iroh:iroh-kmp:0.1.0")
```

The bindings are generated at build time into the `app.azula.iroh` package. On
**Android**, call `IrohAndroid.installAndroidContext(applicationContext)` once at
startup **before** binding any endpoint (iroh's DNS resolver needs the JavaVM +
app context). The AAR bundles the per-ABI native libs, so no manual `jniLibs` are
needed.

## API

Everything is generated into `app.azula.iroh`. The pre-1.0 transport surface
(`connect`/`accept_next`/`IrohStream`/tickets) is unchanged and kept as a
convenience layer over the richer `IrohConnection` API.

### Endpoint — bind & identity
- `IrohEndpoint.bind(alpns, secretKey?)` — the common case: n0 production relays +
  discovery, reusing `secretKey` (32 bytes) for a stable node id.
- `IrohEndpoint.bind_with(EndpointOptions)` — full control: `relayMode`
  (`Default` / `Disabled` / `Custom(urls)`), `addressLookup` on/off, `bindAddr`,
  `externalAddrs`, `warmUpOnline`.
- `id()`, `secretKeyBytes()`, `sign(data)`, `isClosed()`, `shutdown()`
- `setAlpns(alpns)`, `networkChange()`

### Endpoint — dial
- `connect(ticket, alpn)` → `IrohStream` (ticket + one bi-stream; the app's path)
- `connectConn(ticket, alpn)` → `IrohConnection`
- `connectAddr(EndpointAddr, alpn)` → `IrohConnection`
- `connectById(endpointIdHex, alpn)` → `IrohConnection` (resolves via address lookup)

### Endpoint — accept
- `acceptNext()` → `IncomingConn?` (ticket-era convenience: connection + accepted bi-stream)
- `acceptConn()` → `IrohConnection?`
- `acceptNext` and `acceptConn` share one single-consumer accept queue — pick one loop.

### Connection (`IrohConnection`)
- streams: `openBi()`/`acceptBi()` → `IrohStream`; `openUni()` → `IrohSendStream`;
  `acceptUni()` → `IrohRecvStream`
- datagrams: `sendDatagram(data)` (waits for buffer space), `trySendDatagram(data)`
  (fails fast), `readDatagram()`, `maxDatagramSize()`
- lifecycle: `shutdown(errorCode, reason)` (named `shutdown`, not `close`),
  `closed()`, `closeReason()`
- info: `remoteNodeId()`, `alpn()`, `stableId()`, `rttMs()`, `paths()` (`ConnPath`
  list), `connType()` (`"direct"`/`"relay"`/`"mixed"`/`"none"`)

### Streams
- `IrohStream` (bidirectional): `sendBytes(...)`, `recv(max)`, `readExact(n)`,
  `readToEnd(max)`, `finish()`, `rttMs()`, `setPriority`/`priority`, `reset(code)`,
  `stop(code)`, `sendId()`/`recvId()`
- `IrohSendStream` (uni): `sendBytes`, `finish`, `reset`, `setPriority`/`priority`,
  `stopped()`, `id()`
- `IrohRecvStream` (uni): `recv(max)`, `readExact(n)`, `readToEnd(max)`, `stop`, `id()`

`finish` is named to avoid colliding with UniFFI's generated `AutoCloseable.close()`.

### Addresses, status & remote info
- `myTicket()` — online + a shareable `EndpointTicket` string ("code")
- `addr()` / `addrUpdated()` — current addressing snapshot / await next change
- `directAddresses()`, `homeRelay()`, `boundSockets()`, `waitOnline()`
- `remoteInfo(endpointIdHex)` → `RemoteInfo?` (per-address `RemoteAddrInfo`)
- free fns: `endpointIdFromTicket`, `verifySignature`, `ticketBytes`, `ticketFromBytes`,
  `endpointAddrFromTicket`, `ticketFromEndpointAddr`

Watchers are surfaced as snapshot + `…Updated()` accessors (UniFFI can't ship a
`Watcher`/stream across the FFI); loop `addrUpdated()` into a Kotlin `Flow` the
same way you loop `acceptNext()`.

> Metrics are not yet exposed (see the `// TODO` in `endpoint.rs`).

## Blobs (optional)

`iroh-kmp-blobs` is the same library built with the Rust cargo feature `blobs`. It adds
[iroh-blobs](https://github.com/n0-computer/iroh-blobs) 0.103.1, so an app can send and receive
files and folders with the stock `sendme` tool. The `iroh-kmp` artifact is built without the
feature and does not change.

```kotlin
implementation("app.azula.iroh:iroh-kmp-blobs:0.2.4")   // instead of iroh-kmp, never both
```

An app can hold only one native library, so use one artifact or the other. `iroh-kmp-blobs`
contains everything `iroh-kmp` does. It is larger: about 3.8 MB on macOS arm64 and 4.3 MB on
Android arm64-v8a, uncompressed. It is not yet published to Maven Central. See
[Build & publish locally](#build--publish-locally) to install it from Maven Local.

The node, share and fetch methods are suspend functions: call them from a coroutine.

Receive by ticket:

```kotlin
val node = BlobNode.open(storeDir, null)          // null: n0 defaults, fresh key
println("from ${parseBlobTicket(ticket).endpointId}")  // local, no network
val listing = node.list(ticket)                   // names and sizes, no file data
val fetch = node.fetch(ticket)                    // returns at once
while (true) {
    when (val e = fetch.next() ?: break) {        // failures are thrown from here
        is FetchEvent.Started -> println("total ${e.totalSize}, local ${e.alreadyLocal}")
        is FetchEvent.Progress -> println("${e.bytes} bytes")
        is FetchEvent.Done -> println("downloaded ${e.bytesRead}")
    }
}
for (item in listing.items) node.export(item.hash, pickPath(destDir, item.name))
```

`pickPath` is yours. Serve files and folders:

```kotlin
val node = BlobNode.open(storeDir, null)
val share = node.serve(listOf("/path/to/file.zip", "/path/to/folder"))
println(share.ticket())                           // give this to the receiver
while (true) {
    when (val e = share.next() ?: break) {        // null once stopped or shut down
        is ShareEvent.TransferStarted -> println("sending item ${e.item}, ${e.size} bytes")
        is ShareEvent.TransferCompleted -> if (e.isDownload) println("delivered")
        else -> {}
    }
}
share.stop()
node.shutdown()
```

Things to know:

- **Import progress.** `serve` reads every file to hash it before it returns, which takes a
  while for large files. `node.importProgress()` gives `bytes` hashed of `total` so far; call it
  from another coroutine while `serve` runs. The store reports when it chooses, so `bytes` can
  move in large steps.
- **You own the destination paths.** `list` returns names exactly as the sender wrote them. A
  name can contain `/` and can be hostile, such as `../x` or an absolute path. Validate every
  name and choose every export path yourself. `export` takes an absolute path and never
  overwrites an existing file.
- `fetch` returns a handle at once. Every failure, including a bad network or a missing peer,
  arrives from `next()`. `next()` returns `null` when the fetch is over; only `Done` means the
  collection is complete. Unread `Progress` values are merged, so a slow reader never slows the
  download.
- Time limits: 30 s to reach the sender, 30 s more for it to describe the collection, and a
  fetch fails once the sender sends nothing for 60 s. A collection whose file names take more
  than 16 MiB is refused.
- `Started.alreadyLocal` can be above 0 right after a `list`, because listing stores the
  collection's small metadata.
- A node serves only its live share, one at a time, and never what it fetched. After
  `share.stop()` the ticket no longer works; transfers already under way finish. Keep
  references to the node and the share while serving: dropping the share stops it. A share
  keeps its node running, but call `node.shutdown()` when you are done with the node.
- Share events: `TransferStarted.item` is the file's index in `share.listing().items`, or
  `null` for the collection's own bookkeeping blobs. A receiver makes several requests per
  transfer. `TransferCompleted.isDownload` is true for the request that asks for file data;
  use it, not `bytesSent`, to recognise a delivery. A listing asks for the last 1 KiB of each
  file to learn its size, which for small files is the whole file. A resumed download that
  needs only the last 1 KiB of each file reports `false`. `bytesSent` is the blob data sent
  for that request, without the verification hashes. Lifecycle events (connected, started,
  completed, aborted, closed) are always delivered; `TransferProgress` events may be dropped
  when you read slowly. `ConnectionClosed` can arrive before that connection's last
  `TransferCompleted` or `TransferAborted`.
- A store folder can be open in one node at a time.
- Files are referenced in place where the store allows it, not copied.
- Tested against `sendme` 0.37.1, in both directions.

## Build & publish locally

Requires the Android NDK (r28+), Rust with the Android/iOS/macOS targets, and JDK 17
(AGP 8.7.x).

```bash
export JAVA_HOME=/Library/Java/JavaVirtualMachines/zulu-17.54.21/Contents/Home
./gradlew publishToMavenLocal    # → ~/.m2/repository/app/azula/iroh/iroh-kmp/<version>/
```

To build the blobs variant instead, run `./gradlew publishToMavenLocal -Pblobs=true`. It publishes
under `~/.m2/repository/app/azula/iroh/iroh-kmp-blobs/<version>/`. The Rust toolchain must match
`mise.toml`. Without `-Pblobs=true` the build is the normal one.

`publishToMavenLocal` works without GPG (signing is applied only when a signing key
is present). Fast Rust feedback loop: `cargo build` / `cargo test` / `cargo clippy`.
Generate API docs with `./gradlew dokkaGenerate` (HTML in `build/dokka/html`).

## Releasing to Maven Central

Publishing is automated via the
[vanniktech maven-publish](https://vanniktech.github.io/gradle-maven-publish-plugin/)
plugin → the Central Portal, driven by `.github/workflows/publish.yml` on a `v*`
tag. To cut a release:

1. Bump `VERSION_NAME` in `gradle.properties` **and** `version` in `Cargo.toml`.
2. Commit, then push a matching tag: `git tag v0.1.0 && git push origin v0.1.0`.
3. The workflow (on `macos-latest`, so it can build every KMP target in one
   publication set) signs and uploads all artifacts.

**Prerequisites** (one-time, out of band — the workflow is inert until these exist):
verify the `app.azula` namespace on the Central Portal, and add repo secrets
`MAVEN_CENTRAL_USERNAME`, `MAVEN_CENTRAL_PASSWORD`, `SIGNING_IN_MEMORY_KEY`,
`SIGNING_IN_MEMORY_KEY_PASSWORD` (mapped in CI to the `ORG_GRADLE_PROJECT_*`
properties vanniktech reads). See `azula-docs/openspec/specs/iroh-kmp/design.md` for the full
runbook. For the very first release, swap `publishAndReleaseToMavenCentral` for
`publishToMavenCentral` to review the staged deployment in the Portal before
releasing.

## Docs site

`.github/workflows/docs.yml` builds the Dokka HTML on push to `main` and uploads it
as the `dokka-html` artifact. The GitHub Pages deploy job is wired but gated behind
`repository.private` (Pages on a private repo needs Enterprise); it activates
automatically once the repo is public and Pages is enabled (Source: GitHub Actions).

## Toolchain versions

Kotlin 2.1.10 · AGP 8.7.3 · Gobley 0.3.7 · UniFFI 0.29 · Gradle 8.13 · iroh 1.4 ·
Dokka 2.2.0 · vanniktech maven-publish 0.35.0.

## License

Dual-licensed under either of [Apache License 2.0](LICENSE-APACHE) or
[MIT license](LICENSE-MIT) at your option.
