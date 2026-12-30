# koris-client

Rust SDK for Koris over msgtrans. The Koris package also exposes this crate as `koris::client`. No server, Raft, protobuf or storage dependencies.

Install [koris-client 0.1.0](https://crates.io/crates/koris-client/0.1.0) with `cargo add koris-client@=0.1.0`. The SDK resolves `koris-protocol 0.1.0` and `msgtrans 2.1.0` from crates.io. For live tests, install `cargo install --locked --version 0.1.0 koris` and run `KORIS_BIN="$(command -v koris)" cargo test --locked --test live -- --include-ignored`.

```rust
use koris_client::Client;

async fn example() -> anyhow::Result<()> {
    let client = Client::connect("127.0.0.1:2379".parse()?, None, None).await?;
    client.put(b"demo/key", b"value").await?;
    assert_eq!(client.get(b"demo/key").await?, Some(b"value".to_vec()));
    client.delete(b"demo/key").await?;
    client.disconnect().await
}
```

Koris Binary 1 uses msgtrans framing, request timeouts and server pushes. Select `TlsPolicy::SpkiPin` or `TlsPolicy::CaBundle` with peer verification for remote connections. `LoopbackPlain` is restricted to loopback. The original connect method delegates to the same policies. Reuse a connection, bind one credential using `with_token`, and call `disconnect` when finished. A write timeout leaves its outcome unknown.

Use `namespace("staging")` for the Kotlin key layout, or pass bytes directly to the low-level KV API. A missing key returns None and an empty value returns Some(empty). `subscribe` reserves a bounded queue before sending the request. Stop it with `cancel`. Read a complete snapshot again after a gap, overflow or disconnection. Use `register` and `resume` on the namespace for local or portable sessions.

`ConfigWatcher::start` validates the cache before returning a cold view. Set the scope to the service name, use an operator-assigned history ID and a private cache path. A cached view grants no authority. The watcher reads the pointer and release at one revision, validates, stores atomically and then publishes. Permission loss clears the view. Start a fresh watcher with a valid credential after denial. Call `shutdown` to join the background task.

Run `KORIS_BIN=/absolute/path/to/koris cargo test --locked -- --include-ignored` for isolated live tests. The SDK never starts a server in production.

## Ownership and recovery

- Use `compare_and_set(key, None, value)` to create a missing key. Pass
  `Some(b"")` to require an existing empty value.
- Use `register_ttl` for an explicitly managed registration. Call `renew`
  before expiry and consume the handle with `revoke`. Replacing a registration
  creates a new lease. Revoking the old lease leaves its replacement intact.
- Use `SessionMode::Local` or `SessionMode::Portable` for connection-bound
  registrations. Move the handle into `resume` and retain the replacement.
  Reconcile uncertain outcomes against the live directory.
- Use `publish` for a small immutable release and its active pointer. A false
  result indicates a comparison conflict. Read the pointer after a write timeout.
- `SnapshotCache::reset_history` requires a new history ID and an authorization
  callback that verifies the replacement against independent watermarks and
  records the decision. Return an error to leave the old baseline in place.

### Cross-SDK acceptance

Build the `interop` example and run `tools/sdk-contract.py` from the matching koris-kotlin source against a disposable Koris binary. The fixture checks namespace isolation, raw binary keys, empty versus absent values, subscription admission and a lost Put reply. A transport error after sending a write leaves the outcome unknown. Reconnect and check the committed version before deciding whether to retry.

For CA rotation, test old roots, overlapping roots and new roots on fresh connections. Check hostname rejection and denied access with retired roots. For SPKI, verify overlap only where a pin set is supported. Never fall back to plaintext or silently switch trust policies. See Koris SPEC P0-2 for the acceptance sequence.

## Planned maintenance

Enable `--handoff-on-term` on every member. Connect one authenticated client per
member using the same identity and scope. Enroll each connection once.

Install [koris-client 0.1.0](https://crates.io/crates/koris-client/0.1.0) with `cargo add koris-client@=0.1.0`. The SDK resolves `koris-protocol 0.1.0` and `msgtrans 2.1.0` from crates.io. For live tests, install `cargo install --locked --version 0.1.0 koris` and run `KORIS_BIN="$(command -v koris)" cargo test --locked --test live -- --include-ignored`.

```rust
use koris_client::{Client, Routes};
use std::time::Duration;

async fn write(nodes: &[Client]) -> anyhow::Result<()> {
    let mut members = Vec::new();
    for node in nodes {
        members.push(node.monitor_maintenance().await?);
    }
    let routes = Routes::new(members)?;
    let leader = routes.await_leader(Duration::from_secs(4)).await?;
    leader.put(b"demo/key", b"value").await
}
```

Keep the routes for subsequent operations. Select again before each new write.
A returned client is a point-in-time choice, never a quorum guarantee.
Direct client calls bypass selection. `Member::subscribe()` returns a Tokio
watch receiver. Inspect its current value before waiting for changes.
A draining connection stays withdrawn even if it subsequently disconnects.
Replace it with a newly enrolled connection after restart. Discovery never
replays writes, resumes leases or transfers Watch subscriptions.

Calls through a retained client after withdrawal fail locally with code 14.
A canceled status query may still produce a late response in the msgtrans
event stream. Only the exact maintenance notice changes a healthy connection
to Draining. If the notice is lost, connection closure withdraws the member.

### Write outcomes and continuity

For a failed single write use `WriteFailure::classify(&error)` on the returned anyhow error. Only `RejectedBeforeRaft` confirms refusal before Raft. A caller may back off within its deadline. `Capacity` includes response overflow. `OutcomeUnknown` includes deadline, unavailable and lost responses. Reconcile against authoritative state before considering a retry. `Other` carries no retry guarantee. No automatic write replay. Keep cancellation separate.

A refused Watch does not transfer its session. After capacity returns, subscribe again with a fresh ID and a safe cursor, or reload a snapshot on compaction. The live budget fixture keeps a portable lease active while another connection holds the only Watch slot, then verifies an actual refresh on the original connection.
