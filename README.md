# koris-client

Rust request/reply SDK for Koris over msgtrans. The Koris package also exposes this crate as `koris::client`. No server, Raft, protobuf or storage dependencies.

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

Reuse the connection for multiple calls. Remote addresses require a base64 SHA-256 SPKI pin and optionally a TLS server name. Supply an existing credential with `with_token`. Keep tokens out of logs. Use `call` for JSON operations or `request` for a typed protocol reply. A missing key returns None, an empty value returns Some(empty). Watch consumption and automatic lease recovery are outside this request/reply API.
