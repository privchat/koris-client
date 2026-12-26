//! Disposable test server only. Exercise a typed Rust namespace from Kotlin.
use koris_client::{Client, ConnectOptions, TlsPolicy};
use std::{env, time::Duration};

async fn tls(port: u16) -> anyhow::Result<()> {
    let host = env::var("KORIS_HOST")?;
    let addr = (host.parse::<std::net::IpAddr>()?, port).into();
    let options = |pem, server_name| ConnectOptions {
        addr,
        tls: TlsPolicy::CaBundle { pem, server_name },
        timeout: Duration::from_secs(4),
    };
    let ca = env::var("KORIS_CA")?;
    for rejected in [
        options(env::var("KORIS_WRONG_CA")?, host.clone()),
        options(ca.clone(), "wrong.invalid".into()),
    ] {
        anyhow::ensure!(
            Client::connect_with(rejected).await.is_err(),
            "unexpected TLS identity"
        );
    }
    let c = Client::connect_with(options(ca, host)).await?;
    let auth = c
        .call(
            "auth.authenticate",
            serde_json::json!({"name":"root","password":env::var("KORIS_TEST_PASSWORD")?}),
        )
        .await?;
    let c = c.with_token(
        auth["token"]
            .as_str()
            .ok_or_else(|| anyhow::anyhow!("missing credential"))?
            .to_owned(),
    );
    anyhow::ensure!(
        c.get(b"/koris/v1/data/test/config/orders/current")
            .await?
            .as_deref()
            == Some(b"v4"),
        "release mismatch"
    );
    c.disconnect().await?;
    println!("KORIS_RUST_TLS_OK");
    Ok(())
}

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    let port: u16 = std::env::var("KORIS_PORT")?.parse()?;
    if env::args().nth(1).as_deref() == Some("tls") {
        return tls(port).await;
    }
    let client = Client::connect(([127, 0, 0, 1], port).into(), None, None).await?;
    let kv = client.namespace("test")?;
    match std::env::args().nth(1).as_deref() {
        Some("seed") => kv.put("from-rust", "Rust → Kotlin".as_bytes()).await?,
        Some("verify") => {
            anyhow::ensure!(
                kv.get("from-kotlin").await?.as_deref() == Some("Kotlin → Rust".as_bytes()),
                "interop mismatch"
            );
            anyhow::ensure!(
                kv.get("empty").await? == Some(vec![]),
                "missing empty value"
            );
            anyhow::ensure!(kv.get("missing").await?.is_none(), "unexpected value");
        }
        _ => anyhow::bail!("expected seed or verify"),
    }
    client.disconnect().await
}
