//! Disposable test server only. Exercise a typed Rust namespace from Kotlin.
use base64::{engine::general_purpose::STANDARD, Engine};
use koris_client::{
    protocol, Client, ConnectOptions, RemoteError, SessionMode, TlsPolicy, WriteFailure,
};
use serde_json::json;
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
    check_release(Client::connect_with(options(ca, host.clone())).await?, "ca").await?;
    if let Ok(pins) = env::var("KORIS_PINS") {
        anyhow::ensure!(
            Client::connect_with(ConnectOptions {
                addr,
                tls: TlsPolicy::LoopbackPlain,
                timeout: Duration::from_secs(4)
            })
            .await
            .is_err(),
            "plaintext accepted"
        );
        let pinned = |list: String| ConnectOptions {
            addr,
            tls: TlsPolicy::SpkiPin {
                pins: list.split(',').map(str::to_owned).collect(),
                server_name: host.clone(),
            },
            timeout: Duration::from_secs(4),
        };
        anyhow::ensure!(Client::connect_with(pinned(env::var("KORIS_REJECT_PIN")?))
            .await
            .is_err());
        check_release(Client::connect_with(pinned(pins)).await?, "pin").await?;
        println!("KORIS_PIN_OK");
    }
    println!("KORIS_RUST_TLS_OK");
    Ok(())
}

async fn check_release(c: Client, policy: &str) -> anyhow::Result<()> {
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
    if env::var("KORIS_ROTATION").as_deref() == Ok("1") {
        let stage = env::var("KORIS_STAGE")?;
        let key = format!("/koris/v1/data/test/kv/rotation-{policy}-{stage}");
        let scope = koris_client::Scope {
            cluster_id: c.cluster_id,
            history_id: "origin".into(),
            namespace: "test".into(),
            scope: "rotation".into(),
        };
        let snapshot = c.read_snapshot(&scope, key.as_bytes(), 2).await?;
        let mut feed = c
            .subscribe(key.as_bytes(), snapshot.revision + 1, 0)
            .await?;
        c.put(key.as_bytes(), stage.as_bytes()).await?;
        let event = tokio::time::timeout(Duration::from_secs(4), feed.next()).await??;
        anyhow::ensure!(event["events"]
            .as_array()
            .is_some_and(|events| events.len() == 1));
        feed.cancel().await?;
        anyhow::ensure!(c.get(key.as_bytes()).await?.as_deref() == Some(stage.as_bytes()));
        let ns = c.namespace("test")?;
        let lease = ns
            .register_ttl("rotation-rs", policy, "127.0.0.1".parse()?, 15)
            .await?;
        anyhow::ensure!(lease.renew().await? > 0 && ns.addresses("rotation-rs").await?.len() == 1);
        lease.revoke().await?;
        anyhow::ensure!(ns.addresses("rotation-rs").await?.is_empty());
    }
    c.disconnect().await?;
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
        Some("paths") => {
            let paths = client.namespace("paths")?;
            for key in env::var("VALID_KEYS")?.split('|') {
                paths.put(key, b"rust").await?;
                anyhow::ensure!(
                    client
                        .get(format!("/koris/v1/data/paths/kv/{key}").as_bytes())
                        .await?
                        .as_deref()
                        == Some(&b"rust"[..])
                );
                anyhow::ensure!(kv.get(key).await?.is_none());
            }
            for key in env::var("INVALID_KEYS")?.split('|') {
                anyhow::ensure!(client.namespace(key).is_err());
                anyhow::ensure!(protocol::kv_key("paths", key).is_err());
                anyhow::ensure!(paths.put(key, b"invalid").await.is_err());
            }
            paths.put("blank", b"").await?;
            client.put(b"raw/\xff", b"\0").await?;
            anyhow::ensure!(client.get(b"raw/\xff").await? == Some(vec![0]));
        }
        Some("check-paths") => {
            let paths = client.namespace("paths")?;
            for key in env::var("VALID_KEYS")?.split('|') {
                anyhow::ensure!(paths.get(key).await?.as_deref() == Some(&b"kotlin"[..]));
            }
            anyhow::ensure!(paths.get("empty").await? == Some(vec![]));
            anyhow::ensure!(paths.get("absent").await?.is_none());
        }
        Some("lost") => {
            let e = client
                .namespace("fault")?
                .put("rust", b"once")
                .await
                .unwrap_err();
            anyhow::ensure!(e.downcast_ref::<RemoteError>().is_none());
            anyhow::ensure!(WriteFailure::classify(&e) == WriteFailure::OutcomeUnknown);
            return Ok(());
        }
        Some("check-lost") => {
            for key in ["rust", "kotlin"] {
                let path = protocol::kv_key("fault", key)?;
                let row = client
                    .call("kv.range", json!({"key":STANDARD.encode(path)}))
                    .await?;
                let version = &row["kvs"][0]["version"];
                anyhow::ensure!(
                    version == 1 || version == "1",
                    "expected one committed version for {key}"
                );
                anyhow::ensure!(
                    client.namespace("fault")?.get(key).await?.as_deref() == Some(&b"once"[..])
                );
            }
        }
        Some("budget") => {
            let other = Client::connect(([127, 0, 0, 1], port).into(), None, None).await?;
            let owner = client.subscribe(b"budget", 1, 0).await?;
            let ns = other.namespace("continuity")?;
            let lease = ns
                .register("rust", "a", "127.0.0.1".parse()?, 3, SessionMode::Portable)
                .await?;
            let err = other
                .subscribe(b"budget", 1, 10)
                .await
                .err()
                .ok_or_else(|| anyhow::anyhow!("watch budget not enforced"))?;
            anyhow::ensure!(WriteFailure::classify(&err) == WriteFailure::Capacity);
            tokio::time::sleep(Duration::from_secs(4)).await;
            anyhow::ensure!(ns.addresses("rust").await?.len() == 1);
            owner.cancel().await?;
            let mut restored = tokio::time::timeout(Duration::from_secs(3), async {
                loop {
                    match other.subscribe(b"budget", 1, 10).await {
                        Ok(sub) => return Ok::<_, anyhow::Error>(sub),
                        Err(e) if WriteFailure::classify(&e) == WriteFailure::Capacity => {
                            tokio::time::sleep(Duration::from_millis(10)).await
                        }
                        Err(e) => return Err(e),
                    }
                }
            })
            .await??;
            client.put(b"budget", b"live").await?;
            let hint = tokio::time::timeout(Duration::from_secs(3), restored.next()).await??;
            anyhow::ensure!(hint["refresh"] == true);
            restored.cancel().await?;
            other
                .call("lease.revoke", json!({"ID":lease.id.to_string()}))
                .await?;
            anyhow::ensure!(ns.addresses("rust").await?.is_empty());
            other.disconnect().await?;
        }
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
        _ => anyhow::bail!("unknown interop mode"),
    }
    client.disconnect().await
}
