//! KORIS_BIN must point at a locally built server. No shared data or external endpoints.
use koris_client::*;
use std::{
    net::TcpListener,
    process::{Child, Command, Stdio},
    time::Duration,
};
struct Node(Child);
impl Drop for Node {
    fn drop(&mut self) {
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
}
#[tokio::test]
#[ignore = "requires KORIS_BIN"]
async fn real_server() -> anyhow::Result<()> {
    let dir = tempfile::tempdir()?;
    let a = TcpListener::bind("127.0.0.1:0")?;
    let p = TcpListener::bind("127.0.0.1:0")?;
    let addr = a.local_addr()?;
    let peer = format!("http://{}", p.local_addr()?);
    drop((a, p));
    let opts = ConnectOptions {
        addr,
        tls: TlsPolicy::LoopbackPlain,
        timeout: Duration::from_secs(5),
    };
    let start = || -> anyhow::Result<Node> {
        Ok(Node(
            Command::new(std::env::var("KORIS_BIN")?)
                .current_dir(dir.path())
                .args([
                    "--client-addr",
                    &addr.to_string(),
                    "--listen-peer-urls",
                    &peer,
                    "--initial-advertise-peer-urls",
                    &peer,
                    "--initial-cluster",
                    &format!("default={peer}"),
                ])
                .stdout(Stdio::null())
                .spawn()?,
        ))
    };
    let node = start()?;
    let c = tokio::time::timeout(Duration::from_secs(20), async {
        loop {
            if let Ok(c) = Client::connect_with(opts.clone()).await {
                if c.status().await.is_ok() {
                    break c;
                }
            }
            tokio::time::sleep(Duration::from_millis(150)).await
        }
    })
    .await?;
    // Exercise the real transport without the SDK's automatic negotiation.
    use msgtrans::{RequestOptions, TcpClientConfig, TransportClientBuilder};
    use protocol::{BizType, Reply};
    let mut raw = TransportClientBuilder::new()
        .protocol(TcpClientConfig::new(&addr.to_string())?)
        .build()
        .await?;
    raw.connect().await?;
    for (kind, bytes, expected) in [
        (BizType::Status, vec![7, 0, 0], 9),
        (
            BizType::Hello,
            br#"{"op":"maintenance.status","body":{}}"#.to_vec(),
            3,
        ),
        (BizType::Hello, protocol::HELLO.to_vec(), 0),
        (BizType::Hello, protocol::HELLO.to_vec(), 3),
        (BizType::KvPut, vec![128, 0, 1, 0, 0, 0, 0, 0], 3),
        (BizType::WatchPush, vec![], 3),
    ] {
        let response = raw
            .request_with_options(
                bytes.into(),
                RequestOptions::default()
                    .biz_type(kind as u8)
                    .timeout(Duration::from_secs(3)),
            )
            .await?;
        if expected == 0 {
            assert_eq!(protocol::welcome(&response)?, c.cluster_id)
        } else {
            let Reply::Error(e) = protocol::read_response(&response)? else {
                panic!("expected rejection")
            };
            assert_eq!(e.code, expected)
        }
    }
    raw.shutdown().await?;
    let oversized = c
        .put(b"x", &vec![0; protocol::LIMIT - 7])
        .await
        .unwrap_err();
    assert_eq!(oversized.downcast_ref::<RemoteError>().unwrap().0.code, 8);
    assert!(c.get(b"x").await?.is_none());
    let scope = Scope {
        cluster_id: c.cluster_id,
        history_id: "origin".into(),
        namespace: "test".into(),
        scope: "orders".into(),
    };
    for i in 0..5 {
        c.put(format!("demo/{i}").as_bytes(), &[0, i, 255]).await?
    }
    let s = c.read_snapshot(&scope, b"demo/", 2).await?;
    assert_eq!(s.entries.len(), 5);
    assert_eq!(s.get(b"demo/3")?, Some(vec![0, 3, 255]));
    // Replay can beat the subscribe acknowledgement.
    c.put(b"demo/1", b"replayed").await?;
    let mut sub = c.subscribe(b"demo/1", s.revision + 1, 0).await?;
    assert_eq!(
        tokio::time::timeout(Duration::from_secs(3), sub.next()).await??["events"]
            .as_array()
            .unwrap()
            .len(),
        1
    );
    c.put(b"demo/1", b"changed").await?;
    assert_eq!(
        tokio::time::timeout(Duration::from_secs(4), sub.next()).await??["events"]
            .as_array()
            .unwrap()
            .len(),
        1
    );
    sub.cancel().await?;
    // Stall a subscriber until its bounded route overflows. Other calls
    // continue and the client must request a new snapshot after the gap.
    let mut slow = c.subscribe(b"slow", 1, 0).await?;
    for i in 0..24u8 {
        c.put(b"slow", &[i]).await?;
    }
    assert_eq!(c.get(b"slow").await?, Some(vec![23]));
    tokio::time::timeout(Duration::from_secs(5), async {
        let mut delivered = 0;
        while slow.next().await.is_ok() {
            delivered += 1;
        }
        assert!((1..24).contains(&delivered));
    })
    .await?;
    drop(slow);
    let mut feeds = Vec::new();
    for i in 0..16 {
        feeds.push(c.subscribe(format!("slot/{i}").as_bytes(), 1, 0).await?);
    }
    assert!(c.subscribe(b"full", 1, 0).await.is_err());
    for feed in feeds {
        feed.cancel().await?;
    }
    c.subscribe(b"again", 1, 0).await?.cancel().await?;
    let ns = c.namespace("test")?;
    let lease = ns
        .register(
            "orders",
            "instance",
            "127.0.0.1".parse()?,
            3,
            SessionMode::Portable,
        )
        .await?;
    tokio::time::sleep(Duration::from_secs(4)).await;
    assert_eq!(ns.addresses("orders").await?.len(), 1);
    let other = Client::connect_with(opts.clone()).await?;
    let transferred = other.namespace("test")?.resume(lease).await?;
    assert!(transferred.id != 0);
    other.disconnect().await?;
    let c = Client::connect_with(opts.clone()).await?;
    let ns = c.namespace("test")?;
    assert!(ns.compare_and_set("flag", None, b"").await?);
    assert!(!ns.compare_and_set("flag", None, b"stale").await?);
    assert!(ns.compare_and_set("flag", Some(b""), b"on").await?);
    let first = ns
        .register_ttl("demo", "worker", "127.0.0.1".parse()?, 15)
        .await?;
    assert!(first.renew().await? > 0);
    let replacement = ns
        .register_ttl("demo", "worker", "127.0.0.2".parse()?, 15)
        .await?;
    first.revoke().await?;
    assert_eq!(
        ns.addresses("demo").await?,
        vec!["127.0.0.2".parse::<std::net::IpAddr>()?]
    );
    replacement.revoke().await?;
    assert!(ns.addresses("demo").await?.is_empty());
    let files = std::collections::BTreeMap::from([("v".into(), "1".into())]);
    assert!(ns.publish("payments", None, "v1", &files).await?);
    assert!(!ns.publish("payments", None, "v2", &files).await?);
    let (a, b) = tokio::join!(
        ns.publish("payments", Some("v1"), "v2", &files),
        ns.publish("payments", Some("v1"), "v3", &files)
    );
    assert_ne!(a?, b?);
    let root = "/koris/v1/data/test/config/orders";
    let cache = || SnapshotCache::new(dir.path().join("config"), scope.clone());
    for name in ["v1", "v2"] {
        c.put(
            format!("{root}/releases/{name}").as_bytes(),
            format!(r#"{{"version":"{name}"}}"#).as_bytes(),
        )
        .await?;
    }
    let key = format!("{root}/current");
    c.put(key.as_bytes(), b"v1").await?;
    let watcher = ConfigWatcher::start(opts.clone(), None, cache()?, |_| Ok(()))?;
    let mut rx = watcher.subscribe();
    for name in ["v1", "v2"] {
        if name == "v2" {
            c.put(key.as_bytes(), name.as_bytes()).await?
        }
        tokio::time::timeout(
            Duration::from_secs(10),
            rx.wait_for(|v| {
                v.as_ref()
                    .is_some_and(|v| v.release == name && v.state == SyncState::Live)
            }),
        )
        .await??;
    }
    watcher.shutdown().await?;
    c.disconnect().await?;
    drop(node);
    let watcher = ConfigWatcher::start(opts.clone(), None, cache()?, |_| Ok(()))?;
    let current = watcher.current().unwrap();
    assert_eq!(current.release, "v2");
    assert_eq!(current.state, SyncState::Cached);
    let mut restored = watcher.subscribe();
    let _restarted = start()?;
    tokio::time::timeout(
        Duration::from_secs(25),
        restored.wait_for(|v| {
            v.as_ref()
                .is_some_and(|v| v.state == SyncState::Live && v.release == "v2")
        }),
    )
    .await??;
    watcher.shutdown().await?;
    use serde_json::json;
    let admin = Client::connect_with(opts.clone()).await?;
    let credentials = |name: &str| json!({"name":name,"password":"temporary-loopback-test"});
    for name in ["root", "reader"] {
        admin.call("auth.role.add", json!({"name":name})).await?;
        admin.call("auth.user.add", credentials(name)).await?;
        admin
            .call("auth.user.grant", json!({"role":name,"user":name}))
            .await?;
    }
    admin
        .call(
            "auth.role.grant",
            json!({"name":"reader","perm":{"key":"aw==","permType":"READ"}}),
        )
        .await?;
    admin.call("auth.enable", json!({})).await?;
    let login = async |name: &str| -> anyhow::Result<Client> {
        let c = Client::connect_with(opts.clone()).await?;
        let token = c.call("auth.authenticate", credentials(name)).await?;
        Ok(c.with_token(token["token"].as_str().unwrap().to_owned()))
    };
    let root = login("root").await?;
    let reader = login("reader").await?;
    let mut feed = reader.subscribe(b"k", 1, 0).await?;
    root.put(b"k", b"visible").await?;
    tokio::time::timeout(Duration::from_secs(5), feed.next()).await??;
    root.call("auth.role.revoke", json!({"role":"reader","key":"aw=="}))
        .await?;
    root.put(b"k", b"private").await?;
    let denied = tokio::time::timeout(Duration::from_secs(5), feed.next())
        .await?
        .unwrap_err();
    assert_eq!(denied.downcast_ref::<RemoteError>().unwrap().0.code, 7);
    assert!(reader.get(b"k").await.is_err());
    drop(feed);
    reader.disconnect().await?;
    root.disconnect().await?;
    admin.disconnect().await?;
    Ok(())
}

#[cfg(unix)]
#[tokio::test]
#[ignore = "requires KORIS_BIN"]
async fn maintenance_routes() -> anyhow::Result<()> {
    use anyhow::Context;
    use tokio::time::timeout;
    let budget = Duration::from_secs(20);
    let dir = tempfile::tempdir()?;
    let sockets = (0..6)
        .map(|_| TcpListener::bind("127.0.0.1:0"))
        .collect::<Result<Vec<_>, _>>()?;
    let addresses = sockets
        .iter()
        .map(|s| s.local_addr().unwrap())
        .collect::<Vec<_>>();
    let peers = addresses[3..]
        .iter()
        .map(|a| format!("http://{a}"))
        .collect::<Vec<_>>();
    let group = peers
        .iter()
        .enumerate()
        .map(|(i, p)| format!("n{i}={p}"))
        .collect::<Vec<_>>()
        .join(",");
    drop(sockets);
    let mut nodes = vec![];
    for i in 0..3 {
        let name = format!("n{i}");
        nodes.push(Node(
            Command::new(std::env::var("KORIS_BIN")?)
                .current_dir(dir.path())
                .args([
                    "--name",
                    &name,
                    "--data-dir",
                    &name,
                    "--client-addr",
                    &addresses[i].to_string(),
                    "--listen-peer-urls",
                    &peers[i],
                    "--initial-advertise-peer-urls",
                    &peers[i],
                    "--initial-cluster",
                    &group,
                    "--handoff-on-term",
                    "--initial-cluster-token",
                    "maintenance-test",
                ])
                .stdout(Stdio::null())
                .spawn()?,
        ));
    }
    let mut clients = vec![];
    for &addr in &addresses[..3] {
        clients.push(
            timeout(budget, async {
                loop {
                    if let Ok(c) = Client::connect(addr, None, None).await {
                        if c.status().await.is_ok() {
                            break c;
                        }
                    }
                    tokio::time::sleep(Duration::from_millis(100)).await;
                }
            })
            .await?,
        );
    }
    let mut members = vec![];
    for c in &clients {
        members.push(
            c.monitor_maintenance()
                .await
                .context("subscribe to maintenance")?,
        );
    }
    assert!(Routes::new(vec![
        clients[0].monitor_maintenance().await?,
        clients[0].monitor_maintenance().await?
    ])
    .is_err());
    let mut states = members.iter().map(Member::subscribe).collect::<Vec<_>>();
    // This test starts three new voters together. A local leader observation
    // can precede the other voters finishing their initial elections. Require
    // the whole fixture to agree across a heartbeat before testing withdrawal.
    let mut previous = None;
    timeout(budget, async {
        loop {
            let mut observations = Vec::new();
            for client in &clients {
                let status = client.status().await.context("bootstrap status")?;
                observations.push(bootstrap_view(&status));
            }
            if let Some(view) = stable_view(&observations) {
                if previous == Some(view) && members.iter().any(|m| m.id() == view.0) {
                    return Ok::<_, anyhow::Error>(());
                }
                previous = Some(view);
            } else {
                previous = None;
            }
            tokio::time::sleep(Duration::from_millis(250)).await;
        }
    })
    .await
    .context("initial voters did not converge")??;
    let routes = Routes::new(members)?;
    let old = routes.await_leader(budget).await?;
    let index = |c: &Client| clients.iter().position(|n| std::ptr::eq(n, c)).unwrap();
    old.put(b"before", b"ok")
        .await
        .context("initial leader write")?;
    let lease = old
        .namespace("routes")?
        .register(
            "orders",
            "worker",
            "127.0.0.1".parse()?,
            15,
            SessionMode::Portable,
        )
        .await
        .context("register portable lease")?;
    let lease_id = lease.id;
    let mut original = old
        .subscribe(b"after", 1, 0)
        .await
        .context("initial watch")?;
    let i = index(old);
    // A second route has an independent downlink. After enrollment, hold
    // all server bytes (including the notice) until the leader closes it.
    use tokio::{
        io::{AsyncReadExt, AsyncWriteExt},
        net::{TcpListener as Listener, TcpStream},
    };
    let listener = Listener::bind("127.0.0.1:0").await?;
    let proxy = listener.local_addr()?;
    let upstream = addresses[i];
    let (pause, mut paused) = tokio::sync::oneshot::channel();
    let (late, mut delay) = tokio::sync::oneshot::channel();
    let (seen, received) = tokio::sync::oneshot::channel();
    let (release, resume) = tokio::sync::oneshot::channel();
    let relay = tokio::spawn(async move {
        let (mut downstream, _) = listener.accept().await?;
        let mut server = TcpStream::connect(upstream).await?;
        let (mut from_client, mut to_client) = downstream.split();
        let (mut from_server, mut to_server) = server.split();
        // Cancel a status request only after a real response reaches the relay.
        let mut upstream_copy = std::pin::pin!(tokio::io::copy(&mut from_client, &mut to_server));
        tokio::select! {
            biased;
            _=&mut delay=>{},
            result=&mut upstream_copy=>return result,
            result=tokio::io::copy(&mut from_server,&mut to_client)=>return result,
        }
        let mut buf = [0; 4096];
        let n = tokio::select! {
            result=&mut upstream_copy=>return result,
            chunk=from_server.read(&mut buf)=>chunk?,
        };
        assert!(n > 0);
        seen.send(()).unwrap();
        resume.await.unwrap();
        to_client.write_all(&buf[..n]).await?;
        tokio::select! {
            biased;
            _=&mut paused=>{},
            result=&mut upstream_copy=>return result,
            result=tokio::io::copy(&mut from_server,&mut to_client)=>return result,
        }
        // No unbounded buffering, no forwarding during the simulated stall.
        let mut buf = [0; 4096];
        let mut held = 0;
        loop {
            let n = from_server.read(&mut buf).await?;
            if n == 0 {
                break;
            }
            held += n as u64;
        }
        to_client.shutdown().await?;
        Ok::<_, std::io::Error>(held)
    });
    let delayed = Client::connect(proxy, None, None).await?;
    let mut missed = delayed.monitor_maintenance().await?.subscribe();
    late.send(()).unwrap();
    timeout(budget, async {
        tokio::select! {
            _=received=>{},
            _=delayed.status()=>panic!("expected a held response"),
        }
    })
    .await?;
    release.send(()).unwrap();
    delayed.status().await.context("relay status")?;
    assert_eq!(*missed.borrow(), MemberState::Ready);
    pause.send(()).unwrap();
    assert!(Command::new("kill")
        .args(["-TERM", &nodes[i].0.id().to_string()])
        .status()?
        .success());
    timeout(budget, states[i].wait_for(|s| *s == MemberState::Draining)).await??;
    let denied = old.put(b"after", b"must-not-send").await.unwrap_err();
    assert_eq!(denied.downcast_ref::<RemoteError>().unwrap().0.code, 14);
    let new = routes.await_leader(budget).await?;
    assert_ne!(index(new), i);
    assert_eq!(
        new.get(b"before").await.context("read after handoff")?,
        Some(b"ok".to_vec())
    );
    let ns = new.namespace("routes")?;
    assert_eq!(
        ns.resume(lease).await.context("resume portable lease")?.id,
        lease_id
    );
    assert_eq!(
        ns.addresses("orders")
            .await
            .context("lookup resumed lease")?
            .len(),
        1
    );
    new.put(b"after", b"ok")
        .await
        .context("write after handoff")?;
    // Recovery is explicit. A new subscription replays the gap independently.
    let mut replacement = new
        .subscribe(b"after", 1, 0)
        .await
        .context("restore watch")?;
    assert_eq!(
        timeout(budget, replacement.next()).await??["events"]
            .as_array()
            .unwrap()
            .len(),
        1
    );
    replacement.cancel().await?;
    assert!(timeout(budget, original.next()).await?.is_err());
    assert!(timeout(budget, relay).await??? > 0);
    timeout(budget, missed.wait_for(|s| *s == MemberState::Disconnected)).await??;
    let j = index(new);
    nodes[j].0.kill()?;
    timeout(
        budget,
        states[j].wait_for(|s| *s == MemberState::Disconnected),
    )
    .await??;
    assert!(routes
        .await_leader(Duration::from_millis(500))
        .await
        .is_err());
    Ok(())
}

// Only the disposable cold-start fixture requires unanimous convergence.
// Normal routing must remain usable when a follower is unavailable.
fn bootstrap_view(s: &serde_json::Value) -> Option<(u64, u64)> {
    fn positive(value: &serde_json::Value) -> Option<u64> {
        value
            .as_u64()
            .or_else(|| value.as_str()?.parse().ok())
            .filter(|n| *n > 0)
    }
    positive(&s["header"]["revision"])?;
    positive(&s["raftAppliedIndex"])?;
    Some((positive(&s["leader"])?, positive(&s["raftTerm"])?))
}

fn stable_view(views: &[Option<(u64, u64)>]) -> Option<(u64, u64)> {
    let first = (*views.first()?)?;
    views.iter().all(|v| *v == Some(first)).then_some(first)
}

#[test]
fn bootstrap_requires_applied_revision_and_consistent_election() {
    let mut status = serde_json::json!({"leader":"8","raftTerm":3,"raftAppliedIndex":"2"});
    assert_eq!(bootstrap_view(&status), None);
    status["header"] = serde_json::json!({"revision":"1"});
    let good = bootstrap_view(&status);
    assert_eq!(stable_view(&[good; 3]), Some((8, 3)));
    for other in [None, Some((8, 4)), Some((7, 3))] {
        assert_eq!(stable_view(&[good, good, other]), None);
    }
}
