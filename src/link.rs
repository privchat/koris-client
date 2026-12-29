use super::*;
use msgtrans::ClientEvent;
use protocol::BizType;
use std::{
    collections::HashMap,
    sync::{Arc, Mutex},
};
use tokio::sync::{mpsc, OnceCell};
#[derive(Clone)]
pub enum TlsPolicy {
    LoopbackPlain,
    SpkiPin {
        pins: Vec<String>,
        server_name: String,
    },
    CaBundle {
        pem: String,
        server_name: String,
    },
}
#[derive(Clone)]
pub struct ConnectOptions {
    pub addr: SocketAddr,
    pub tls: TlsPolicy,
    pub timeout: Duration,
}
type Feeds = Arc<Mutex<HashMap<u64, mpsc::Sender<Value>>>>;
pub struct Client {
    pub(super) transport: Arc<TransportClient>,
    cancel: mpsc::Sender<u64>,
    cleanup: tokio::task::JoinHandle<()>,
    pub(super) token: Option<String>,
    bound: OnceCell<String>,
    feeds: Feeds,
    pub(super) state: tokio::sync::watch::Receiver<MemberState>,
    reader: tokio::task::JoinHandle<()>,
    pub(super) addr: SocketAddr,
    pub cluster_id: u64,
    timeout: Duration,
    next: std::sync::atomic::AtomicU64,
}
impl Drop for Client {
    fn drop(&mut self) {
        self.reader.abort();
        self.cleanup.abort()
    }
}
async fn exchange(
    t: &TransportClient,
    kind: BizType,
    data: Vec<u8>,
    timeout: Duration,
) -> anyhow::Result<Vec<u8>> {
    let reply = t
        .request_with_options(
            data.into(),
            RequestOptions::default()
                .biz_type(kind as u8)
                .timeout(timeout),
        )
        .await?;
    anyhow::ensure!(reply.len() <= LIMIT, "response too large");
    Ok(reply.to_vec())
}
impl Client {
    pub async fn connect(
        addr: SocketAddr,
        pin: Option<String>,
        name: Option<String>,
    ) -> anyhow::Result<Self> {
        let tls = match pin {
            Some(p) => TlsPolicy::SpkiPin {
                pins: vec![p],
                server_name: name.unwrap_or_else(|| addr.ip().to_string()),
            },
            None => TlsPolicy::LoopbackPlain,
        };
        Self::connect_with(ConnectOptions {
            addr,
            tls,
            timeout: Duration::from_secs(6),
        })
        .await
    }
    pub async fn connect_with(options: ConnectOptions) -> anyhow::Result<Self> {
        let ConnectOptions { addr, tls, timeout } = options;
        let tcp = TcpClientConfig::new(&addr.to_string())?;
        let tcp = match tls {
            TlsPolicy::LoopbackPlain => {
                anyhow::ensure!(addr.ip().is_loopback(), "remote address requires TLS");
                tcp
            }
            TlsPolicy::SpkiPin { pins, server_name } => {
                anyhow::ensure!(
                    !pins.is_empty()
                        && pins
                            .iter()
                            .all(|p| STANDARD.decode(p).is_ok_and(|v| v.len() == 32)),
                    "invalid pin"
                );
                tcp.spki_pins(pins).server_name(server_name)
            }
            TlsPolicy::CaBundle { pem, server_name } => {
                tcp.ca_cert_pem(pem).server_name(server_name)
            }
        };
        let mut transport = TransportClientBuilder::new().protocol(tcp).build().await?;
        tokio::time::timeout(timeout, transport.connect()).await??;
        let mut events = transport.events().await?;
        let result = exchange(
            &transport,
            BizType::Hello,
            protocol::HELLO.to_vec(),
            timeout,
        )
        .await
        .and_then(|b| Ok(protocol::welcome(&b)?));
        let cluster_id = match result {
            Ok(id) => id,
            Err(e) => {
                let _ = transport.shutdown().await;
                return Err(e);
            }
        };
        let feeds: Feeds = Arc::default();
        let routes = feeds.clone();
        let transport = Arc::new(transport);
        let (cancel, mut pending) = mpsc::channel::<u64>(16);
        let cleanup_transport = transport.clone();
        let cleanup = tokio::spawn(async move {
            while let Some(id) = pending.recv().await {
                let Ok(data) = protocol::encode(&json!({"id":id})) else {
                    break;
                };
                if exchange(&cleanup_transport, BizType::WatchCancel, data, timeout)
                    .await
                    .is_err()
                {
                    let _ = cleanup_transport.shutdown().await;
                    break;
                }
            }
        });
        let overflow = cancel.clone();
        let reader_transport = transport.clone();
        let (updates, state) = tokio::sync::watch::channel(MemberState::Ready);
        let reader = tokio::spawn(async move {
            while let Some(event) = events.next().await {
                match event {
                    ClientEvent::Disconnected { .. } => break,
                    ClientEvent::Request(r)
                        if r.biz_type() == protocol::SESSION_PROBE && r.payload().is_empty() =>
                    {
                        r.respond_detached(vec![0, 0])
                    }
                    ClientEvent::Message(m) if m.biz_type() == BizType::Status as u8 => {
                        // msgtrans also forwards unmatched responses as messages.
                        // Losing a discovery race must not close a healthy link.
                        match protocol::read_response(m.payload()) {
                            Ok(Reply::Result(v)) if v == json!({"errors":["DRAINING"]}) => {
                                updates.send_replace(MemberState::Draining);
                            }
                            Ok(Reply::Result(v))
                                if v["header"]["member_id"].is_string()
                                    || v["header"]["member_id"].is_u64() => {}
                            Ok(Reply::Error(_)) => {}
                            _ => break,
                        }
                    }
                    ClientEvent::Message(m) if m.biz_type() == protocol::WATCH_PUSH => {
                        let Ok((id, v)) = protocol::read_push(m.payload()) else {
                            break;
                        };

                        let mut routes = routes.lock().unwrap();
                        if routes.get(&id).is_some_and(|tx| tx.try_send(v).is_err()) {
                            routes.remove(&id);
                            if overflow.try_send(id).is_err() {
                                break;
                            }
                        }
                    }
                    _ => {}
                }
            }
            updates.send_if_modified(|state| {
                if *state != MemberState::Ready {
                    return false;
                }
                *state = MemberState::Disconnected;
                true
            });
            routes.lock().unwrap().clear();
            let _ = reader_transport.shutdown().await;
        });
        Ok(Self {
            transport,
            token: None,
            bound: OnceCell::new(),
            feeds,
            state,
            reader,
            cancel,
            cleanup,
            cluster_id,
            addr,
            timeout,
            next: 1.into(),
        })
    }
    async fn send(&self, op: BizType, data: Vec<u8>) -> anyhow::Result<Reply> {
        // A previously selected client may have been withdrawn before use.
        if *self.state.borrow() != MemberState::Ready {
            return Ok(Reply::Error(protocol::Error {
                code: 14,
                message: "member withdrawn".into(),
            }));
        }
        let b = exchange(&self.transport, op, data, self.timeout).await?;
        Ok(protocol::read_response(&b)?)
    }
    pub(super) async fn put_bytes(&self, key: &[u8], value: &[u8]) -> anyhow::Result<()> {
        if let Some(t) = &self.token {
            self.bind(t).await?
        }
        let reply = match protocol::put(key, value, None) {
            Ok(bytes) => self.send(BizType::KvPut, bytes).await?,
            Err(protocol::CodecError::TooLarge) => Reply::too_large("request"),
            Err(e) => return Err(e.into()),
        };
        match reply {
            Reply::Result(_) => Ok(()),
            Reply::Error(e) => Err(RemoteError(e).into()),
        }
    }
    async fn bind(&self, token: &str) -> anyhow::Result<()> {
        let bound = self
            .bound
            .get_or_try_init(|| async {
                let body = protocol::encode(&json!({"token":token}))?;
                match self.send(BizType::Bind, body).await? {
                    Reply::Result(_) => Ok::<_, anyhow::Error>(token.to_owned()),
                    Reply::Error(e) => Err(RemoteError(e).into()),
                }
            })
            .await?;
        anyhow::ensure!(bound == token, "cannot change connection principal");
        Ok(())
    }
    pub async fn request(&self, input: Command) -> anyhow::Result<Reply> {
        let op = BizType::named(&input.op)?;
        if op != BizType::Authenticate {
            if let Some(token) = input.token.as_deref().or(self.token.as_deref()) {
                self.bind(token).await?;
            }
        }
        let body = match protocol::request(op, &input.body) {
            Err(protocol::CodecError::TooLarge) => return Ok(Reply::too_large("request")),
            result => result?,
        };
        self.send(op, body).await
    }
    pub async fn disconnect(self) -> anyhow::Result<()> {
        self.transport.shutdown().await?;
        Ok(())
    }
    pub async fn subscribe(
        &self,
        key: &[u8],
        revision: i64,
        window_ms: u16,
    ) -> anyhow::Result<WatchSubscription<'_>> {
        anyhow::ensure!(
            !key.is_empty() && revision > 0 && window_ms <= 1000,
            "invalid watch"
        );
        #[allow(deprecated, reason = "try_update is unavailable on Rust 1.88")]
        let id = self
            .next
            .fetch_update(
                std::sync::atomic::Ordering::Relaxed,
                std::sync::atomic::Ordering::Relaxed,
                |i| i.checked_add(1),
            )
            .map_err(|_| anyhow::anyhow!("id exhausted"))?;
        let (tx, rx) = mpsc::channel(16);
        {
            let mut feeds = self.feeds.lock().unwrap();
            anyhow::ensure!(feeds.len() < 16, "watch limit");
            feeds.insert(id, tx);
        }
        let sub = WatchSubscription {
            client: self,
            id,
            rx,
        };
        let v = self
            .call(
                "watch.subscribe",
                json!({
                    "id":id, "key":STANDARD.encode(key),
                    "start_revision":revision, "coalesce_ms":window_ms
                }),
            )
            .await?;
        anyhow::ensure!(v["id"] == id, "subscription mismatch");
        Ok(sub)
    }
}
pub struct WatchSubscription<'a> {
    client: &'a Client,
    id: u64,
    rx: mpsc::Receiver<Value>,
}
impl WatchSubscription<'_> {
    pub async fn next(&mut self) -> anyhow::Result<Value> {
        let v = self
            .rx
            .recv()
            .await
            .ok_or_else(|| anyhow::anyhow!("watch closed; resync required"))?;
        if let Some(code) = v["error"]["code"].as_i64() {
            return Err(RemoteError(protocol::Error {
                code: code as i32,
                message: "subscription ended".into(),
            })
            .into());
        }
        anyhow::ensure!(v["result"]["canceled"] != true, "resync required");
        Ok(v["result"].clone())
    }
    pub async fn cancel(self) -> anyhow::Result<()> {
        self.client
            .call("watch.cancel", json!({"id":self.id}))
            .await?;
        self.client.feeds.lock().unwrap().remove(&self.id);
        Ok(())
    }
}
impl Drop for WatchSubscription<'_> {
    fn drop(&mut self) {
        if self.client.feeds.lock().unwrap().remove(&self.id).is_some() {
            // There can be at most sixteen live watches. If cleanup stalls,
            // close the connection rather than abandoning server-side routes.
            if self.client.cancel.try_send(self.id).is_err() {
                let t = self.client.transport.clone();
                if let Ok(handle) = tokio::runtime::Handle::try_current() {
                    handle.spawn(async move {
                        let _ = t.shutdown().await;
                    });
                }
            }
        }
    }
}
