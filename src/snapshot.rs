//! Complete, single-revision reads and a scope-bound durable high-water mark.
use super::*;
use anyhow::{ensure, Context};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::{
    collections::BTreeMap,
    fs::File,
    io::{Read, Write},
    path::PathBuf,
};
const MAX: u64 = 32 * 1024 * 1024;

#[derive(Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct Scope {
    pub cluster_id: u64,
    pub history_id: String,
    pub namespace: String,
    pub scope: String,
}
#[derive(Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct RevisionSnapshot {
    pub source: Scope,
    pub revision: i64,
    pub entries: BTreeMap<String, String>,
}
impl RevisionSnapshot {
    pub fn get(&self, key: &[u8]) -> anyhow::Result<Option<Vec<u8>>> {
        self.entries
            .get(&STANDARD.encode(key))
            .map(|x| STANDARD.decode(x))
            .transpose()
            .map_err(Into::into)
    }
}
fn number(v: &Value) -> anyhow::Result<i64> {
    v.as_i64()
        .or_else(|| v.as_str()?.parse().ok())
        .context("missing integer")
}
fn range_end(key: &[u8]) -> anyhow::Result<Vec<u8>> {
    let mut end = key.to_vec();
    while let Some(v) = end.pop() {
        if v < 255 {
            end.push(v + 1);
            return Ok(end);
        }
    }
    anyhow::bail!("unbounded prefix")
}
impl Client {
    pub async fn read_snapshot(
        &self,
        scope: &Scope,
        prefix: &[u8],
        page_size: u16,
    ) -> anyhow::Result<RevisionSnapshot> {
        ensure!(
            scope.cluster_id == self.cluster_id && page_size > 0 && !scope.history_id.is_empty(),
            "invalid snapshot source"
        );
        for _ in 0..3 {
            match self.pages(scope, prefix, page_size).await {
                Err(e)
                    if e.downcast_ref::<RemoteError>()
                        .is_some_and(|e| e.0.code == 11) =>
                {
                    continue
                }
                r => return r,
            }
        }
        anyhow::bail!("history compacted during snapshot")
    }
    async fn pages(
        &self,
        scope: &Scope,
        prefix: &[u8],
        page_size: u16,
    ) -> anyhow::Result<RevisionSnapshot> {
        let end = range_end(prefix)?;
        let mut key = prefix.to_vec();
        let mut entries = BTreeMap::new();
        let mut revision = 0;
        let mut total = 0;
        let mut limit = page_size;
        loop {
            let result = self
                .call(
                    "kv.range",
                    json!({
                        "key":STANDARD.encode(&key), "range_end":STANDARD.encode(&end),
                        "limit":limit.to_string(), "revision":revision.to_string(),
                        "sort_order":"ASCEND", "sort_target":"KEY"
                    }),
                )
                .await;
            let r = match result {
                Err(e)
                    if limit > 1
                        && e.downcast_ref::<RemoteError>()
                            .is_some_and(|e| e.0.code == 8) =>
                {
                    limit /= 2;
                    continue;
                }
                x => x?,
            };
            let header = &r["header"];
            ensure!(
                header["cluster_id"]
                    .as_str()
                    .and_then(|s| s.parse::<u64>().ok())
                    == Some(self.cluster_id),
                "cluster changed"
            );
            let seen = number(&header["revision"])?;
            if revision == 0 {
                revision = seen;
            }
            ensure!(revision > 0 && seen >= revision, "revision regressed");
            let rows = match r.get("kvs") {
                None => &[][..],
                Some(v) => v.as_array().context("invalid rows")?.as_slice(),
            };
            for row in rows {
                let k = row["key"].as_str().context("missing key")?;
                let raw = STANDARD.decode(k)?;
                ensure!(
                    raw >= key && raw < end && number(&row["mod_revision"])? <= revision,
                    "inconsistent page"
                );
                let v = match row.get("value") {
                    Some(x) => x.as_str().context("invalid bytes")?,
                    None => "",
                };
                STANDARD.decode(v)?;
                total += k.len() + v.len() + 8;
                ensure!(
                    total < MAX as usize && entries.len() < 65536,
                    "snapshot too large"
                );
                entries.insert(k.to_owned(), v.to_owned());
                key = raw;
                key.push(0);
            }
            match r.get("more") {
                None | Some(Value::Bool(false)) => break,
                Some(Value::Bool(true)) => ensure!(!rows.is_empty(), "no page progress"),
                _ => anyhow::bail!("invalid pagination"),
            }
        }
        Ok(RevisionSnapshot {
            source: scope.clone(),
            revision,
            entries,
        })
    }
}
#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Record {
    schema_version: u16,
    payload: RevisionSnapshot,
    sha256: [u8; 32],
}
fn digest(s: &RevisionSnapshot) -> anyhow::Result<[u8; 32]> {
    Ok(Sha256::digest(serde_json::to_vec(&(1u16, s))?).into())
}
/// Use a private, trusted directory. Credentials must never be placed in snapshots.
pub struct SnapshotCache {
    path: PathBuf,
    source: Scope,
}
impl SnapshotCache {
    pub fn new(path: PathBuf, source: Scope) -> anyhow::Result<Self> {
        ensure!(
            path.is_absolute()
                && path.file_name().is_some()
                && source.cluster_id != 0
                && !source.history_id.trim().is_empty()
                && !source.scope.is_empty(),
            "invalid cache scope"
        );
        protocol::kv_key(&source.namespace, "check")?;
        Ok(Self { path, source })
    }
    pub fn load(&self) -> anyhow::Result<Option<RevisionSnapshot>> {
        let f = match File::open(&self.path) {
            Ok(f) => f,
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(None),
            Err(e) => return Err(e.into()),
        };
        let mut data = Vec::new();
        f.take(MAX + 1).read_to_end(&mut data)?;
        ensure!(data.len() <= MAX as usize, "cache too large");
        let r: Record = serde_json::from_slice(&data)?;
        ensure!(
            r.schema_version == 1 && r.sha256 == digest(&r.payload)? && r.payload.revision > 0,
            "invalid cache"
        );
        ensure!(
            r.payload.source == self.source,
            "cache scope or history mismatch"
        );
        Ok(Some(r.payload))
    }
    fn lock(&self) -> anyhow::Result<File> {
        let mut name = self.path.as_os_str().to_owned();
        name.push(".lock");
        let f = File::options()
            .read(true)
            .write(true)
            .create(true)
            .truncate(false)
            .open(name)?;
        fs2::FileExt::lock_exclusive(&f)?;
        Ok(f)
    }
    pub fn store(&self, s: &RevisionSnapshot) -> anyhow::Result<()> {
        let _lock = self.lock()?;
        ensure!(s.source == self.source && s.revision > 0, "wrong source");
        if let Some(old) = self.load()? {
            ensure!(s.revision >= old.revision, "stale snapshot");
            if old.revision == s.revision {
                ensure!(old == *s, "conflicting revision");
                return Ok(());
            }
        }
        self.replace(s)
    }
    fn replace(&self, s: &RevisionSnapshot) -> anyhow::Result<()> {
        ensure!(cfg!(unix), "durable replacement unsupported");
        let record = Record {
            payload: s.clone(),
            schema_version: 1,
            sha256: digest(s)?,
        };
        let bytes = serde_json::to_vec(&record)?;
        ensure!(bytes.len() <= MAX as usize, "cache too large");
        let parent = self.path.parent().unwrap();
        let mut temp = tempfile::NamedTempFile::new_in(parent)?;
        temp.write_all(&bytes)?;
        temp.as_file().sync_all()?;
        temp.persist(&self.path)?;
        File::open(parent)?.sync_all()?;
        Ok(())
    }
    /// The caller must check independent authoritative watermarks and record approval.
    pub fn reset_history(
        &mut self,
        new: &RevisionSnapshot,
        authorize_and_audit: impl FnOnce(&RevisionSnapshot, &RevisionSnapshot) -> anyhow::Result<()>,
    ) -> anyhow::Result<()> {
        let _lock = self.lock()?;
        let old = self.load()?.context("no existing baseline")?;
        ensure!(
            new.revision > 0
                && new.source.cluster_id != 0
                && !new.source.history_id.trim().is_empty()
                && new.source.history_id != self.source.history_id
                && new.source.namespace == self.source.namespace
                && new.source.scope == self.source.scope,
            "invalid recovery scope"
        );
        authorize_and_audit(&old, new)?;
        self.replace(new)?;
        self.source = new.source.clone();
        Ok(())
    }
}
#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn late_snapshot_corruption_and_disaster_recovery() -> anyhow::Result<()> {
        let dir = tempfile::tempdir()?;
        let path = dir.path().join("cache");
        let mut snap = RevisionSnapshot {
            source: Scope {
                cluster_id: 42,
                history_id: "a".into(),
                namespace: "demo".into(),
                scope: "orders".into(),
            },
            revision: 100,
            entries: BTreeMap::new(),
        };
        let mut c = SnapshotCache::new(path.clone(), snap.source.clone())?;
        let old = snap.clone();
        snap.revision = 110;
        let gate = std::sync::Barrier::new(2);
        std::thread::scope(|s| {
            let late = s.spawn(|| {
                let late = old.clone();
                gate.wait();
                c.store(&late)
            });
            c.store(&snap).unwrap();
            gate.wait();
            assert!(late.join().unwrap().is_err())
        });
        assert!(c.load()?.unwrap() == snap);
        c.store(&snap)?;
        snap.entries.insert("YQ==".into(), "".into());
        assert!(c.store(&snap).is_err());
        snap.source.history_id = "b".into();
        snap.revision = 1;
        assert!(c.store(&snap).is_err());
        assert!(c
            .reset_history(&snap, |_, _| anyhow::bail!("denied"))
            .is_err());
        c.reset_history(&snap, |a, b| {
            ensure!(a.revision == 110 && b.revision == 1, "baseline mismatch");
            Ok(())
        })?;
        assert_eq!(c.load()?.unwrap().get(b"a")?, Some(vec![]));
        std::fs::write(path, b"{")?;
        assert!(c.load().is_err());
        assert!(c.store(&snap).is_err());
        Ok(())
    }
}

/// The cache holds only an active pointer and the immutable document it names.
#[derive(Clone)]
pub struct ConfigView {
    pub release: String,
    pub files: BTreeMap<String, String>,
    pub revision: i64,
    pub last_sync: Option<std::time::SystemTime>,
    pub state: SyncState,
}
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum SyncState {
    Cached,
    Live,
    Disconnected,
    Denied,
    Rejected,
}
fn view(snapshot: &RevisionSnapshot, root: &str, state: SyncState) -> anyhow::Result<ConfigView> {
    let release = String::from_utf8(
        snapshot
            .get(format!("{root}/current").as_bytes())?
            .context("missing release")?,
    )?;
    protocol::kv_key("check", &release)?;
    let data = snapshot
        .get(format!("{root}/releases/{release}").as_bytes())?
        .context("incomplete release")?;
    let files: BTreeMap<String, String> = serde_json::from_slice(&data)?;
    ensure!(!files.is_empty(), "empty configuration");
    Ok(ConfigView {
        release,
        files,
        revision: snapshot.revision,
        last_sync: (state == SyncState::Live).then(std::time::SystemTime::now),
        state,
    })
}
impl Client {
    async fn config_snapshot(
        &self,
        source: &Scope,
        root: &str,
    ) -> anyhow::Result<RevisionSnapshot> {
        ensure!(source.cluster_id == self.cluster_id, "unexpected cluster");
        let pointer = format!("{root}/current");
        let r = self
            .call("kv.range", json!({"key":STANDARD.encode(&pointer)}))
            .await?;
        ensure!(
            r["header"]["cluster_id"]
                .as_str()
                .and_then(|v| v.parse::<u64>().ok())
                == Some(source.cluster_id),
            "unexpected configuration cluster"
        );
        let revision = number(&r["header"]["revision"])?;
        ensure!(revision > 0, "invalid pointer revision");
        let release = decode_range(r)?.context("missing pointer")?;
        let name = std::str::from_utf8(&release)?;
        protocol::kv_key("check", name)?;
        let document = format!("{root}/releases/{name}");
        let result = self
            .call(
                "kv.range",
                json!({"key":STANDARD.encode(&document),"revision":revision.to_string()}),
            )
            .await?;
        ensure!(
            result["header"]["cluster_id"]
                .as_str()
                .and_then(|v| v.parse::<u64>().ok())
                == Some(source.cluster_id),
            "cluster changed during read"
        );
        ensure!(
            number(&result["kvs"][0]["mod_revision"])? <= revision,
            "configuration beyond pointer revision"
        );
        let data = decode_range(result)?.context("missing document")?;
        Ok(RevisionSnapshot {
            source: source.clone(),
            revision,
            entries: BTreeMap::from([
                (STANDARD.encode(pointer), STANDARD.encode(release)),
                (STANDARD.encode(document), STANDARD.encode(data)),
            ]),
        })
    }
}
use std::sync::Arc;
use tokio::sync::watch;
pub struct ConfigWatcher {
    updates: watch::Receiver<Option<Arc<ConfigView>>>,
    task: Option<tokio::task::JoinHandle<()>>,
    stop: watch::Sender<bool>,
}
impl ConfigWatcher {
    /// Scope names the service. Validation runs before both publication and persistence.
    pub fn start(
        options: ConnectOptions,
        token: Option<String>,
        cache: SnapshotCache,
        validate: impl Fn(&ConfigView) -> anyhow::Result<()> + Send + Sync + 'static,
    ) -> anyhow::Result<Self> {
        let source = cache.source.clone();
        protocol::kv_key(&source.namespace, &source.scope)?;
        let root = format!(
            "/koris/v1/data/{}/config/{}",
            source.namespace, source.scope
        );
        let initial = cache
            .load()?
            .map(|s| view(&s, &root, SyncState::Cached))
            .transpose()?;
        if let Some(v) = &initial {
            validate(v)?
        }
        let (tx, updates) = watch::channel(initial.map(Arc::new));
        let (stop, mut quit) = watch::channel(false);
        let cache = Arc::new(cache);
        let task = tokio::spawn(async move {
            let mut backoff = 100u64;
            loop {
                let connect = Client::connect_with(options.clone());
                let conn = tokio::select! {_=quit.changed()=>break,r=connect=>r};
                let mut state = SyncState::Disconnected;
                if let Ok(mut client) = conn {
                    client.token.clone_from(&token);
                    let run = async {
                        loop {
                            let snap = client.config_snapshot(&source, &root).await?;
                            let next = view(&snap, &root, SyncState::Live)?;
                            if let Some(active) = tx.borrow().as_ref() {
                                ensure!(
                                    active.revision <= next.revision,
                                    "older than applied configuration"
                                );
                                ensure!(
                                    active.revision != next.revision
                                        || (active.files == next.files
                                            && active.release == next.release),
                                    "conflicting applied configuration"
                                );
                            }
                            validate(&next)?;
                            let cache = cache.clone();
                            tokio::task::spawn_blocking(move || cache.store(&snap)).await??;
                            let start =
                                next.revision.checked_add(1).context("revision exhausted")?;
                            tx.send_replace(Some(Arc::new(next)));
                            backoff = 100;
                            let pointer = format!("{root}/current");
                            let sub = client.subscribe(pointer.as_bytes(), start, 25);
                            let mut sub = sub.await?;
                            let event =
                                tokio::time::timeout(Duration::from_secs(30), sub.next()).await;
                            sub.cancel().await?;
                            if let Ok(r) = event {
                                r?;
                            }
                        }
                        #[allow(unreachable_code)]
                        Ok::<(), anyhow::Error>(())
                    };
                    let result = tokio::select! {_=quit.changed()=>None,r=run=>Some(r)};
                    let _ = client.disconnect().await;
                    let Some(result) = result else { break };
                    if let Err(e) = result {
                        if e.downcast_ref::<RemoteError>()
                            .is_some_and(|r| matches!(r.0.code, 7 | 16))
                        {
                            state = SyncState::Denied
                        } else if e.downcast_ref::<msgtrans::TransportError>().is_none() {
                            state = SyncState::Rejected
                        }
                    }
                }
                tx.send_modify(|v| {
                    if state == SyncState::Denied {
                        *v = None
                    } else if let Some(view) = v {
                        Arc::make_mut(view).state = state
                    }
                });
                if state == SyncState::Denied {
                    break;
                }
                let jitter = std::time::SystemTime::now()
                    .duration_since(std::time::UNIX_EPOCH)
                    .unwrap_or_default()
                    .subsec_nanos() as u64
                    % backoff;
                tokio::select! {_=quit.changed()=>break,_=tokio::time::sleep(Duration::from_millis(backoff+jitter))=>{}}
                backoff = (backoff * 2).min(5000);
            }
        });
        Ok(Self {
            updates,
            task: Some(task),
            stop,
        })
    }
    pub fn current(&self) -> Option<Arc<ConfigView>> {
        self.updates.borrow().clone()
    }
    pub fn subscribe(&self) -> watch::Receiver<Option<Arc<ConfigView>>> {
        self.updates.clone()
    }
    pub async fn shutdown(mut self) -> anyhow::Result<()> {
        self.stop.send_replace(true);
        if let Some(task) = self.task.take() {
            task.await?
        }
        Ok(())
    }
}
impl Drop for ConfigWatcher {
    fn drop(&mut self) {
        self.stop.send_replace(true);
    }
}
