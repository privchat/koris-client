//! Typed APIs shared with the Kotlin SDK. Session proofs are memory-only.
use super::*;
use anyhow::{ensure, Context};
use std::{collections::BTreeMap, net::IpAddr};
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum SessionMode {
    Local,
    Portable,
}
pub struct SessionLease {
    pub id: i64,
    namespace: String,
    grace: u32,
    proof: String,
    mode: SessionMode,
    addr: SocketAddr,
    cluster: u64,
}
impl Client {
    pub fn namespace<'a>(&'a self, name: &str) -> anyhow::Result<Namespace<'a>> {
        protocol::kv_key(name, "check")?;
        Ok(Namespace {
            client: self,
            name: name.to_owned(),
        })
    }
}
pub struct Namespace<'a> {
    client: &'a Client,
    name: String,
}
impl Namespace<'_> {
    pub async fn get(&self, key: &str) -> anyhow::Result<Option<Vec<u8>>> {
        self.client.get(&protocol::kv_key(&self.name, key)?).await
    }
    pub async fn put(&self, key: &str, value: &[u8]) -> anyhow::Result<()> {
        self.client
            .put(&protocol::kv_key(&self.name, key)?, value)
            .await
    }
    pub async fn delete(&self, key: &str) -> anyhow::Result<bool> {
        self.client
            .delete(&protocol::kv_key(&self.name, key)?)
            .await
    }
    /// None requires absence. An empty slice requires an existing empty value.
    pub async fn compare_and_set(
        &self,
        key: &str,
        expected: Option<&[u8]>,
        value: &[u8],
    ) -> anyhow::Result<bool> {
        let key = STANDARD.encode(protocol::kv_key(&self.name, key)?);
        let compare = equal(&key, expected);
        let put = json!({"request_put":{"key":key,"value":STANDARD.encode(value)}});
        self.transaction(vec![compare], vec![put]).await
    }

    async fn transaction(&self, compare: Vec<Value>, success: Vec<Value>) -> anyhow::Result<bool> {
        let result = self
            .client
            .call("kv.txn", json!({"compare":compare,"success":success}))
            .await?;
        match result.get("succeeded") {
            None => Ok(false),
            Some(x) => x.as_bool().context("unexpected transaction result"),
        }
    }

    /// This handle is separate from a connection-bound registration.
    pub async fn register_ttl(
        &self,
        service: &str,
        instance: &str,
        ip: IpAddr,
        seconds: u32,
    ) -> anyhow::Result<TtlRegistration<'_>> {
        ensure!(seconds > 0, "invalid ttl");
        protocol::kv_key(service, instance)?;
        let key = format!("{}{instance}", self.prefix("services", service)?);
        let reply = self
            .client
            .call("lease.grant", json!({"TTL":seconds.to_string()}))
            .await?;
        let id = reply["ID"]
            .as_str()
            .context("missing lease")?
            .parse::<i64>()?;
        ensure!(id != 0, "invalid lease");
        let lease = TtlRegistration {
            client: self.client,
            id,
        };
        // A write timeout leaves ownership unknown. The granted TTL bounds its lifetime.
        self.put_instance(&key, ip, id).await?;
        Ok(lease)
    }

    async fn put_instance(&self, key: &str, ip: IpAddr, lease: i64) -> anyhow::Result<()> {
        let body = json!({"key":STANDARD.encode(key),"value":STANDARD.encode(ip.to_string()),"lease":lease.to_string()});
        self.client.call("kv.put", body).await?;
        Ok(())
    }

    fn prefix(&self, kind: &str, service: &str) -> anyhow::Result<String> {
        protocol::kv_key(&self.name, service)?;
        Ok(format!("/koris/v1/data/{}/{kind}/{service}/", self.name))
    }
    async fn session(
        &self,
        mode: SessionMode,
        grace: u32,
        prev: Option<&SessionLease>,
    ) -> anyhow::Result<SessionLease> {
        ensure!((3..=120).contains(&grace), "invalid grace");
        let op = match (mode, prev.is_some()) {
            (SessionMode::Local, false) => "session.grant",
            (SessionMode::Local, true) => "session.resume",
            (SessionMode::Portable, false) => "session.portable.grant",
            (SessionMode::Portable, true) => "session.portable.resume",
        };
        let mut body = json!({});
        if prev.is_none() || mode == SessionMode::Portable {
            body["grace_seconds"] = json!(grace)
        }
        if mode == SessionMode::Portable {
            body["namespace"] = json!(self.name)
        }
        if let Some(old) = prev {
            ensure!(
                old.namespace == self.name
                    && old.cluster == self.client.cluster_id
                    && (mode == SessionMode::Portable || old.addr == self.client.addr),
                "different session scope"
            );
            body["ID"] = json!(old.id.to_string());
            body["resume"] = json!(old.proof);
        }
        let v = self.client.call(op, body).await?;
        Ok(SessionLease {
            id: v["ID"].as_str().context("missing lease")?.parse()?,
            proof: v["resume"].as_str().context("missing proof")?.to_owned(),
            namespace: self.name.clone(),
            grace,
            mode,
            addr: self.client.addr,
            cluster: self.client.cluster_id,
        })
    }
    pub async fn register(
        &self,
        service: &str,
        instance: &str,
        ip: IpAddr,
        grace: u32,
        mode: SessionMode,
    ) -> anyhow::Result<SessionLease> {
        protocol::kv_key(service, instance)?;
        let key = format!("{}{instance}", self.prefix("services", service)?);
        let lease = self.session(mode, grace, None).await?;
        if let Err(err) = self.put_instance(&key, ip, lease.id).await {
            let _ = self.client.transport.shutdown().await;
            return Err(err);
        }
        Ok(lease)
    }
    pub async fn resume(&self, previous: SessionLease) -> anyhow::Result<SessionLease> {
        self.session(previous.mode, previous.grace, Some(&previous))
            .await
    }
    pub async fn addresses(&self, service: &str) -> anyhow::Result<Vec<IpAddr>> {
        let prefix = self.prefix("services", service)?;
        let mut end = prefix.clone();
        end.pop();
        end.push('0');
        let r = self
            .client
            .call(
                "kv.range",
                json!({"key":STANDARD.encode(prefix),"range_end":STANDARD.encode(end)}),
            )
            .await?;
        ensure!(r["more"] != true, "incomplete service directory");
        let mut result = Vec::new();
        for row in r["kvs"].as_array().into_iter().flatten() {
            let ip = String::from_utf8(
                STANDARD.decode(row["value"].as_str().context("missing address")?)?,
            )?
            .parse()?;
            if !result.contains(&ip) {
                result.push(ip)
            }
        }
        Ok(result)
    }
    pub async fn publish(
        &self,
        service: &str,
        expected: Option<&str>,
        release: &str,
        files: &BTreeMap<String, String>,
    ) -> anyhow::Result<bool> {
        ensure!(!files.is_empty(), "empty release");
        protocol::kv_key(service, release)?;
        let prefix = self.prefix("config", service)?;
        let pointer = STANDARD.encode(format!("{prefix}current"));
        let doc = STANDARD.encode(format!("{prefix}releases/{release}"));
        if let Some(version) = expected {
            protocol::kv_key(service, version)?;
        }
        let checks = vec![
            equal(&doc, None),
            equal(&pointer, expected.map(str::as_bytes)),
        ];
        let document = STANDARD.encode(serde_json::to_vec(files)?);
        let writes = vec![
            json!({"request_put":{"key":doc,"value":document}}),
            json!({"request_put":{"key":pointer,"value":STANDARD.encode(release)}}),
        ];
        self.transaction(checks, writes).await
    }
}

fn equal(key: &str, expected: Option<&[u8]>) -> Value {
    match expected {
        Some(v) => json!({"key":key,"result":"EQUAL","target":"VALUE","value":STANDARD.encode(v)}),
        None => json!({"key":key,"result":"EQUAL","target":"VERSION","version":"0"}),
    }
}

/// Renew explicitly. Revoking the lease cannot delete keys reassigned to another lease.
pub struct TtlRegistration<'a> {
    client: &'a Client,
    pub id: i64,
}
impl TtlRegistration<'_> {
    pub async fn renew(&self) -> anyhow::Result<u64> {
        let r = self
            .client
            .call("lease.keepalive", json!({"ID":self.id.to_string()}))
            .await?;
        let ttl = r["TTL"].as_str().context("expired lease")?.parse::<u64>()?;
        ensure!(ttl > 0, "expired lease");
        Ok(ttl)
    }
    pub async fn revoke(self) -> anyhow::Result<()> {
        self.client
            .call("lease.revoke", json!({"ID":self.id.to_string()}))
            .await?;
        Ok(())
    }
}
