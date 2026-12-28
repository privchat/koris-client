#![doc = include_str!("../README.md")]
//! Reusable msgtrans session. Use one client for multiple requests.
use base64::{engine::general_purpose::STANDARD, Engine};
pub use koris_protocol as protocol;
use msgtrans::{RequestOptions, TcpClientConfig, TransportClient, TransportClientBuilder};
use protocol::{Command, Reply, LIMIT};
use std::{net::SocketAddr, time::Duration};
mod link;
pub use link::*;
use serde_json::{json, Value};

/// Typed remote failure. Transport and payload decoding failures propagate separately.
#[derive(Debug)]
pub struct RemoteError(pub protocol::Error);
impl std::fmt::Display for RemoteError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "Koris error {}", self.0.code)
    }
}
impl std::error::Error for RemoteError {}

impl Client {
    pub fn with_token(mut self, token: String) -> Self {
        self.token = Some(token);
        self
    }
    pub async fn call(&self, op: &str, body: Value) -> anyhow::Result<Value> {
        anyhow::ensure!(body.is_object(), "expected object body");
        match self
            .request(Command {
                op: op.into(),
                body,
                token: None,
            })
            .await?
        {
            Reply::Result(v) => Ok(v),
            Reply::Error(e) => Err(RemoteError(e).into()),
        }
    }
    pub async fn status(&self) -> anyhow::Result<Value> {
        self.call("maintenance.status", json!({})).await
    }
    pub async fn put(&self, key: &[u8], value: &[u8]) -> anyhow::Result<()> {
        self.put_bytes(key, value).await
    }
    pub async fn get(&self, key: &[u8]) -> anyhow::Result<Option<Vec<u8>>> {
        decode_range(
            self.call("kv.range", json!({"key":STANDARD.encode(key)}))
                .await?,
        )
    }
    pub async fn delete(&self, key: &[u8]) -> anyhow::Result<bool> {
        let result = self
            .call("kv.deleterange", json!({"key":STANDARD.encode(key)}))
            .await?;
        match result.get("deleted") {
            None => Ok(false),
            Some(v) if v == "1" || v == 1 => Ok(true),
            Some(v) if v == "0" || v == 0 => Ok(false),
            _ => anyhow::bail!("invalid deleted count"),
        }
    }
}
fn decode_range(result: Value) -> anyhow::Result<Option<Vec<u8>>> {
    anyhow::ensure!(result.is_object(), "invalid range response");
    let Some(values) = result.get("kvs") else {
        return Ok(None);
    };
    let rows = values
        .as_array()
        .ok_or_else(|| anyhow::anyhow!("invalid kvs"))?;
    let Some(row) = rows.first() else {
        return Ok(None);
    };
    anyhow::ensure!(
        row.is_object() && rows.len() == 1,
        "invalid single key response"
    );
    let value = match row.get("value") {
        None => "",
        Some(v) => v.as_str().ok_or_else(|| anyhow::anyhow!("invalid value"))?,
    };
    Ok(Some(STANDARD.decode(value)?))
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn missing_empty_and_binary() {
        assert_eq!(decode_range(json!({})).unwrap(), None);
        assert_eq!(
            decode_range(json!({"kvs":[{"key":"YQ=="}]})).unwrap(),
            Some(vec![])
        );
        assert_eq!(
            decode_range(json!({"kvs":[{"value":"AP8="}]})).unwrap(),
            Some(vec![0, 255])
        );
        assert!(decode_range(json!({"kvs":[{"value":"!"}]})).is_err());
    }
    #[tokio::test]
    async fn reject_unpinned_remote() {
        assert!(
            Client::connect("192.0.2.1:2379".parse().unwrap(), None, None)
                .await
                .is_err()
        );
    }
}
mod snapshot;
pub use snapshot::*;
mod services;
pub use services::*;

mod maintenance;
pub use maintenance::*;

/// Classification for a single write, never an automatic replay policy.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum WriteFailure {
    RejectedBeforeRaft,
    Capacity,
    OutcomeUnknown,
    Other,
}

impl WriteFailure {
    pub fn classify(error: &anyhow::Error) -> Self {
        let Some(RemoteError(e)) = error.downcast_ref::<RemoteError>() else {
            return Self::OutcomeUnknown;
        };
        match (e.code, e.message.as_str()) {
            (8, "proposal queue saturated" | "request capacity exhausted") => {
                Self::RejectedBeforeRaft
            }
            (8, _) => Self::Capacity,
            (4 | 14, _) => Self::OutcomeUnknown,
            _ => Self::Other,
        }
    }
}

#[test]
fn write_failure_requires_exact_admission_signal() {
    use WriteFailure::*;
    for (code, message, expected) in [
        (8, "proposal queue saturated", RejectedBeforeRaft),
        (8, "request capacity exhausted", RejectedBeforeRaft),
        (8, "proposal queue saturated!", Capacity),
        (8, "response too large", Capacity),
        (14, "proposal queue saturated", OutcomeUnknown),
        (4, "", OutcomeUnknown),
        (3, "", Other),
    ] {
        let e = RemoteError(protocol::Error {
            code,
            message: message.into(),
        });
        assert_eq!(WriteFailure::classify(&e.into()), expected);
    }
    assert_eq!(
        WriteFailure::classify(&anyhow::anyhow!("closed")),
        OutcomeUnknown
    );
}
