#![doc = include_str!("../README.md")]
//! Reusable msgtrans session. Use one client for multiple requests.
use base64::{engine::general_purpose::STANDARD, Engine};
pub use koris_protocol as protocol;
use msgtrans::{RequestOptions, TcpClientConfig, TransportClient, TransportClientBuilder};
use protocol::{Command, Reply, LIMIT, REQUEST};
use std::{net::SocketAddr, time::Duration};
pub struct Client(TransportClient, Option<String>);
impl Client {
    pub async fn connect(
        addr: SocketAddr,
        pin: Option<String>,
        server_name: Option<String>,
    ) -> anyhow::Result<Self> {
        anyhow::ensure!(
            addr.ip().is_loopback() || pin.is_some(),
            "remote connections require --pin"
        );
        let mut tcp = TcpClientConfig::new(&addr.to_string())?;
        if let Some(pin) = pin {
            anyhow::ensure!(STANDARD.decode(&pin)?.len() == 32, "invalid pin");
            tcp = tcp
                .spki_pins([pin])
                .server_name(server_name.unwrap_or_else(|| addr.ip().to_string()));
        }
        let mut client = TransportClientBuilder::new().protocol(tcp).build().await?;
        tokio::time::timeout(Duration::from_secs(5), client.connect()).await??;

        Ok(Self(client, None))
    }
    pub async fn request(&self, mut input: Command) -> anyhow::Result<Reply> {
        if input.token.is_none() && input.op != "auth.authenticate" {
            input.token.clone_from(&self.1);
        }
        let data = serde_json::to_vec(&input)?;
        if data.len() > LIMIT {
            return Ok(Reply::too_large("request"));
        }
        let reply = self
            .0
            .request_with_options(
                data.into(),
                RequestOptions::default()
                    .biz_type(REQUEST)
                    .timeout(Duration::from_secs(6)),
            )
            .await?;
        if reply.len() > LIMIT {
            return Ok(Reply::too_large("response"));
        }
        Ok(serde_json::from_slice(&reply)?)
    }
    pub async fn disconnect(self) -> anyhow::Result<()> {
        self.0.disconnect().await?;
        Ok(())
    }
}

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
        self.1 = Some(token);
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
        self.call(
            "kv.put",
            json!({"key":STANDARD.encode(key),"value":STANDARD.encode(value)}),
        )
        .await?;
        Ok(())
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
