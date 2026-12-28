use super::*;
use futures_util::{stream::FuturesUnordered, StreamExt};
use tokio::sync::watch;

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum MemberState {
    Ready,
    Draining,
    Disconnected,
}

/// One connection generation. A new connection requires fresh enrollment.
pub struct Member<'a> {
    client: &'a Client,
    id: u64,
}

fn number(v: &Value) -> Option<u64> {
    v.as_u64().or_else(|| v.as_str()?.parse().ok())
}

impl Client {
    pub async fn monitor_maintenance(&self) -> anyhow::Result<Member<'_>> {
        let status = self
            .call("maintenance.status", json!({"progress_notify":true}))
            .await?;
        anyhow::ensure!(
            status["progress_notify"] == true,
            "maintenance subscription unavailable"
        );
        let id = number(&status["header"]["member_id"])
            .filter(|id| *id != 0)
            .ok_or_else(|| anyhow::anyhow!("invalid member id"))?;
        Ok(Member { client: self, id })
    }
}
impl Member<'_> {
    pub fn state(&self) -> MemberState {
        *self.client.state.borrow()
    }
    pub fn subscribe(&self) -> watch::Receiver<MemberState> {
        self.client.state.clone()
    }
    pub fn id(&self) -> u64 {
        self.id
    }
}

/// Poll status concurrently so a slow follower cannot block a healthy leader.
/// Only discovery is retried. The caller owns all business operations.
pub struct Routes<'a>(Vec<Member<'a>>);
impl<'a> Routes<'a> {
    pub fn new(nodes: Vec<Member<'a>>) -> anyhow::Result<Self> {
        let mut ids = std::collections::HashSet::new();
        anyhow::ensure!(
            !nodes.is_empty()
                && nodes
                    .iter()
                    .all(|m| m.client.cluster_id == nodes[0].client.cluster_id && ids.insert(m.id)),
            "empty, mixed or duplicate members"
        );
        Ok(Self(nodes))
    }
    pub async fn await_leader(&self, budget: Duration) -> anyhow::Result<&'a Client> {
        anyhow::ensure!(!budget.is_zero(), "zero discovery budget");
        tokio::time::timeout(budget, async {
            loop {
                let mut checks = self
                    .0
                    .iter()
                    .filter(|m| m.state() == MemberState::Ready)
                    .map(|m| async move { (m, m.client.status().await) })
                    .collect::<FuturesUnordered<_>>();
                anyhow::ensure!(!checks.is_empty(), "no ready members");
                while let Some((m, result)) = checks.next().await {
                    match result {
                        Ok(status)
                            if number(&status["leader"]) == Some(m.id)
                                && m.state() == MemberState::Ready =>
                        {
                            return Ok(m.client)
                        }
                        Err(e)
                            if e.downcast_ref::<RemoteError>()
                                .is_some_and(|e| !matches!(e.0.code, 4 | 14)) =>
                        {
                            return Err(e)
                        }
                        _ => {}
                    }
                }
                tokio::time::sleep(Duration::from_millis(50)).await;
            }
        })
        .await?
    }
}
