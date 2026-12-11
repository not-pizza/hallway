use std::{
    collections::HashMap,
    sync::Mutex,
    time::{Duration, Instant},
};

use serde::{Deserialize, Serialize};

use crate::protocol::{Endpoint, EndpointMode};

const LEASE: Duration = Duration::from_secs(15);
const MAX_SNAPSHOT_BYTES: usize = 96 * 1024;
const MAX_RECIPIENTS: usize = 16;

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ThreadSnapshot {
    pub revision: String,
    pub title: String,
    pub status: String,
    pub plan_mode: bool,
    pub rows: Vec<ThreadRow>,
    pub tasks: Vec<ThreadTask>,
    pub truncated: bool,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "camelCase")]
pub enum ThreadRow {
    Message {
        id: String,
        role: String,
        text: String,
    },
    Activity {
        id: String,
        label: String,
        status: String,
    },
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ThreadTask {
    pub text: String,
    pub status: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(tag = "state", rename_all = "camelCase")]
pub enum ThreadView {
    Unavailable,
    Offline,
    Unchanged,
    Snapshot { snapshot: ThreadSnapshot },
}

#[derive(Debug, Deserialize)]
pub struct ThreadViewQuery {
    pub after: Option<String>,
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ThreadViewGrant {
    pub recipient: String,
    pub peer_id: Option<String>,
    pub snapshot: ThreadSnapshot,
}

#[derive(Debug, Deserialize)]
pub struct PublishThreadViews {
    pub grants: Vec<ThreadViewGrant>,
}

#[derive(Default)]
pub struct ThreadViews(Mutex<HashMap<String, (Instant, Vec<ThreadViewGrant>)>>);

impl ThreadViews {
    pub fn publish(
        &self,
        endpoint: &Endpoint,
        input: PublishThreadViews,
    ) -> Result<(), &'static str> {
        if input.grants.len() > MAX_RECIPIENTS
            || input.grants.iter().any(|grant| {
                !can_read(endpoint, &grant.recipient)
                    || grant.snapshot.revision.len() > 128
                    || serde_json::to_vec(&grant.snapshot)
                        .map_or(true, |data| data.len() > MAX_SNAPSHOT_BYTES)
            })
        {
            return Err("Invalid thread view grant or snapshot size");
        }

        let now = Instant::now();
        let mut views = self.0.lock().unwrap();
        views.retain(|_, (expires, _)| *expires > now);
        if input.grants.is_empty() {
            views.remove(&endpoint.id);
        } else {
            views.insert(endpoint.id.clone(), (now + LEASE, input.grants));
        }
        Ok(())
    }

    pub fn remove(&self, endpoint_id: &str) {
        self.0.lock().unwrap().remove(endpoint_id);
    }

    pub fn read(
        &self,
        endpoint: &Endpoint,
        recipient: &str,
        peer_id: Option<&str>,
        after: Option<&str>,
    ) -> ThreadView {
        if !can_read(endpoint, recipient) {
            return ThreadView::Unavailable;
        }

        let views = self.0.lock().unwrap();
        let Some((expires, grants)) = views.get(&endpoint.id) else {
            return ThreadView::Unavailable;
        };
        let Some(grant) = grants.iter().find(|grant| {
            grant.recipient == recipient
                && match peer_id {
                    Some(peer) => grant.peer_id.as_deref() == Some(peer),
                    None => grant.peer_id.is_none(),
                }
        }) else {
            return ThreadView::Unavailable;
        };
        if *expires <= Instant::now() {
            return ThreadView::Offline;
        }
        if after == Some(grant.snapshot.revision.as_str()) {
            return ThreadView::Unchanged;
        }
        ThreadView::Snapshot {
            snapshot: grant.snapshot.clone(),
        }
    }
}

pub fn can_read(endpoint: &Endpoint, recipient: &str) -> bool {
    endpoint.mode == EndpointMode::Collaborate
        && endpoint.owner != recipient
        && endpoint.allowlist.iter().any(|handle| handle == recipient)
}
