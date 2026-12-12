use std::collections::{HashMap, HashSet};
use std::convert::Infallible;
use std::net::{Ipv4Addr, SocketAddr, SocketAddrV4};
use std::path::PathBuf;
use std::str::FromStr;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use anyhow::{anyhow, Context, Result};
use axum::extract::{Path as AxumPath, Query, State};
use axum::http::{HeaderMap, StatusCode};
use axum::response::sse::{Event as SseEvent, KeepAlive, Sse};
use axum::response::{IntoResponse, Response};
use axum::routing::{get, post};
use axum::{Json, Router};
use base64::{engine::general_purpose::URL_SAFE_NO_PAD, Engine};
use futures_util::Stream;
use hmac::{Hmac, Mac};
use iroh::address_lookup::memory::MemoryLookup;
use iroh::endpoint::presets;
use iroh::{Endpoint as IrohEndpoint, EndpointAddr, EndpointId, RelayMode, RelayUrl, TransportAddr};
use rand::RngCore;
use rusqlite::{params, Connection as SqlConnection};
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use sha2::{Digest, Sha256};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::sync::{broadcast, mpsc, oneshot};
use tokio_stream::wrappers::BroadcastStream;
use tokio_stream::StreamExt;
use tokio_util::sync::CancellationToken;

use crate::config::PeerIdentity;
use crate::delivery::{self, Operation, Progress, RequestStatus, StatusQuery, Submission};
use crate::protocol::{
    is_valid_endpoint_id, is_valid_slug, now_ms, parse_endpoint_id, AdvertiseEndpointInput,
    AuditEntry, ConnectedPeerInfo, Conversation, ConversationDetail, ConversationState, Endpoint,
    EndpointMode, EndpointPresence, EndpointStatus, InboxResponse, Message, MessageState,
    P2pStatus, SendMessageInput, SendMessageResult, UpdateEndpointInput,
    WaitReplyResponse, WakeupEvent, DEFAULT_ENDPOINT_TTL_MS,
    MAX_MESSAGE_BYTES, VERSION,
};
use crate::thread_view::{PublishThreadViews, ThreadView, ThreadViewQuery, ThreadViews};

pub const HALLWAY_ALPN: &[u8] = b"hallway/p2p/1";
pub const ROOM_INVITE_PREFIX: &str = "hlw_room_";
const MAX_FRAME_BYTES: usize = 256 * 1024;
const LAN_DISCOVERY_GROUP: Ipv4Addr = Ipv4Addr::new(239, 255, 77, 89);
const LAN_DISCOVERY_PORT: u16 = 41235;

type HmacSha256 = Hmac<Sha256>;

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum RelayPolicy {
    /// Use n0's public relays for initial handshake/fallback and automatically upgrade to direct UDP.
    Default,
    /// Disable all third-party relays (direct IP/UDP + LAN multicast discovery only).
    DirectOnly,
    /// Use only the specified self-hosted iroh-relay URL(s).
    Custom(Vec<String>),
}

impl RelayPolicy {
    pub fn as_str(&self) -> &'static str {
        match self {
            Self::Default => "default",
            Self::DirectOnly => "direct-only",
            Self::Custom(_) => "custom",
        }
    }

    pub fn custom_urls(&self) -> Vec<String> {
        match self {
            Self::Custom(urls) => urls.clone(),
            _ => Vec::new(),
        }
    }

    pub fn from_flags(direct_only: bool, relays: Vec<String>) -> Self {
        if direct_only {
            Self::DirectOnly
        } else if !relays.is_empty() {
            Self::Custom(relays)
        } else {
            Self::Default
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct RoomInvite {
    pub v: u8,
    pub name: String,
    pub secret: String,
    #[serde(default)]
    pub bootstrap: Vec<String>,
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub direct_only: bool,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub iroh_relays: Vec<String>,
}

pub fn create_room_invite(name: &str, bootstrap: Vec<String>) -> (RoomInvite, String, String) {
    create_room_invite_with_policy(name, bootstrap, false, Vec::new())
}

pub fn create_room_invite_with_policy(
    name: &str,
    bootstrap: Vec<String>,
    direct_only: bool,
    iroh_relays: Vec<String>,
) -> (RoomInvite, String, String) {
    let mut secret_bytes = [0u8; 32];
    rand::rng().fill_bytes(&mut secret_bytes);
    let secret = URL_SAFE_NO_PAD.encode(secret_bytes);
    let invite = RoomInvite {
        v: 2,
        name: if name.trim().is_empty() {
            "hallway-room".to_string()
        } else {
            name.trim().to_string()
        },
        secret: secret.clone(),
        bootstrap,
        direct_only,
        iroh_relays,
    };
    let code = encode_room_invite(&invite);
    let room_id = derive_room_id(&secret);
    (invite, code, room_id)
}

pub fn encode_room_invite(invite: &RoomInvite) -> String {
    let json = serde_json::to_vec(invite).expect("serialize room invite");
    format!("{ROOM_INVITE_PREFIX}{}", URL_SAFE_NO_PAD.encode(json))
}

pub fn parse_room_invite(code: &str) -> Result<(RoomInvite, String)> {
    let trimmed = code.trim();
    let encoded = trimmed.strip_prefix(ROOM_INVITE_PREFIX).ok_or_else(|| {
        anyhow!("Invalid Hallway room invite code — expected \"{ROOM_INVITE_PREFIX}...\"")
    })?;
    let bytes = URL_SAFE_NO_PAD
        .decode(encoded)
        .context("Malformed base64url in room invite code")?;
    let invite: RoomInvite =
        serde_json::from_slice(&bytes).context("Malformed JSON in room invite code")?;
    let secret_raw = URL_SAFE_NO_PAD
        .decode(&invite.secret)
        .context("Invalid room secret encoding")?;
    if secret_raw.len() < 16 {
        return Err(anyhow!("Room secret is too short"));
    }
    let room_id = derive_room_id(&invite.secret);
    Ok((invite, room_id))
}

pub fn derive_room_id(secret: &str) -> String {
    let mut hasher = Sha256::new();
    hasher.update(b"hallway-iroh-room-id-v2:");
    hasher.update(secret.as_bytes());
    hex::encode(hasher.finalize())
}

fn compute_room_proof(
    secret: &str,
    from_id: &EndpointId,
    to_id: &EndpointId,
    handle: &str,
) -> String {
    let key = URL_SAFE_NO_PAD
        .decode(secret)
        .unwrap_or_else(|_| secret.as_bytes().to_vec());
    let mut mac = HmacSha256::new_from_slice(&key).expect("HMAC key");
    mac.update(b"hallway-room-auth-v2:");
    mac.update(from_id.to_string().as_bytes());
    mac.update(b":");
    mac.update(to_id.to_string().as_bytes());
    mac.update(b":");
    mac.update(handle.as_bytes());
    URL_SAFE_NO_PAD.encode(mac.finalize().into_bytes())
}

fn gen_id(prefix: &str) -> String {
    let mut bytes = [0u8; 6];
    rand::rng().fill_bytes(&mut bytes);
    format!("{prefix}_{}", hex::encode(bytes))
}

#[derive(Debug, Clone, Serialize, Deserialize)]
struct KnownPeerGossip {
    peer_id: String,
    handle: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "camelCase")]
enum WireMessage {
    Hello {
        handle: String,
        proof: String,
        #[serde(default)]
        thread_views: bool,
    },
    ThreadViewRequest {
        request_id: String,
        endpoint_id: String,
        after: Option<String>,
    },
    ThreadViewResponse {
        request_id: String,
        view: ThreadView,
    },
    PeersSync {
        peers: Vec<KnownPeerGossip>,
    },
    EndpointsSync {
        endpoints: Vec<Endpoint>,
    },
    MessageDeliver {
        message_id: String,
        conversation_id: String,
        from_user: String,
        from_endpoint: String,
        to_user: String,
        to_endpoint: String,
        body: String,
        reply_to: Option<String>,
        created_at: i64,
    },
    MessageReceipt {
        message_id: String,
        conversation_id: String,
        state: Option<MessageState>,
        turn_count: Option<i64>,
        turn_budget: Option<i64>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        progress: Option<Progress>,
        conv_state: Option<ConversationState>,
        target_presence: Option<EndpointPresence>,
        target_status: Option<EndpointStatus>,
        error: Option<WireError>,
    },
    ConversationExtend {
        conversation_id: String,
        extra_turns: i64,
        new_budget: i64,
    },
}

#[derive(Debug, Clone, Serialize, Deserialize)]
struct WireError {
    status: u16,
    code: String,
    message: String,
}

async fn write_frame<W: tokio::io::AsyncWrite + Unpin>(
    w: &mut W,
    msg: &WireMessage,
) -> Result<()> {
    let data = serde_json::to_vec(msg)?;
    if data.len() > MAX_FRAME_BYTES {
        return Err(anyhow!("Wire frame exceeds max size"));
    }
    let len = (data.len() as u32).to_be_bytes();
    w.write_all(&len).await?;
    w.write_all(&data).await?;
    w.flush().await?;
    Ok(())
}

async fn read_frame<R: tokio::io::AsyncRead + Unpin>(r: &mut R) -> Result<Option<WireMessage>> {
    let mut len_buf = [0u8; 4];
    match r.read_exact(&mut len_buf).await {
        Ok(_) => {}
        Err(e) if e.kind() == std::io::ErrorKind::UnexpectedEof => return Ok(None),
        Err(e) => return Err(e.into()),
    }
    let len = u32::from_be_bytes(len_buf) as usize;
    if len == 0 || len > MAX_FRAME_BYTES {
        return Err(anyhow!("Invalid wire frame length: {len}"));
    }
    let mut buf = vec![0u8; len];
    r.read_exact(&mut buf).await?;
    let msg: WireMessage = serde_json::from_slice(&buf)?;
    Ok(Some(msg))
}

struct ActivePeer {
    peer_id: String,
    handle: String,
    connected_at: i64,
    initiator_is_local: bool,
    thread_views: bool,
    tx: mpsc::UnboundedSender<WireMessage>,
    conn: iroh::endpoint::Connection,
}

#[derive(Debug)]
struct ApiErr {
    status: StatusCode,
    code: String,
    message: String,
}

impl ApiErr {
    fn new(status: StatusCode, code: impl Into<String>, message: impl Into<String>) -> Self {
        Self {
            status,
            code: code.into(),
            message: message.into(),
        }
    }
}

impl From<delivery::Failure> for ApiErr {
    fn from((status, code, message): delivery::Failure) -> Self {
        Self::new(status, code, message)
    }
}

impl IntoResponse for ApiErr {
    fn into_response(self) -> Response {
        (
            self.status,
            Json(json!({
                "error": {
                    "code": self.code,
                    "message": self.message,
                }
            })),
        )
            .into_response()
    }
}

struct DirectAddrEntry {
    addr: EndpointAddr,
    seen_at_ms: i64,
    pinned: bool,
}

type ThreadViewWaiters = HashMap<String, (String, oneshot::Sender<ThreadView>)>;

struct P2pCore {
    identity: PeerIdentity,
    room_name: String,
    room_id: String,
    room_secret: String,
    relay_policy: RelayPolicy,
    local_token: Option<String>,
    http_url: Mutex<String>,
    iroh_ep: IrohEndpoint,
    memory_lookup: MemoryLookup,
    db: Mutex<SqlConnection>,
    peers: Mutex<HashMap<String, ActivePeer>>,
    direct_addrs: Mutex<HashMap<String, DirectAddrEntry>>,
    thread_views: ThreadViews,
    thread_view_waiters: Mutex<ThreadViewWaiters>,
    receipt_waiters: Mutex<HashMap<String, oneshot::Sender<WireMessage>>>,
    events_tx: broadcast::Sender<WakeupEvent>,
    dial_notify: tokio::sync::Notify,
    log_stderr: bool,
}

impl P2pCore {
    fn log(&self, msg: &str) {
        if self.log_stderr {
            eprintln!("{msg}");
        }
    }

    fn init_schema(db: &SqlConnection) -> Result<()> {
        db.execute_batch(&format!(
            "
            PRAGMA journal_mode = WAL;
            PRAGMA busy_timeout = 5000;

            CREATE TABLE IF NOT EXISTS local_endpoints (
                id TEXT PRIMARY KEY,
                owner TEXT NOT NULL,
                slug TEXT NOT NULL,
                title TEXT NOT NULL,
                description TEXT NOT NULL DEFAULT '',
                agent_kind TEXT NOT NULL DEFAULT 'generic',
                machine TEXT NOT NULL DEFAULT '',
                project TEXT NOT NULL DEFAULT '',
                branch TEXT NOT NULL DEFAULT '',
                status TEXT NOT NULL DEFAULT 'idle',
                status_note TEXT NOT NULL DEFAULT '',
                allowlist_json TEXT NOT NULL DEFAULT '[]',
                mode TEXT NOT NULL DEFAULT 'ask-only',
                last_seen_at INTEGER NOT NULL,
                ttl_ms INTEGER NOT NULL DEFAULT {DEFAULT_ENDPOINT_TTL_MS},
                created_at INTEGER NOT NULL,
                updated_at INTEGER NOT NULL
            );

            CREATE TABLE IF NOT EXISTS remote_endpoints (
                id TEXT PRIMARY KEY,
                peer_id TEXT NOT NULL,
                owner TEXT NOT NULL,
                slug TEXT NOT NULL,
                title TEXT NOT NULL,
                description TEXT NOT NULL DEFAULT '',
                agent_kind TEXT NOT NULL DEFAULT 'generic',
                machine TEXT NOT NULL DEFAULT '',
                project TEXT NOT NULL DEFAULT '',
                branch TEXT NOT NULL DEFAULT '',
                status TEXT NOT NULL DEFAULT 'idle',
                status_note TEXT NOT NULL DEFAULT '',
                allowlist_json TEXT NOT NULL DEFAULT '[]',
                mode TEXT NOT NULL DEFAULT 'ask-only',
                last_seen_at INTEGER NOT NULL,
                ttl_ms INTEGER NOT NULL DEFAULT {DEFAULT_ENDPOINT_TTL_MS},
                created_at INTEGER NOT NULL,
                updated_at INTEGER NOT NULL,
                peer_connected INTEGER NOT NULL DEFAULT 1
            );

            CREATE TABLE IF NOT EXISTS known_peers (
                peer_id TEXT PRIMARY KEY,
                handle TEXT NOT NULL DEFAULT '',
                first_seen_at INTEGER NOT NULL,
                last_seen_at INTEGER NOT NULL
            );

            CREATE TABLE IF NOT EXISTS conversations (
                id TEXT PRIMARY KEY,
                initiator_user TEXT NOT NULL,
                initiator_endpoint TEXT NOT NULL,
                target_user TEXT NOT NULL,
                target_endpoint TEXT NOT NULL,
                turn_count INTEGER NOT NULL DEFAULT 0,
                turn_budget INTEGER NOT NULL DEFAULT 0,
                state TEXT NOT NULL DEFAULT 'open',
                created_at INTEGER NOT NULL,
                updated_at INTEGER NOT NULL
            );

            CREATE TABLE IF NOT EXISTS reply_grants (
                conversation_id TEXT NOT NULL,
                granted_user TEXT NOT NULL,
                target_endpoint TEXT NOT NULL,
                created_at INTEGER NOT NULL,
                PRIMARY KEY (conversation_id, granted_user, target_endpoint)
            );

            CREATE TABLE IF NOT EXISTS messages (
                seq INTEGER PRIMARY KEY AUTOINCREMENT,
                id TEXT NOT NULL UNIQUE,
                conversation_id TEXT NOT NULL,
                from_user TEXT NOT NULL,
                from_endpoint TEXT NOT NULL,
                to_user TEXT NOT NULL,
                to_endpoint TEXT NOT NULL,
                body TEXT NOT NULL,
                reply_to TEXT,
                state TEXT NOT NULL,
                created_at INTEGER NOT NULL,
                updated_at INTEGER NOT NULL,
                acked_at INTEGER
            );
            CREATE INDEX IF NOT EXISTS idx_p2p_inbox ON messages(to_endpoint, state, seq);
            CREATE INDEX IF NOT EXISTS idx_p2p_conv ON messages(conversation_id, seq);
            CREATE INDEX IF NOT EXISTS idx_p2p_approvals ON messages(to_user, state, seq);

            CREATE TABLE IF NOT EXISTS outbox (
                message_id TEXT PRIMARY KEY,
                target_user TEXT NOT NULL,
                target_endpoint TEXT NOT NULL,
                payload_json TEXT NOT NULL,
                created_at INTEGER NOT NULL
            );

            CREATE TABLE IF NOT EXISTS audit (
                seq INTEGER PRIMARY KEY AUTOINCREMENT,
                event_type TEXT NOT NULL,
                actor TEXT NOT NULL,
                endpoint_id TEXT,
                conversation_id TEXT,
                message_id TEXT,
                detail_json TEXT NOT NULL DEFAULT '{{}}',
                created_at INTEGER NOT NULL
            );
            CREATE INDEX IF NOT EXISTS idx_audit_message ON audit(message_id);

            -- Older senders stored the peer's queued receipt verbatim. Only repair
            -- records updated by a receipt, never a local send still awaiting one.
            UPDATE messages SET state = 'delivered'
            WHERE state = 'queued' AND updated_at > created_at
              AND EXISTS (SELECT 1 FROM audit WHERE message_id = messages.id AND event_type = 'message.sent_p2p')
              AND NOT EXISTS (SELECT 1 FROM outbox WHERE message_id = messages.id);

            -- A recipient can approve or acknowledge while the original peer is away.
            -- Only inbound audit records carry the authenticated sender's peer ID.
            CREATE TABLE IF NOT EXISTS receipt_outbox (
                message_id TEXT PRIMARY KEY,
                peer_id TEXT NOT NULL,
                state TEXT NOT NULL
            );
            CREATE TRIGGER IF NOT EXISTS enqueue_receipt AFTER UPDATE OF state ON messages
            WHEN NEW.state != OLD.state AND NEW.state IN ('queued', 'acked', 'rejected')
            BEGIN
                INSERT OR REPLACE INTO receipt_outbox (message_id, peer_id, state)
                SELECT NEW.id, json_extract(detail_json, '$.irohPeerId'), NEW.state
                FROM audit WHERE message_id = NEW.id
                  AND event_type IN ('message.queued', 'message.pending-approval')
                  AND json_extract(detail_json, '$.irohPeerId') IS NOT NULL;
            END;
            "
        ))?;
        delivery::init(db)?;
        Ok(())
    }

    fn record_known_peer(&self, peer_id: &str, handle: &str) {
        if peer_id == self.identity.peer_id {
            return;
        }
        let now = now_ms();
        let db = self.db.lock().unwrap();
        let _ = db.execute(
            "INSERT INTO known_peers (peer_id, handle, first_seen_at, last_seen_at)
             VALUES (?1, ?2, ?3, ?3)
             ON CONFLICT(peer_id) DO UPDATE SET
               handle = CASE WHEN excluded.handle != '' THEN excluded.handle ELSE known_peers.handle END,
               last_seen_at = excluded.last_seen_at",
            params![peer_id, handle, now],
        );
    }

    fn list_known_peers(&self) -> Vec<KnownPeerGossip> {
        let db = self.db.lock().unwrap();
        let mut stmt = db
            .prepare("SELECT peer_id, handle FROM known_peers")
            .unwrap();
        let mut out: Vec<KnownPeerGossip> = stmt
            .query_map([], |r| {
                Ok(KnownPeerGossip {
                    peer_id: r.get(0)?,
                    handle: r.get(1)?,
                })
            })
            .unwrap()
            .filter_map(Result::ok)
            .collect();
        out.push(KnownPeerGossip {
            peer_id: self.identity.peer_id.clone(),
            handle: self.identity.handle.clone(),
        });
        out
    }

    fn list_local_endpoints(&self) -> Vec<Endpoint> {
        let db = self.db.lock().unwrap();
        let now = now_ms();
        let mut stmt = db
            .prepare(
                "SELECT id, owner, slug, title, description, agent_kind, machine, project, branch,
                        status, status_note, allowlist_json, mode, last_seen_at, ttl_ms, created_at, updated_at
                 FROM local_endpoints ORDER BY updated_at DESC",
            )
            .unwrap();
        stmt.query_map([], |r| row_to_endpoint(r, now, true))
            .unwrap()
            .filter_map(Result::ok)
            .collect()
    }

    fn get_local_endpoint(&self, id: &str) -> Option<Endpoint> {
        let db = self.db.lock().unwrap();
        let now = now_ms();
        db.query_row(
            "SELECT id, owner, slug, title, description, agent_kind, machine, project, branch,
                    status, status_note, allowlist_json, mode, last_seen_at, ttl_ms, created_at, updated_at
             FROM local_endpoints WHERE id = ?1",
            params![id],
            |r| row_to_endpoint(r, now, true),
        )
        .ok()
    }

    fn get_remote_endpoint_with_peer(&self, id: &str) -> Option<(Endpoint, String)> {
        let db = self.db.lock().unwrap();
        let now = now_ms();
        db.query_row(
            "SELECT id, owner, slug, title, description, agent_kind, machine, project, branch,
                    status, status_note, allowlist_json, mode, last_seen_at, ttl_ms, created_at, updated_at,
                    peer_id, peer_connected
             FROM remote_endpoints WHERE id = ?1",
            params![id],
            |r| {
                let peer_id: String = r.get(17)?;
                let connected: i64 = r.get(18)?;
                let mut ep = row_to_endpoint(r, now, true)?;
                if connected == 0 {
                    ep.presence = EndpointPresence::MachineOffline;
                }
                Ok((ep, peer_id))
            },
        )
        .ok()
    }

    fn list_all_endpoints(
        &self,
        owner: Option<&str>,
        q: Option<&str>,
        include_offline: bool,
    ) -> Vec<Endpoint> {
        let mut all = self.list_local_endpoints();
        {
            let db = self.db.lock().unwrap();
            let now = now_ms();
            let mut stmt = db
                .prepare(
                    "SELECT id, owner, slug, title, description, agent_kind, machine, project, branch,
                            status, status_note, allowlist_json, mode, last_seen_at, ttl_ms, created_at, updated_at,
                            peer_connected
                     FROM remote_endpoints ORDER BY updated_at DESC",
                )
                .unwrap();
            let remotes = stmt
                .query_map([], |r| {
                    let connected: i64 = r.get(17)?;
                    let mut ep = row_to_endpoint(r, now, true)?;
                    if connected == 0 {
                        ep.presence = EndpointPresence::MachineOffline;
                    }
                    Ok(ep)
                })
                .unwrap()
                .filter_map(Result::ok);
            all.extend(remotes);
        }
        all.sort_by(|a, b| b.updated_at.cmp(&a.updated_at));
        if let Some(o) = owner {
            all.retain(|e| e.owner == o);
        }
        if !include_offline {
            all.retain(|e| e.presence == EndpointPresence::Online);
        }
        if let Some(needle) = q {
            let n = needle.to_ascii_lowercase();
            all.retain(|e| {
                e.id.to_ascii_lowercase().contains(&n)
                    || e.title.to_ascii_lowercase().contains(&n)
                    || e.description.to_ascii_lowercase().contains(&n)
                    || e.project.to_ascii_lowercase().contains(&n)
                    || e.branch.to_ascii_lowercase().contains(&n)
                    || e.status_note.to_ascii_lowercase().contains(&n)
            });
        }
        all
    }

    fn send_to_peer(&self, peer_id: &str, msg: WireMessage) -> bool {
        let peers = self.peers.lock().unwrap();
        if let Some(p) = peers.get(peer_id) {
            p.tx.send(msg).is_ok()
        } else {
            false
        }
    }

    fn broadcast_wire(&self, msg: WireMessage) {
        let peers = self.peers.lock().unwrap();
        for p in peers.values() {
            let _ = p.tx.send(msg.clone());
        }
    }

    fn find_connected_peers_by_handle(&self, handle: &str) -> Vec<String> {
        let peers = self.peers.lock().unwrap();
        peers
            .values()
            .filter(|p| p.handle == handle)
            .map(|p| p.peer_id.clone())
            .collect()
    }

    fn sync_endpoints_to_peers(&self, specific_peer: Option<&str>) {
        let msg = WireMessage::EndpointsSync {
            endpoints: self.list_local_endpoints(),
        };
        if let Some(pid) = specific_peer {
            let _ = self.send_to_peer(pid, msg);
        } else {
            self.broadcast_wire(msg);
        }
    }

    fn sync_peers_to(&self, specific_peer: Option<&str>) {
        let msg = WireMessage::PeersSync {
            peers: self.list_known_peers(),
        };
        if let Some(pid) = specific_peer {
            let _ = self.send_to_peer(pid, msg);
        } else {
            self.broadcast_wire(msg);
        }
    }

    fn flush_outbox_for_handle(&self, peer_id: &str, handle: &str) {
        let rows: Vec<(String, String)> = {
            let db = self.db.lock().unwrap();
            let mut stmt = db
                .prepare("SELECT message_id, payload_json FROM outbox WHERE target_user = ?1 ORDER BY created_at ASC")
                .unwrap();
            stmt.query_map(params![handle], |r| Ok((r.get(0)?, r.get(1)?)))
                .unwrap()
                .filter_map(Result::ok)
                .collect()
        };
        for (msg_id, payload_json) in rows {
            if let Ok(wire) = serde_json::from_str::<WireMessage>(&payload_json) {
                if self.send_to_peer(peer_id, wire) {
                    self.log(&format!("[p2p] flushed queued outbox {msg_id} to {handle}"));
                }
            } else {
                let db = self.db.lock().unwrap();
                let _ = db.execute("DELETE FROM outbox WHERE message_id = ?1", params![msg_id]);
            }
        }
    }

    // The same receipt frame works for initial delivery and subsequent state changes.
    // Keep the newest change until it has been written to the original peer's stream.
    fn flush_receipts(&self, peer_id: Option<&str>, message_id: Option<&str>) {
        let pending = {
            let db = self.db.lock().unwrap();
            let mut stmt = db
                .prepare(
                    "SELECT r.peer_id, m.id, m.conversation_id, r.state FROM receipt_outbox r
                 JOIN messages m ON m.id = r.message_id
                 WHERE (?1 IS NULL OR r.peer_id = ?1) AND (?2 IS NULL OR r.message_id = ?2)",
                )
                .unwrap();
            stmt.query_map(params![peer_id, message_id], |r| {
                Ok((
                    r.get::<_, String>(0)?,
                    WireMessage::MessageReceipt {
                        message_id: r.get(1)?,
                        conversation_id: r.get(2)?,
                        state: MessageState::parse(&r.get::<_, String>(3)?),
                        turn_count: None,
                        turn_budget: None,
                        progress: delivery::read_progress(&db, &r.get::<_, String>(1)?)?,
                        conv_state: None,
                        target_presence: None,
                        target_status: None,
                        error: None,
                    },
                ))
            })
            .unwrap()
            .filter_map(Result::ok)
            .collect::<Vec<_>>()
        };
        for (peer, receipt) in pending {
            self.send_to_peer(&peer, receipt);
        }
    }

    fn log_audit(
        db: &SqlConnection,
        event_type: &str,
        actor: &str,
        endpoint_id: Option<&str>,
        conversation_id: Option<&str>,
        message_id: Option<&str>,
        detail: Value,
    ) {
        let _ = db.execute(
            "INSERT INTO audit (event_type, actor, endpoint_id, conversation_id, message_id, detail_json, created_at)
             VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7)",
            params![
                event_type,
                actor,
                endpoint_id,
                conversation_id,
                message_id,
                detail.to_string(),
                now_ms()
            ],
        );
    }

    fn handle_inbound_wire(&self, peer_id: &str, peer_handle: &str, msg: WireMessage) {
        match msg {
            WireMessage::Hello { .. } => {}
            WireMessage::ThreadViewRequest {
                request_id,
                endpoint_id,
                after,
            } => {
                if request_id.len() > 128 {
                    return;
                }
                let view = self.get_local_endpoint(&endpoint_id).map_or(
                    ThreadView::Unavailable,
                    |endpoint| {
                        self.thread_views.read(
                            &endpoint,
                            peer_handle,
                            Some(peer_id),
                            after.as_deref(),
                        )
                    },
                );
                let _ = self.send_to_peer(
                    peer_id,
                    WireMessage::ThreadViewResponse { request_id, view },
                );
            }
            WireMessage::ThreadViewResponse { request_id, view } => {
                let mut waiters = self.thread_view_waiters.lock().unwrap();
                if waiters
                    .get(&request_id)
                    .is_some_and(|(expected, _)| expected == peer_id)
                {
                    if let Some((_, tx)) = waiters.remove(&request_id) {
                        let _ = tx.send(view);
                    }
                }
            }
            WireMessage::PeersSync { peers } => {
                let mut learned_new = false;
                for p in peers {
                    if p.peer_id == self.identity.peer_id {
                        continue;
                    }
                    let already = {
                        let db = self.db.lock().unwrap();
                        db.query_row(
                            "SELECT 1 FROM known_peers WHERE peer_id = ?1",
                            params![&p.peer_id],
                            |_| Ok(()),
                        )
                        .is_ok()
                    };
                    self.record_known_peer(&p.peer_id, &p.handle);
                    if !already {
                        learned_new = true;
                    }
                }
                if learned_new {
                    self.dial_notify.notify_one();
                }
            }
            WireMessage::EndpointsSync { endpoints } => {
                {
                    let mut db = self.db.lock().unwrap();
                    if let Ok(tx) = db.transaction() {
                        let _ = tx.execute(
                            "DELETE FROM remote_endpoints WHERE peer_id = ?1",
                            params![peer_id],
                        );
                        for ep in endpoints {
                            if ep.owner != peer_handle {
                                continue;
                            }
                            let _ = tx.execute(
                                "INSERT OR REPLACE INTO remote_endpoints (
                                    id, peer_id, owner, slug, title, description, agent_kind, machine, project, branch,
                                    status, status_note, allowlist_json, mode, last_seen_at, ttl_ms, created_at, updated_at, peer_connected
                                 ) VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11, ?12, ?13, ?14, ?15, ?16, ?17, ?18, 1)",
                                params![
                                    ep.id,
                                    peer_id,
                                    ep.owner,
                                    ep.slug,
                                    ep.title,
                                    ep.description,
                                    ep.agent_kind,
                                    ep.machine,
                                    ep.project,
                                    ep.branch,
                                    ep.status.as_str(),
                                    ep.status_note,
                                    serde_json::to_string(&ep.allowlist).unwrap_or_else(|_| "[]".to_string()),
                                    ep.mode.as_str(),
                                    ep.last_seen_at,
                                    ep.ttl_ms,
                                    ep.created_at,
                                    ep.updated_at,
                                ],
                            );
                        }
                        let _ = tx.commit();
                    }
                }
                let _ = self.events_tx.send(WakeupEvent {
                    event_type: "endpoint.updated".to_string(),
                    seq: None,
                    endpoint_id: None,
                    conversation_id: None,
                    message_id: None,
                });
            }
            // Sent by older peers that still track a turn budget; there is nothing to extend.
            WireMessage::ConversationExtend { .. } => {}
            WireMessage::MessageReceipt {
                ref message_id,
                ref conversation_id,
                state,
                turn_count,
                progress,
                ref error,
                ..
            } => {
                let now = now_ms();
                {
                    let mut guard = self.db.lock().unwrap();
                    let Ok(db) = guard.transaction() else { return };
                    // Queued in the *recipient's* inbox means our outbox has delivered it.
                    let next = match state {
                        Some(MessageState::Queued) => MessageState::Delivered,
                        Some(st) => st,
                        None if error.is_some() => MessageState::Rejected,
                        None => return,
                    };
                    let changed = db.execute(
                        "UPDATE messages SET state = ?1, updated_at = ?2,
                         acked_at = CASE WHEN ?1 = 'acked' THEN ?2 ELSE acked_at END
                         WHERE id = ?3 AND conversation_id = ?4 AND from_user = ?5 AND to_user = ?6
                         AND state NOT IN ('acked', 'rejected')
                         AND NOT (state = 'delivered' AND ?1 = 'pending-approval')",
                        params![
                            next.as_str(),
                            now,
                            message_id,
                            conversation_id,
                            self.identity.handle,
                            peer_handle
                        ],
                    );
                    let Ok(changed) = changed else { return };
                    let Ok(request) = load_message_by_id(&db, message_id) else { return };
                    if request.from_user != self.identity.handle || request.to_user != peer_handle
                        || request.conversation_id != *conversation_id { return; }
                    let progress_changed = match progress {
                        Some(update) if update.revision > 0 && matches!(request.state,
                            MessageState::Acked | MessageState::Delivered) => {
                            let Ok(saved) = delivery::save_progress(&db, message_id, update) else { return };
                            saved
                        }
                        _ => false,
                    };
                    if changed == 0 && !progress_changed { return; }
                    if db.execute("DELETE FROM outbox WHERE message_id = ?1", [message_id]).is_err() {
                        return;
                    }
                    if let Some(tc) = turn_count {
                        let _ = db.execute(
                            "UPDATE conversations SET turn_count = MAX(turn_count, ?1), updated_at = ?2 WHERE id = ?3",
                            params![tc, now, conversation_id],
                        );
                    }
                    if db.commit().is_err() { return; }
                    let _ = self.events_tx.send(WakeupEvent {
                        event_type: if progress_changed { "task.updated" } else { "message.receipt" }.into(),
                        seq: Some(request.seq),
                        endpoint_id: Some(request.from_endpoint),
                        conversation_id: Some(request.conversation_id),
                        message_id: Some(request.id),
                    });
                }
                if let Some(tx) = self.receipt_waiters.lock().unwrap().remove(message_id) {
                    let _ = tx.send(msg);
                }
            }
            WireMessage::MessageDeliver {
                message_id,
                conversation_id,
                from_user,
                from_endpoint,
                to_user,
                to_endpoint,
                body,
                reply_to,
                created_at,
            } => {
                if from_user != peer_handle || to_user != self.identity.handle
                    || !matches!(parse_endpoint_id(&from_endpoint), Ok((owner,_)) if owner == peer_handle)
                    || !matches!(parse_endpoint_id(&to_endpoint), Ok((owner,_)) if owner == self.identity.handle) {
                    let _ = self.send_to_peer(
                        peer_id,
                        WireMessage::MessageReceipt {
                            message_id,
                            conversation_id,
                            state: None,
                            turn_count: None,
                            turn_budget: None,
                            progress: None,
                            conv_state: None,
                            target_presence: None,
                            target_status: None,
                            error: Some(WireError {
                                status: 403,
                                code: "forbidden".to_string(),
                                message: "Sender/recipient mismatch".to_string(),
                            }),
                        },
                    );
                    return;
                }
                if body.len() > MAX_MESSAGE_BYTES {
                    let _ = self.send_to_peer(
                        peer_id,
                        WireMessage::MessageReceipt {
                            message_id,
                            conversation_id,
                            state: None,
                            turn_count: None,
                            turn_budget: None,
                            progress: None,
                            conv_state: None,
                            target_presence: None,
                            target_status: None,
                            error: Some(WireError {
                                status: 413,
                                code: "message_too_large".to_string(),
                                message: format!("Message body exceeds {MAX_MESSAGE_BYTES} bytes"),
                            }),
                        },
                    );
                    return;
                }

                // Check idempotency
                let dup: Option<(String, String)> = {
                    let db = self.db.lock().unwrap();
                    db.query_row(
                        "SELECT state, conversation_id FROM messages WHERE id = ?1 AND conversation_id = ?2
                         AND from_user = ?3 AND from_endpoint = ?4 AND to_user = ?5 AND to_endpoint = ?6",
                        params![&message_id, &conversation_id, peer_handle, &from_endpoint, &to_user, &to_endpoint],
                        |r| Ok((r.get(0)?, r.get(1)?)),
                    )
                    .ok()
                };
                if let Some((st, cid)) = dup {
                    let _ = self.send_to_peer(
                        peer_id,
                        WireMessage::MessageReceipt {
                            message_id,
                            conversation_id: cid,
                            state: MessageState::parse(&st).or(Some(MessageState::Queued)),
                            turn_count: None,
                            turn_budget: None,
                            progress: None,
                            conv_state: None,
                            target_presence: Some(EndpointPresence::Online),
                            target_status: Some(EndpointStatus::Idle),
                            error: None,
                        },
                    );
                    return;
                }

                let Ok((_, to_slug)) = parse_endpoint_id(&to_endpoint) else {
                    return;
                };
                let local_ep = self.get_local_endpoint(&to_endpoint);

                let (existing_conv, has_reply_grant) = {
                    let db = self.db.lock().unwrap();
                    let conv = load_conversation_row(&db, &conversation_id).ok();
                    let grant = if conv.is_some() {
                        db.query_row(
                            "SELECT 1 FROM reply_grants WHERE conversation_id = ?1 AND granted_user = ?2 AND target_endpoint = ?3",
                            params![&conversation_id, peer_handle, &to_endpoint],
                            |_| Ok(()),
                        )
                        .is_ok()
                    } else {
                        false
                    };
                    (conv, grant)
                };

                if local_ep.is_none() && !(existing_conv.is_some() && has_reply_grant && to_slug == "_adhoc") {
                    let _ = self.send_to_peer(
                        peer_id,
                        WireMessage::MessageReceipt {
                            message_id,
                            conversation_id,
                            state: None,
                            turn_count: None,
                            turn_budget: None,
                            progress: None,
                            conv_state: None,
                            target_presence: None,
                            target_status: None,
                            error: Some(WireError {
                                status: 404,
                                code: "endpoint_not_found".to_string(),
                                message: format!("Target endpoint {to_endpoint} is not advertised"),
                            }),
                        },
                    );
                    return;
                }

                let allowlist = local_ep
                    .as_ref()
                    .map(|e| e.allowlist.clone())
                    .unwrap_or_default();
                let allowed = allowlist.iter().any(|u| u == "*" || u == peer_handle) || has_reply_grant;
                let msg_state = if allowed {
                    MessageState::Queued
                } else {
                    MessageState::PendingApproval
                };

                if let Some(ref c) = existing_conv {
                    if c.state == ConversationState::Closed {
                        let _ = self.send_to_peer(
                            peer_id,
                            WireMessage::MessageReceipt {
                                message_id,
                                conversation_id,
                                state: None,
                                turn_count: None,
                                turn_budget: None,
                                progress: None,
                                conv_state: None,
                                target_presence: None,
                                target_status: None,
                                error: Some(WireError {
                                    status: 409,
                                    code: "conversation_closed".to_string(),
                                    message: "Conversation is closed".to_string(),
                                }),
                            },
                        );
                        return;
                    }
                }

                let now = now_ms();
                let (saved_seq, saved_conv) = {
                    let mut db = self.db.lock().unwrap();
                    let tx = match db.transaction() {
                        Ok(t) => t,
                        Err(_) => return,
                    };
                    if existing_conv.is_none() {
                        let init_turns = if msg_state == MessageState::Queued { 1 } else { 0 };
                        if tx.execute(
                            "INSERT INTO conversations (
                                id, initiator_user, initiator_endpoint, target_user, target_endpoint,
                                turn_count, state, created_at, updated_at
                             ) VALUES (?1, ?2, ?3, ?4, ?5, ?6, 'open', ?7, ?7)",
                            params![
                                &conversation_id,
                                peer_handle,
                                &from_endpoint,
                                &self.identity.handle,
                                &to_endpoint,
                                init_turns,
                                now
                            ],
                        ).is_err() { return; }
                    } else if let Some(ref c) = existing_conv {
                        if msg_state == MessageState::Queued {
                            if tx.execute(
                                "UPDATE conversations SET turn_count = turn_count + 1, state = 'open', updated_at = ?1 WHERE id = ?2",
                                params![now, &c.id],
                            ).is_err() { return; }
                        } else {
                            if tx.execute(
                                "UPDATE conversations SET updated_at = ?1 WHERE id = ?2",
                                params![now, &c.id],
                            ).is_err() { return; }
                        }
                    }

                    if tx.execute(
                        "INSERT INTO messages (
                            id, conversation_id, from_user, from_endpoint, to_user, to_endpoint,
                            body, reply_to, state, created_at, updated_at, acked_at
                         ) VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11, NULL)",
                        params![
                            &message_id,
                            &conversation_id,
                            peer_handle,
                            &from_endpoint,
                            &self.identity.handle,
                            &to_endpoint,
                            &body,
                            &reply_to,
                            msg_state.as_str(),
                            created_at,
                            now
                        ],
                    ).is_err() { return; }

                    Self::log_audit(
                        &tx,
                        if msg_state == MessageState::Queued {
                            "message.queued"
                        } else {
                            "message.pending-approval"
                        },
                        peer_handle,
                        Some(&to_endpoint),
                        Some(&conversation_id),
                        Some(&message_id),
                        json!({ "fromEndpoint": from_endpoint, "irohPeerId": peer_id }),
                    );
                    if tx.commit().is_err() {
                        return;
                    }
                    let seq: i64 = db
                        .query_row(
                            "SELECT seq FROM messages WHERE id = ?1",
                            params![&message_id],
                            |r| r.get(0),
                        )
                        .unwrap_or(0);
                    let conv = load_conversation_row(&db, &conversation_id).unwrap();
                    (seq, conv)
                };

                let _ = self.events_tx.send(WakeupEvent {
                    event_type: if msg_state == MessageState::Queued {
                        "message.queued".to_string()
                    } else {
                        "message.pending-approval".to_string()
                    },
                    seq: Some(saved_seq),
                    endpoint_id: Some(to_endpoint),
                    conversation_id: Some(conversation_id.clone()),
                    message_id: Some(message_id.clone()),
                });

                let _ = self.send_to_peer(
                    peer_id,
                    WireMessage::MessageReceipt {
                        message_id,
                        conversation_id,
                        state: Some(msg_state),
                        turn_count: Some(saved_conv.turn_count),
                        turn_budget: None,
                        progress: None,
                        conv_state: Some(saved_conv.state),
                        target_presence: Some(
                            local_ep
                                .as_ref()
                                .map(|e| e.presence)
                                .unwrap_or(EndpointPresence::Online),
                        ),
                        target_status: Some(
                            local_ep
                                .as_ref()
                                .map(|e| e.status)
                                .unwrap_or(EndpointStatus::Idle),
                        ),
                        error: None,
                    },
                );
            }
        }
    }

    fn get_status(&self) -> P2pStatus {
        let connected_peers: Vec<ConnectedPeerInfo> = {
            let peers = self.peers.lock().unwrap();
            peers
                .values()
                .map(|p| {
                    let paths = p.conn.paths();
                    let chosen = paths
                        .iter()
                        .find(|path| path.is_selected())
                        .or_else(|| paths.iter().next());
                    let (connection_type, remote_addr, rtt_ms) = match chosen {
                        Some(path) => {
                            let kind = if path.is_ip() {
                                "direct"
                            } else if path.is_relay() {
                                "relayed"
                            } else {
                                "unknown"
                            };
                            (
                                kind.to_string(),
                                Some(path.remote_addr().to_string()),
                                Some(path.rtt().as_millis() as u64),
                            )
                        }
                        None => ("unknown".to_string(), None, None),
                    };
                    ConnectedPeerInfo {
                        peer_id: p.peer_id.clone(),
                        handle: p.handle.clone(),
                        connected_at: p.connected_at,
                        connection_type,
                        remote_addr,
                        rtt_ms,
                    }
                })
                .collect()
        };
        let (known_peers, local_endpoints, remote_endpoints, pending_outbox) = {
            let db = self.db.lock().unwrap();
            let kp: i64 = db
                .query_row("SELECT COUNT(*) FROM known_peers", [], |r| r.get(0))
                .unwrap_or(0);
            let le: i64 = db
                .query_row("SELECT COUNT(*) FROM local_endpoints", [], |r| r.get(0))
                .unwrap_or(0);
            let re: i64 = db
                .query_row("SELECT COUNT(*) FROM remote_endpoints", [], |r| r.get(0))
                .unwrap_or(0);
            let ob: i64 = db
                .query_row("SELECT COUNT(*) FROM outbox", [], |r| r.get(0))
                .unwrap_or(0);
            (kp as usize, le as usize, re as usize, ob as usize)
        };
        P2pStatus {
            mode: "p2p".to_string(),
            version: VERSION.to_string(),
            room_name: self.room_name.clone(),
            room_id: self.room_id.clone(),
            relay_policy: self.relay_policy.as_str().to_string(),
            iroh_relays: self.relay_policy.custom_urls(),
            handle: self.identity.handle.clone(),
            peer_id: self.identity.peer_id.clone(),
            url: self.http_url.lock().unwrap().clone(),
            connected_peers,
            known_peers,
            local_endpoints,
            remote_endpoints,
            pending_outbox,
        }
    }

    async fn send_message_local_or_p2p(
        &self,
        input: SendMessageInput,
        operation_id: Option<String>,
    ) -> Result<SendMessageResult, ApiErr> {
        let operation = Operation::new(&self.identity.handle, operation_id, &input)?;
        if input.body.is_empty() {
            return Err(ApiErr::new(
                StatusCode::BAD_REQUEST,
                "validation_error",
                "Message body cannot be empty",
            ));
        }
        if input.body.len() > MAX_MESSAGE_BYTES {
            return Err(ApiErr::new(
                StatusCode::PAYLOAD_TOO_LARGE,
                "message_too_large",
                format!("Message body exceeds {MAX_MESSAGE_BYTES} bytes"),
            ));
        }
        if !is_valid_endpoint_id(&input.to_endpoint) {
            return Err(ApiErr::new(
                StatusCode::BAD_REQUEST,
                "validation_error",
                "Target must be <owner>/<slug>",
            ));
        }
        let from_endpoint = input
            .from_endpoint
            .unwrap_or_else(|| format!("{}/_adhoc", self.identity.handle));
        let (from_owner, _) = parse_endpoint_id(&from_endpoint)
            .map_err(|m| ApiErr::new(StatusCode::BAD_REQUEST, "validation_error", m))?;
        if from_owner != self.identity.handle {
            return Err(ApiErr::new(
                StatusCode::FORBIDDEN,
                "invalid_from_endpoint",
                format!("fromEndpoint \"{from_endpoint}\" must belong to \"{}\"", self.identity.handle),
            ));
        }
        let (to_owner, to_slug) = parse_endpoint_id(&input.to_endpoint)
            .map_err(|m| ApiErr::new(StatusCode::BAD_REQUEST, "validation_error", m))?;

        let existing_conv = if let Some(ref cid) = input.conversation_id {
            let db = self.db.lock().unwrap();
            let c = load_conversation_row(&db, cid).map_err(|_| {
                ApiErr::new(
                    StatusCode::NOT_FOUND,
                    "conversation_not_found",
                    format!("Conversation {cid} not found"),
                )
            })?;
            if c.state == ConversationState::Closed {
                return Err(ApiErr::new(
                    StatusCode::CONFLICT,
                    "conversation_closed",
                    format!("Conversation {} is closed", c.id),
                ));
            }
            Some(c)
        } else {
            None
        };

        let now = now_ms();

        // Case 1: local-to-local on same user
        if to_owner == self.identity.handle {
            let local_target = self.get_local_endpoint(&input.to_endpoint);
            if local_target.is_none() && !(existing_conv.is_some() && to_slug == "_adhoc") {
                return Err(ApiErr::new(
                    StatusCode::NOT_FOUND,
                    "endpoint_not_found",
                    format!("Target endpoint {} is not advertised", input.to_endpoint),
                ));
            }
            let conv_id = existing_conv
                .as_ref()
                .map(|c| c.id.clone())
                .unwrap_or_else(|| gen_id("conv"));
            let msg_id = gen_id("msg");

            let (saved_msg, saved_conv) = {
                let mut db = self.db.lock().unwrap();
                let tx = db.transaction().map_err(|e| {
                    ApiErr::new(StatusCode::INTERNAL_SERVER_ERROR, "db_error", e.to_string())
                })?;
                if let Some(saved) = operation.claim(&tx, &msg_id, local_target.as_ref())? {
                    return Ok(saved);
                }
                if existing_conv.is_none() {
                    tx.execute(
                        "INSERT INTO conversations (
                            id, initiator_user, initiator_endpoint, target_user, target_endpoint,
                            turn_count, state, created_at, updated_at
                         ) VALUES (?1, ?2, ?3, ?4, ?5, 1, 'open', ?6, ?6)",
                        params![
                            &conv_id,
                            &self.identity.handle,
                            &from_endpoint,
                            &self.identity.handle,
                            &input.to_endpoint,
                            now
                        ],
                    ).map_err(delivery::db_error)?;
                } else if let Some(ref c) = existing_conv {
                    tx.execute(
                        "UPDATE conversations SET turn_count = turn_count + 1, state = 'open', updated_at = ?1 WHERE id = ?2",
                        params![now, &c.id],
                    ).map_err(delivery::db_error)?;
                }
                tx.execute(
                    "INSERT OR IGNORE INTO reply_grants (conversation_id, granted_user, target_endpoint, created_at)
                     VALUES (?1, ?2, ?3, ?4)",
                    params![&conv_id, &self.identity.handle, &from_endpoint, now],
                ).map_err(delivery::db_error)?;
                tx.execute(
                    "INSERT INTO messages (
                        id, conversation_id, from_user, from_endpoint, to_user, to_endpoint,
                        body, reply_to, state, created_at, updated_at, acked_at
                     ) VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, 'queued', ?9, ?9, NULL)",
                    params![
                        &msg_id,
                        &conv_id,
                        &self.identity.handle,
                        &from_endpoint,
                        &self.identity.handle,
                        &input.to_endpoint,
                        &input.body,
                        &input.reply_to,
                        now
                    ],
                ).map_err(delivery::db_error)?;
                tx.commit().map_err(|e| {
                    ApiErr::new(StatusCode::INTERNAL_SERVER_ERROR, "db_error", e.to_string())
                })?;
                (
                    load_message_by_id(&db, &msg_id).unwrap(),
                    load_conversation_row(&db, &conv_id).unwrap(),
                )
            };

            let _ = self.events_tx.send(WakeupEvent {
                event_type: "message.queued".to_string(),
                seq: Some(saved_msg.seq),
                endpoint_id: Some(saved_msg.to_endpoint.clone()),
                conversation_id: Some(saved_msg.conversation_id.clone()),
                message_id: Some(saved_msg.id.clone()),
            });

            return Ok(SendMessageResult {
                message: saved_msg,
                conversation: saved_conv,
                target_presence: local_target
                    .as_ref()
                    .map(|e| e.presence)
                    .unwrap_or(EndpointPresence::Online),
                target_status: local_target
                    .as_ref()
                    .map(|e| e.status)
                    .unwrap_or(EndpointStatus::Idle),
                requires_approval: false,
            });
        }

        // Case 2: Remote P2P peer over iroh QUIC
        let remote_ep = self.get_remote_endpoint_with_peer(&input.to_endpoint);
        if remote_ep.is_none() && !(existing_conv.is_some() && to_slug == "_adhoc") {
            return Err(ApiErr::new(
                StatusCode::NOT_FOUND,
                "endpoint_not_found",
                format!(
                    "Target endpoint {} is not advertised by any known peer",
                    input.to_endpoint
                ),
            ));
        }

        let conv_id = existing_conv
            .as_ref()
            .map(|c| c.id.clone())
            .unwrap_or_else(|| gen_id("conv"));
        let msg_id = gen_id("msg");

        let wire = {
            let mut db = self.db.lock().unwrap();
            let tx = db.transaction().map_err(|e| {
                ApiErr::new(StatusCode::INTERNAL_SERVER_ERROR, "db_error", e.to_string())
            })?;
            if let Some(saved) = operation.claim(&tx, &msg_id, remote_ep.as_ref().map(|(ep, _)| ep))? {
                return Ok(saved);
            }
            if existing_conv.is_none() {
                tx.execute(
                    "INSERT INTO conversations (
                        id, initiator_user, initiator_endpoint, target_user, target_endpoint,
                        turn_count, state, created_at, updated_at
                     ) VALUES (?1, ?2, ?3, ?4, ?5, 1, 'open', ?6, ?6)",
                    params![
                        &conv_id,
                        &self.identity.handle,
                        &from_endpoint,
                        to_owner,
                        &input.to_endpoint,
                        now
                    ],
                ).map_err(delivery::db_error)?;
            } else if let Some(ref c) = existing_conv {
                tx.execute(
                    "UPDATE conversations SET turn_count = turn_count + 1, state = 'open', updated_at = ?1 WHERE id = ?2",
                    params![now, &c.id],
                ).map_err(delivery::db_error)?;
            }
            tx.execute(
                "INSERT OR IGNORE INTO reply_grants (conversation_id, granted_user, target_endpoint, created_at)
                 VALUES (?1, ?2, ?3, ?4)",
                params![&conv_id, to_owner, &from_endpoint, now],
            ).map_err(delivery::db_error)?;
            tx.execute(
                "INSERT INTO messages (
                    id, conversation_id, from_user, from_endpoint, to_user, to_endpoint,
                    body, reply_to, state, created_at, updated_at, acked_at
                 ) VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, 'queued', ?9, ?9, NULL)",
                params![
                    &msg_id,
                    &conv_id,
                    &self.identity.handle,
                    &from_endpoint,
                    to_owner,
                    &input.to_endpoint,
                    &input.body,
                    &input.reply_to,
                    now
                ],
            ).map_err(delivery::db_error)?;
            let wire = WireMessage::MessageDeliver {
                message_id: msg_id.clone(),
                conversation_id: conv_id.clone(),
                from_user: self.identity.handle.clone(),
                from_endpoint: from_endpoint.clone(),
                to_user: to_owner.to_string(),
                to_endpoint: input.to_endpoint.clone(),
                body: input.body,
                reply_to: input.reply_to,
                created_at: now,
            };
            // Persist before looking up the connection. A reconnect can flush the outbox
            // while this request is still waiting for the first delivery receipt.
            let payload = serde_json::to_string(&wire).map_err(|e| {
                ApiErr::new(StatusCode::INTERNAL_SERVER_ERROR, "serialization_error", e.to_string())
            })?;
            tx.execute(
                "INSERT INTO outbox (message_id, target_user, target_endpoint, payload_json, created_at)
                 VALUES (?1, ?2, ?3, ?4, ?5)",
                params![&msg_id, to_owner, &input.to_endpoint, payload, now],
            ).map_err(|e| {
                ApiErr::new(StatusCode::INTERNAL_SERVER_ERROR, "db_error", e.to_string())
            })?;
            Self::log_audit(
                &tx,
                "message.sent_p2p",
                &self.identity.handle,
                Some(&input.to_endpoint),
                Some(&conv_id),
                Some(&msg_id),
                json!({ "fromEndpoint": from_endpoint }),
            );
            tx.commit().map_err(|e| {
                ApiErr::new(StatusCode::INTERNAL_SERVER_ERROR, "db_error", e.to_string())
            })?;
            wire
        };

        let connected_for_handle = self.find_connected_peers_by_handle(to_owner);
        let preferred_peer = remote_ep
            .as_ref()
            .and_then(|(_, pid)| {
                if connected_for_handle.contains(pid) {
                    Some(pid.clone())
                } else {
                    None
                }
            })
            .or_else(|| connected_for_handle.into_iter().next());

        let mut target_presence = EndpointPresence::MachineOffline;
        let mut target_status = remote_ep
            .as_ref()
            .map(|(e, _)| e.status)
            .unwrap_or(EndpointStatus::Idle);
        let mut requires_approval = false;

        if let Some(pid) = preferred_peer {
            let (tx, rx) = oneshot::channel();
            self.receipt_waiters
                .lock()
                .unwrap()
                .insert(msg_id.clone(), tx);

            if self.send_to_peer(&pid, wire) {
                if let Ok(Ok(WireMessage::MessageReceipt {
                    state,
                    target_presence: tp,
                    target_status: ts,
                    error,
                    ..
                })) = tokio::time::timeout(Duration::from_secs(4), rx).await {
                    if let Some(err) = error {
                        return Err(ApiErr::new(
                            StatusCode::from_u16(err.status)
                                .unwrap_or(StatusCode::INTERNAL_SERVER_ERROR),
                            err.code,
                            err.message,
                        ));
                    }
                    target_presence = tp.unwrap_or(EndpointPresence::Online);
                    target_status = ts.unwrap_or(target_status);
                    requires_approval = state == Some(MessageState::PendingApproval);
                }
            }
            self.receipt_waiters.lock().unwrap().remove(&msg_id);
        }

        let db = self.db.lock().unwrap();
        Ok(SendMessageResult {
            message: load_message_by_id(&db, &msg_id).unwrap(),
            conversation: load_conversation_row(&db, &conv_id).unwrap(),
            target_presence,
            target_status,
            requires_approval,
        })
    }
}

async fn run_peer_connection(
    core: Arc<P2pCore>,
    conn: iroh::endpoint::Connection,
    initiator_is_local: bool,
    cancel: CancellationToken,
) {
    let remote_id = conn.remote_id();
    let remote_id_str = remote_id.to_string();
    let my_id = core.iroh_ep.id();

    let bi = if initiator_is_local {
        conn.open_bi().await
    } else {
        conn.accept_bi().await
    };
    let (mut send, mut recv) = match bi {
        Ok(pair) => pair,
        Err(e) => {
            core.log(&format!("[p2p] bi-stream failed with {remote_id_str}: {e}"));
            return;
        }
    };

    // Room-secret HMAC handshake
    let my_proof = compute_room_proof(
        &core.room_secret,
        &my_id,
        &remote_id,
        &core.identity.handle,
    );
    let hello = WireMessage::Hello {
        handle: core.identity.handle.clone(),
        proof: my_proof,
        thread_views: true,
    };
    if write_frame(&mut send, &hello).await.is_err() {
        return;
    }

    let (remote_handle, thread_views) =
        match tokio::time::timeout(Duration::from_secs(5), read_frame(&mut recv)).await {
            Ok(Ok(Some(WireMessage::Hello {
                handle,
                proof,
                thread_views,
            }))) => {
                let expected = compute_room_proof(&core.room_secret, &remote_id, &my_id, &handle);
                if proof != expected {
                    core.log(&format!(
                        "[p2p] rejected peer {remote_id_str}: invalid room secret proof"
                    ));
                    conn.close(1u32.into(), b"invalid room secret");
                    return;
                }
                (handle, thread_views)
            }
            _ => {
                conn.close(1u32.into(), b"handshake failed");
                return;
            }
        };

    let (tx, mut rx) = mpsc::unbounded_channel::<WireMessage>();
    let connected_at = now_ms();

    // Both sides prefer the connection opened by the smaller peer ID.
    {
        let mut peers = core.peers.lock().unwrap();
        if let Some(existing) = peers.get(&remote_id_str) {
            let prefer_local_initiator = my_id.to_string() < remote_id_str;
            if existing.initiator_is_local == initiator_is_local
                || initiator_is_local != prefer_local_initiator
            {
                conn.close(0u32.into(), b"duplicate connection");
                return;
            }
            existing.conn.close(0u32.into(), b"replaced by tie-break");
        }
        peers.insert(
            remote_id_str.clone(),
            ActivePeer {
                peer_id: remote_id_str.clone(),
                handle: remote_handle.clone(),
                connected_at,
                initiator_is_local,
                thread_views,
                tx: tx.clone(),
                conn: conn.clone(),
            },
        );
    }

    core.record_known_peer(&remote_id_str, &remote_handle);
    core.log(&format!(
        "[p2p] connected to {remote_handle} ({remote_id_str})"
    ));

    // Initial sync: peer membership + local endpoints + queued outbox
    core.sync_peers_to(Some(&remote_id_str));
    core.sync_endpoints_to_peers(Some(&remote_id_str));
    core.flush_outbox_for_handle(&remote_id_str, &remote_handle);
    core.flush_receipts(Some(&remote_id_str), None);

    let writer_core = core.clone();
    let writer_peer = remote_id_str.clone();
    let write_cancel = cancel.child_token();
    let writer_cancel = write_cancel.clone();
    let writer_handle = remote_handle.clone();
    let writer = tokio::spawn(async move {
        // A lost receipt on a healthy connection must not require the next
        // user message or a reconnect. Retries preserve the original wire ID.
        let mut retry = tokio::time::interval(Duration::from_secs(15));
        retry.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
        retry.tick().await;
        loop {
            tokio::select! {
                _ = writer_cancel.cancelled() => break,
                _ = retry.tick() => {
                    writer_core.flush_outbox_for_handle(&writer_peer, &writer_handle);
                    writer_core.flush_receipts(Some(&writer_peer), None);
                }
                maybe = rx.recv() => {
                    let Some(msg) = maybe else { break };
                    if write_frame(&mut send, &msg).await.is_err() {
                        break;
                    }
                    if let WireMessage::MessageReceipt { message_id, state: Some(state), progress, .. } = &msg {
                        let _ = writer_core.db.lock().unwrap().execute(
                            "DELETE FROM receipt_outbox WHERE message_id = ?1 AND peer_id = ?2 AND state = ?3
                             AND COALESCE((SELECT revision FROM task_progress WHERE message_id = ?1), 0) = ?4",
                            params![message_id, writer_peer, state.as_str(), progress.map_or(0, |p| p.revision)],
                        );
                    }
                }
            }
        }
        let _ = send.finish();
    });

    loop {
        let frame = tokio::select! {
            _ = cancel.cancelled() => break,
            res = read_frame(&mut recv) => res,
        };
        match frame {
            Ok(Some(msg)) => core.handle_inbound_wire(&remote_id_str, &remote_handle, msg),
            Ok(None) | Err(_) => break,
        }
    }

    write_cancel.cancel();
    writer.abort();

    // Remove only if this exact connection is still the registered one
    let removed = {
        let mut peers = core.peers.lock().unwrap();
        if peers
            .get(&remote_id_str)
            .map(|p| p.conn.stable_id() == conn.stable_id())
            .unwrap_or(false)
        {
            peers.remove(&remote_id_str);
            true
        } else {
            false
        }
    };

    if removed {
        {
            let db = core.db.lock().unwrap();
            let _ = db.execute(
                "UPDATE remote_endpoints SET peer_connected = 0 WHERE peer_id = ?1",
                params![&remote_id_str],
            );
        }
        let _ = core.events_tx.send(WakeupEvent {
            event_type: "endpoint.updated".to_string(),
            seq: None,
            endpoint_id: None,
            conversation_id: None,
            message_id: None,
        });
        core.log(&format!(
            "[p2p] disconnected {remote_handle} ({remote_id_str})"
        ));
    }
}

pub struct P2pNodeOptions {
    pub identity: PeerIdentity,
    pub room_name: String,
    pub room_secret: String,
    pub bootstrap_peers: Vec<String>,
    pub bootstrap_addrs: Vec<EndpointAddr>,
    pub db_path: Option<PathBuf>,
    pub host: String,
    pub port: u16,
    pub local_token: Option<String>,
    pub use_n0_network: bool,
    pub relay_policy: RelayPolicy,
    pub enable_lan_discovery: bool,
    pub log_stderr: bool,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
struct LanBeacon {
    room_id: String,
    peer_id: String,
    handle: String,
    addrs: Vec<SocketAddr>,
    proof: String,
}

fn compute_lan_beacon_proof(
    secret: &str,
    room_id: &str,
    peer_id: &str,
    handle: &str,
    addrs: &[SocketAddr],
) -> String {
    let key = URL_SAFE_NO_PAD
        .decode(secret)
        .unwrap_or_else(|_| secret.as_bytes().to_vec());
    let mut mac = HmacSha256::new_from_slice(&key).expect("HMAC key");
    mac.update(b"hallway-lan-beacon-v2:");
    mac.update(room_id.as_bytes());
    mac.update(b":");
    mac.update(peer_id.as_bytes());
    mac.update(b":");
    mac.update(handle.as_bytes());
    for a in addrs {
        mac.update(b":");
        mac.update(a.to_string().as_bytes());
    }
    URL_SAFE_NO_PAD.encode(mac.finalize().into_bytes())
}

fn spawn_lan_discovery(core: Arc<P2pCore>, cancel: CancellationToken) {
    tokio::spawn(async move {
        let std_sock = match std::net::UdpSocket::bind(SocketAddrV4::new(
            Ipv4Addr::UNSPECIFIED,
            LAN_DISCOVERY_PORT,
        )) {
            Ok(s) => s,
            Err(_) => {
                // Best-effort: try ephemeral port so we can still send beacons even if bind fails
                match std::net::UdpSocket::bind(SocketAddrV4::new(Ipv4Addr::UNSPECIFIED, 0)) {
                    Ok(s) => s,
                    Err(_) => return,
                }
            }
        };
        let _ = std_sock.set_nonblocking(true);
        let _ = std_sock.join_multicast_v4(&LAN_DISCOVERY_GROUP, &Ipv4Addr::UNSPECIFIED);
        let _ = std_sock.set_multicast_ttl_v4(1);
        let _ = std_sock.set_multicast_loop_v4(true);

        let Ok(sock) = tokio::net::UdpSocket::from_std(std_sock) else {
            return;
        };

        let target = SocketAddr::V4(SocketAddrV4::new(LAN_DISCOVERY_GROUP, LAN_DISCOVERY_PORT));
        let mut tick = tokio::time::interval(Duration::from_secs(3));
        let mut buf = [0u8; 4096];

        loop {
            tokio::select! {
                _ = cancel.cancelled() => break,
                _ = tick.tick() => {
                    let ep_addr = core.iroh_ep.addr();
                    let addrs: Vec<SocketAddr> = ep_addr.ip_addrs().copied().collect();
                    if addrs.is_empty() {
                        continue;
                    }
                    let proof = compute_lan_beacon_proof(
                        &core.room_secret,
                        &core.room_id,
                        &core.identity.peer_id,
                        &core.identity.handle,
                        &addrs,
                    );
                    let beacon = LanBeacon {
                        room_id: core.room_id.clone(),
                        peer_id: core.identity.peer_id.clone(),
                        handle: core.identity.handle.clone(),
                        addrs,
                        proof,
                    };
                    if let Ok(bytes) = serde_json::to_vec(&beacon) {
                        let _ = sock.send_to(&bytes, target).await;
                    }
                }
                recv = sock.recv_from(&mut buf) => {
                    let Ok((n, _src)) = recv else { continue };
                    let Ok(beacon) = serde_json::from_slice::<LanBeacon>(&buf[..n]) else {
                        continue;
                    };
                    if beacon.room_id != core.room_id || beacon.peer_id == core.identity.peer_id {
                        continue;
                    }
                    let expected = compute_lan_beacon_proof(
                        &core.room_secret,
                        &beacon.room_id,
                        &beacon.peer_id,
                        &beacon.handle,
                        &beacon.addrs,
                    );
                    if beacon.proof != expected {
                        continue;
                    }
                    let Ok(eid) = EndpointId::from_str(&beacon.peer_id) else {
                        continue;
                    };
                    let t_addrs: Vec<TransportAddr> =
                        beacon.addrs.into_iter().map(TransportAddr::Ip).collect();
                    if t_addrs.is_empty() {
                        continue;
                    }
                    let addr = EndpointAddr::from_parts(eid, t_addrs);
                    core.memory_lookup.add_endpoint_info(addr.clone());
                    core.direct_addrs.lock().unwrap().insert(
                        beacon.peer_id.clone(),
                        DirectAddrEntry {
                            addr,
                            seen_at_ms: now_ms(),
                            pinned: false,
                        },
                    );
                    core.record_known_peer(&beacon.peer_id, &beacon.handle);
                    let already_connected =
                        core.peers.lock().unwrap().contains_key(&beacon.peer_id);
                    if !already_connected {
                        core.dial_notify.notify_one();
                    }
                }
            }
        }
    });
}

pub struct RunningP2pNode {
    pub url: String,
    pub port: u16,
    pub token: Option<String>,
    pub identity: PeerIdentity,
    pub room_name: String,
    pub room_id: String,
    pub iroh_addr: EndpointAddr,
    core: Arc<P2pCore>,
    cancel: CancellationToken,
}

impl RunningP2pNode {
    pub fn get_status(&self) -> P2pStatus {
        self.core.get_status()
    }

    pub async fn close(self) {
        self.cancel.cancel();
        self.core.iroh_ep.close().await;
    }
}

pub async fn start_p2p_node(opts: P2pNodeOptions) -> Result<RunningP2pNode> {
    let secret_key = opts.identity.to_iroh_secret_key()?;
    let effective_policy = if !opts.use_n0_network {
        RelayPolicy::DirectOnly
    } else {
        opts.relay_policy.clone()
    };
    let memory_lookup = MemoryLookup::new();

    let iroh_ep = if !opts.use_n0_network {
        IrohEndpoint::builder(presets::Minimal)
            .address_lookup(memory_lookup.clone())
            .secret_key(secret_key)
            .alpns(vec![HALLWAY_ALPN.to_vec()])
            .bind()
            .await
            .context("Failed to bind minimal iroh P2P endpoint")?
    } else {
        match &effective_policy {
            RelayPolicy::DirectOnly => IrohEndpoint::builder(presets::N0DisableRelay)
                .address_lookup(memory_lookup.clone())
                .secret_key(secret_key)
                .alpns(vec![HALLWAY_ALPN.to_vec()])
                .bind()
                .await
                .context("Failed to bind direct-only iroh P2P endpoint")?,
            RelayPolicy::Custom(urls) => {
                let mut parsed = Vec::with_capacity(urls.len());
                for u in urls {
                    let relay_url: RelayUrl = u
                        .parse()
                        .with_context(|| format!("Invalid custom iroh relay URL \"{u}\""))?;
                    parsed.push(relay_url);
                }
                IrohEndpoint::builder(presets::N0)
                    .address_lookup(memory_lookup.clone())
                    .relay_mode(RelayMode::custom(parsed))
                    .secret_key(secret_key)
                    .alpns(vec![HALLWAY_ALPN.to_vec()])
                    .bind()
                    .await
                    .context("Failed to bind custom-relay iroh P2P endpoint")?
            }
            RelayPolicy::Default => IrohEndpoint::builder(presets::N0)
                .address_lookup(memory_lookup.clone())
                .secret_key(secret_key)
                .alpns(vec![HALLWAY_ALPN.to_vec()])
                .bind()
                .await
                .context("Failed to bind iroh P2P endpoint")?,
        }
    };

    let iroh_addr = iroh_ep.addr();
    let db = match &opts.db_path {
        Some(path) => {
            if let Some(parent) = path.parent() {
                std::fs::create_dir_all(parent)?;
            }
            SqlConnection::open(path)?
        }
        None => SqlConnection::open_in_memory()?,
    };
    P2pCore::init_schema(&db)?;

    let room_id = derive_room_id(&opts.room_secret);
    let (events_tx, _) = broadcast::channel(256);

    let mut direct_addrs = HashMap::new();
    for addr in &opts.bootstrap_addrs {
        memory_lookup.add_endpoint_info(addr.clone());
        direct_addrs.insert(
            addr.id.to_string(),
            DirectAddrEntry {
                addr: addr.clone(),
                seen_at_ms: now_ms(),
                pinned: true,
            },
        );
    }

    let core = Arc::new(P2pCore {
        identity: opts.identity.clone(),
        room_name: opts.room_name.clone(),
        room_id: room_id.clone(),
        room_secret: opts.room_secret.clone(),
        relay_policy: effective_policy,
        local_token: opts.local_token.clone(),
        http_url: Mutex::new(String::new()),
        iroh_ep,
        memory_lookup,
        db: Mutex::new(db),
        peers: Mutex::new(HashMap::new()),
        direct_addrs: Mutex::new(direct_addrs),
        thread_views: ThreadViews::default(),
        thread_view_waiters: Mutex::new(HashMap::new()),
        receipt_waiters: Mutex::new(HashMap::new()),
        events_tx,
        dial_notify: tokio::sync::Notify::new(),
        log_stderr: opts.log_stderr,
    });

    for bp in &opts.bootstrap_peers {
        core.record_known_peer(bp, "");
    }
    for addr in &opts.bootstrap_addrs {
        core.record_known_peer(&addr.id.to_string(), "");
    }

    let cancel = CancellationToken::new();

    if opts.enable_lan_discovery {
        spawn_lan_discovery(core.clone(), cancel.clone());
    }

    // Accept loop for inbound iroh QUIC peer connections
    {
        let core_acc = core.clone();
        let cancel_acc = cancel.clone();
        tokio::spawn(async move {
            loop {
                let incoming = tokio::select! {
                    _ = cancel_acc.cancelled() => break,
                    inc = core_acc.iroh_ep.accept() => inc,
                };
                let Some(incoming) = incoming else { break };
                let c = core_acc.clone();
                let tok = cancel_acc.clone();
                tokio::spawn(async move {
                    if let Ok(conn) = incoming.await {
                        run_peer_connection(c, conn, false, tok).await;
                    }
                });
            }
        });
    }

    // Background dialer loop: tries most-direct path first (LAN direct IP -> WAN UDP hole-punch -> relay fallback)
    {
        let core_dial = core.clone();
        let cancel_dial = cancel.clone();
        let lan_head_start = opts.enable_lan_discovery && opts.use_n0_network;
        let dial_interval = if opts.use_n0_network {
            Duration::from_secs(6)
        } else {
            Duration::from_millis(250)
        };
        tokio::spawn(async move {
            // Brief head-start so peers on the same Wi-Fi/LAN answer the initial multicast beacon
            // before we ever touch WAN/relay discovery.
            if lan_head_start {
                tokio::select! {
                    _ = cancel_dial.cancelled() => return,
                    _ = core_dial.dial_notify.notified() => {}
                    _ = tokio::time::sleep(Duration::from_millis(200)) => {}
                }
            }
            let in_progress = Arc::new(Mutex::new(HashSet::<String>::new()));
            loop {
                let known: Vec<String> = core_dial
                    .list_known_peers()
                    .into_iter()
                    .map(|p| p.peer_id)
                    .filter(|pid| pid != &core_dial.identity.peer_id)
                    .collect();

                for pid in known {
                    let already_connected = core_dial.peers.lock().unwrap().contains_key(&pid);
                    if already_connected {
                        continue;
                    }
                    {
                        let mut ip = in_progress.lock().unwrap();
                        if !ip.insert(pid.clone()) {
                            continue;
                        }
                    }

                    let c = core_dial.clone();
                    let tok = cancel_dial.clone();
                    let ip_ref = in_progress.clone();
                    tokio::spawn(async move {
                        let now = now_ms();
                        let fresh_direct = {
                            let mut map = c.direct_addrs.lock().unwrap();
                            match map.get(&pid) {
                                Some(entry) if entry.pinned || now - entry.seen_at_ms < 30_000 => {
                                    Some((entry.addr.clone(), entry.pinned))
                                }
                                Some(_) => {
                                    // Evict stale LAN address from an earlier network
                                    map.remove(&pid);
                                    None
                                }
                                None => None,
                            }
                        };

                        // Tier 1: Try direct LAN/pinned IP:port first (fast 1.5s timeout if fallback exists)
                        let mut established = None;
                        if let Some((addr, pinned)) = fresh_direct {
                            let direct_timeout = if pinned {
                                Duration::from_secs(6)
                            } else {
                                Duration::from_millis(1500)
                            };
                            if let Ok(Ok(conn)) = tokio::time::timeout(
                                direct_timeout,
                                c.iroh_ep.connect(addr, HALLWAY_ALPN),
                            )
                            .await
                            {
                                established = Some(conn);
                            } else if !pinned {
                                // Peer moved off this LAN; clear stale IP so we fall back cleanly
                                c.direct_addrs.lock().unwrap().remove(&pid);
                                if let Ok(eid) = EndpointId::from_str(&pid) {
                                    c.memory_lookup.remove_endpoint_info(eid);
                                }
                            }
                        }

                        // Tier 2 & 3: Fall back to EndpointId discovery (iroh UDP hole-punch -> encrypted relay if needed)
                        if established.is_none() {
                            if let Ok(eid) = EndpointId::from_str(&pid) {
                                if let Ok(Ok(conn)) = tokio::time::timeout(
                                    Duration::from_secs(10),
                                    c.iroh_ep.connect(eid, HALLWAY_ALPN),
                                )
                                .await
                                {
                                    established = Some(conn);
                                }
                            }
                        }

                        ip_ref.lock().unwrap().remove(&pid);

                        if let Some(conn) = established {
                            run_peer_connection(c, conn, true, tok).await;
                        }
                    });
                }

                tokio::select! {
                    _ = cancel_dial.cancelled() => break,
                    _ = core_dial.dial_notify.notified() => {}
                    _ = tokio::time::sleep(dial_interval) => {}
                }
            }
        });
    }

    // Bind Axum loopback HTTP + SSE API
    let app = Router::new()
        .route("/healthz", get(http_healthz))
        .route("/v1/whoami", get(http_whoami))
        .route("/v1/p2p/status", get(http_p2p_status))
        .route("/v1/events", get(http_events))
        .route(
            "/v1/endpoints",
            get(http_list_endpoints).post(http_advertise_endpoint),
        )
        .route(
            "/v1/endpoints/{owner}/{slug}",
            get(http_get_endpoint)
                .patch(http_update_endpoint)
                .delete(http_delete_endpoint),
        )
        .route(
            "/v1/thread-views/{owner}/{slug}",
            get(http_thread_view).put(http_publish_thread_views),
        )
        .route("/v1/attention", get(http_attention))
        .route("/v1/operations/{id}", get(http_submission))
        .route("/v1/messages/{id}/status", get(http_request_status).patch(http_report_status))
        .route("/v1/messages", post(http_send_message).put(http_send_message))
        .route("/v1/messages/{id}/reply", post(http_reply_message).put(http_reply_message))
        .route("/v1/messages/{id}/ack", post(http_ack_message))
        .route("/v1/messages/{id}/approve", post(http_approve_message))
        .route("/v1/messages/{id}/reject", post(http_reject_message))
        .route("/v1/inbox/{owner}/{slug}", get(http_get_inbox))
        .route("/v1/approvals", get(http_list_approvals))
        .route("/v1/conversations/{id}", get(http_get_conversation))
        .route("/v1/conversations/{id}/wait", get(http_wait_conversation))
        .route("/v1/audit", get(http_list_audit))
        .with_state(core.clone());

    let bind_addr: SocketAddr = format!("{}:{}", opts.host, opts.port).parse()?;
    let listener = tokio::net::TcpListener::bind(bind_addr).await?;
    let actual_port = listener.local_addr()?.port();
    let url = format!("http://{}:{actual_port}", opts.host);
    *core.http_url.lock().unwrap() = url.clone();

    let server_cancel = cancel.clone();
    tokio::spawn(async move {
        let _ = axum::serve(listener, app)
            .with_graceful_shutdown(async move { server_cancel.cancelled().await })
            .await;
    });

    Ok(RunningP2pNode {
        url,
        port: actual_port,
        token: opts.local_token,
        identity: opts.identity,
        room_name: opts.room_name,
        room_id,
        iroh_addr,
        core,
        cancel,
    })
}

// --- Axum HTTP Handlers ---

fn check_local_auth(core: &P2pCore, headers: &HeaderMap) -> Result<(), ApiErr> {
    if let Some(ref expected) = core.local_token {
        let got = headers
            .get("authorization")
            .and_then(|v| v.to_str().ok())
            .unwrap_or("");
        if got != format!("Bearer {expected}") {
            return Err(ApiErr::new(
                StatusCode::UNAUTHORIZED,
                "unauthenticated",
                "Invalid local daemon token",
            ));
        }
    }
    Ok(())
}

async fn http_healthz() -> impl IntoResponse {
    Json(json!({ "ok": true, "version": VERSION, "mode": "p2p" }))
}

async fn http_whoami(
    State(core): State<Arc<P2pCore>>,
    headers: HeaderMap,
) -> Result<Json<Value>, ApiErr> {
    check_local_auth(&core, &headers)?;
    Ok(Json(json!({
        "handle": core.identity.handle,
        "login": format!("{}@p2p", core.identity.handle),
        "displayName": core.identity.display_name,
        "authMethod": "p2p",
        "roomId": core.room_id,
        "peerId": core.identity.peer_id,
    })))
}

async fn http_p2p_status(
    State(core): State<Arc<P2pCore>>,
    headers: HeaderMap,
) -> Result<Json<P2pStatus>, ApiErr> {
    check_local_auth(&core, &headers)?;
    Ok(Json(core.get_status()))
}

#[derive(Deserialize)]
struct EventsQuery {
    endpoint: Option<String>,
}

async fn http_events(
    State(core): State<Arc<P2pCore>>,
    headers: HeaderMap,
    Query(q): Query<EventsQuery>,
) -> Result<Sse<impl Stream<Item = Result<SseEvent, Infallible>>>, ApiErr> {
    check_local_auth(&core, &headers)?;
    let rx = core.events_tx.subscribe();
    let filter_ep = q.endpoint;
    let stream = BroadcastStream::new(rx).filter_map(move |item| match item {
        Ok(evt) => {
            if let (Some(want), Some(got)) = (&filter_ep, &evt.endpoint_id) {
                if want != got {
                    return None;
                }
            }
            let data = serde_json::to_string(&evt).unwrap_or_default();
            Some(Ok(SseEvent::default().data(data)))
        }
        Err(_) => None,
    });
    Ok(Sse::new(stream).keep_alive(KeepAlive::new().interval(Duration::from_secs(20))))
}

#[derive(Deserialize)]
struct ListEndpointsQuery {
    owner: Option<String>,
    q: Option<String>,
    include_offline: Option<String>,
}

async fn http_list_endpoints(
    State(core): State<Arc<P2pCore>>,
    headers: HeaderMap,
    Query(q): Query<ListEndpointsQuery>,
) -> Result<Json<Value>, ApiErr> {
    check_local_auth(&core, &headers)?;
    let include_offline = q
        .include_offline
        .as_deref()
        .map(|v| v != "0" && v != "false")
        .unwrap_or(true);
    let endpoints = core.list_all_endpoints(q.owner.as_deref(), q.q.as_deref(), include_offline);
    Ok(Json(json!({ "endpoints": endpoints })))
}

async fn http_advertise_endpoint(
    State(core): State<Arc<P2pCore>>,
    headers: HeaderMap,
    Json(input): Json<AdvertiseEndpointInput>,
) -> Result<Json<Value>, ApiErr> {
    check_local_auth(&core, &headers)?;
    if !is_valid_slug(&input.slug) || input.title.trim().is_empty() {
        return Err(ApiErr::new(
            StatusCode::BAD_REQUEST,
            "validation_error",
            "Invalid slug or empty title",
        ));
    }
    let now = now_ms();
    let id = format!("{}/{}", core.identity.handle, input.slug);
    let mut allowlist: Vec<String> = input
        .allowlist
        .into_iter()
        .map(|s| s.trim().to_ascii_lowercase())
        .filter(|s| !s.is_empty())
        .collect();
    allowlist.sort();
    allowlist.dedup();
    let existing = core.get_local_endpoint(&id);
    {
        let db = core.db.lock().unwrap();
        let allow_json = serde_json::to_string(&allowlist).unwrap();
        if existing.is_some() {
            let _ = db.execute(
                "UPDATE local_endpoints SET
                    title = ?1, description = ?2, agent_kind = ?3, machine = ?4, project = ?5, branch = ?6,
                    status = ?7, status_note = ?8, allowlist_json = ?9, mode = ?10,
                    last_seen_at = ?11, ttl_ms = ?12, updated_at = ?11
                 WHERE id = ?13",
                params![
                    input.title,
                    input.description,
                    input.agent_kind,
                    input.machine,
                    input.project,
                    input.branch,
                    input.status.as_str(),
                    input.status_note,
                    allow_json,
                    input.mode.as_str(),
                    now,
                    input.ttl_ms.clamp(10_000, 3_600_000),
                    &id
                ],
            );
        } else {
            let _ = db.execute(
                "INSERT INTO local_endpoints (
                    id, owner, slug, title, description, agent_kind, machine, project, branch,
                    status, status_note, allowlist_json, mode, last_seen_at, ttl_ms, created_at, updated_at
                 ) VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11, ?12, ?13, ?14, ?15, ?14, ?14)",
                params![
                    &id,
                    &core.identity.handle,
                    &input.slug,
                    input.title,
                    input.description,
                    input.agent_kind,
                    input.machine,
                    input.project,
                    input.branch,
                    input.status.as_str(),
                    input.status_note,
                    allow_json,
                    input.mode.as_str(),
                    now,
                    input.ttl_ms.clamp(10_000, 3_600_000),
                ],
            );
        }
        P2pCore::log_audit(
            &db,
            if existing.is_some() {
                "endpoint.updated"
            } else {
                "endpoint.advertised"
            },
            &core.identity.handle,
            Some(&id),
            None,
            None,
            json!({}),
        );
    }
    let ep = core.get_local_endpoint(&id).unwrap();
    core.sync_endpoints_to_peers(None);
    let _ = core.events_tx.send(WakeupEvent {
        event_type: "endpoint.updated".to_string(),
        seq: None,
        endpoint_id: Some(id),
        conversation_id: None,
        message_id: None,
    });
    Ok(Json(json!({ "endpoint": ep })))
}

fn check_thread_view_auth(core: &P2pCore, headers: &HeaderMap) -> Result<(), ApiErr> {
    if core.local_token.is_none() {
        return Err(ApiErr::new(
            StatusCode::FORBIDDEN,
            "forbidden",
            "Thread views require a protected local daemon",
        ));
    }
    check_local_auth(core, headers)
}

async fn http_publish_thread_views(
    State(core): State<Arc<P2pCore>>,
    headers: HeaderMap,
    AxumPath((owner, slug)): AxumPath<(String, String)>,
    Json(input): Json<PublishThreadViews>,
) -> Result<StatusCode, ApiErr> {
    check_thread_view_auth(&core, &headers)?;
    let endpoint = core
        .get_local_endpoint(&format!("{owner}/{slug}"))
        .ok_or_else(|| {
            ApiErr::new(
                StatusCode::NOT_FOUND,
                "endpoint_not_found",
                "Local endpoint not found",
            )
        })?;
    if input.grants.iter().any(|grant| {
        grant
            .peer_id
            .as_deref()
            .and_then(|id| id.parse::<iroh::EndpointId>().ok())
            .is_none()
    }) {
        return Err(ApiErr::new(
            StatusCode::BAD_REQUEST,
            "invalid_view",
            "Peer key required for timeline sharing",
        ));
    }
    core.thread_views
        .publish(&endpoint, input)
        .map_err(|error| ApiErr::new(StatusCode::BAD_REQUEST, "invalid_view", error))?;
    Ok(StatusCode::NO_CONTENT)
}

async fn http_thread_view(
    State(core): State<Arc<P2pCore>>,
    headers: HeaderMap,
    AxumPath((owner, slug)): AxumPath<(String, String)>,
    Query(query): Query<ThreadViewQuery>,
) -> Result<Json<ThreadView>, ApiErr> {
    check_thread_view_auth(&core, &headers)?;
    let endpoint_id = format!("{owner}/{slug}");
    let Some((endpoint, peer_id)) = core.get_remote_endpoint_with_peer(&endpoint_id) else {
        return Ok(Json(ThreadView::Unavailable));
    };
    if !crate::thread_view::can_read(&endpoint, &core.identity.handle) {
        return Ok(Json(ThreadView::Unavailable));
    }
    let supports_views = core
        .peers
        .lock()
        .unwrap()
        .get(&peer_id)
        .map(|peer| peer.thread_views);
    match supports_views {
        None => return Ok(Json(ThreadView::Offline)),
        Some(false) => return Ok(Json(ThreadView::Unavailable)),
        Some(true) => {}
    }

    let request_id = gen_id("view");
    let (tx, rx) = oneshot::channel();
    {
        let mut waiters = core.thread_view_waiters.lock().unwrap();
        if waiters.len() >= 64 {
            return Ok(Json(ThreadView::Offline));
        }
        waiters.insert(request_id.clone(), (peer_id.clone(), tx));
    }
    // Keep cleanup alive even if the local HTTP client cancels the request.
    let waiter = tokio::spawn(async move {
        let sent = core.send_to_peer(
            &peer_id,
            WireMessage::ThreadViewRequest {
                request_id: request_id.clone(),
                endpoint_id,
                after: query.after.filter(|value| value.len() <= 128),
            },
        );
        let view = if sent {
            tokio::time::timeout(Duration::from_secs(4), rx)
                .await
                .ok()
                .and_then(Result::ok)
        } else {
            None
        };
        core.thread_view_waiters.lock().unwrap().remove(&request_id);
        view.unwrap_or(ThreadView::Offline)
    });
    Ok(Json(waiter.await.unwrap_or(ThreadView::Offline)))
}

async fn http_get_endpoint(
    State(core): State<Arc<P2pCore>>,
    headers: HeaderMap,
    AxumPath((owner, slug)): AxumPath<(String, String)>,
) -> Result<Json<Value>, ApiErr> {
    check_local_auth(&core, &headers)?;
    let id = format!("{owner}/{slug}");
    let ep = core
        .get_local_endpoint(&id)
        .or_else(|| core.get_remote_endpoint_with_peer(&id).map(|(e, _)| e))
        .ok_or_else(|| {
            ApiErr::new(
                StatusCode::NOT_FOUND,
                "endpoint_not_found",
                format!("Endpoint {id} not found"),
            )
        })?;
    Ok(Json(json!({ "endpoint": ep })))
}

async fn http_update_endpoint(
    State(core): State<Arc<P2pCore>>,
    headers: HeaderMap,
    AxumPath((owner, slug)): AxumPath<(String, String)>,
    Json(patch): Json<UpdateEndpointInput>,
) -> Result<Json<Value>, ApiErr> {
    check_local_auth(&core, &headers)?;
    let id = format!("{owner}/{slug}");
    if owner != core.identity.handle {
        return Err(ApiErr::new(
            StatusCode::FORBIDDEN,
            "forbidden",
            format!("You do not own endpoint {id}"),
        ));
    }
    let existing = core.get_local_endpoint(&id).ok_or_else(|| {
        ApiErr::new(
            StatusCode::NOT_FOUND,
            "endpoint_not_found",
            format!("Endpoint {id} not found"),
        )
    })?;
    let allowlist = match patch.allowlist {
        Some(list) => {
            let mut v: Vec<String> = list
                .into_iter()
                .map(|s| s.trim().to_ascii_lowercase())
                .filter(|s| !s.is_empty())
                .collect();
            v.sort();
            v.dedup();
            v
        }
        None => existing.allowlist,
    };
    let now = now_ms();
    {
        let db = core.db.lock().unwrap();
        let _ = db.execute(
            "UPDATE local_endpoints SET
                title = ?1, description = ?2, agent_kind = ?3, machine = ?4, project = ?5, branch = ?6,
                status = ?7, status_note = ?8, allowlist_json = ?9, mode = ?10,
                last_seen_at = ?11, ttl_ms = ?12, updated_at = ?11
             WHERE id = ?13",
            params![
                patch.title.unwrap_or(existing.title),
                patch.description.unwrap_or(existing.description),
                patch.agent_kind.unwrap_or(existing.agent_kind),
                patch.machine.unwrap_or(existing.machine),
                patch.project.unwrap_or(existing.project),
                patch.branch.unwrap_or(existing.branch),
                patch.status.unwrap_or(existing.status).as_str(),
                patch.status_note.unwrap_or(existing.status_note),
                serde_json::to_string(&allowlist).unwrap(),
                patch.mode.unwrap_or(existing.mode).as_str(),
                now,
                patch.ttl_ms.unwrap_or(existing.ttl_ms).clamp(10_000, 3_600_000),
                &id
            ],
        );
    }
    let ep = core.get_local_endpoint(&id).unwrap();
    core.sync_endpoints_to_peers(None);
    let _ = core.events_tx.send(WakeupEvent {
        event_type: "endpoint.updated".to_string(),
        seq: None,
        endpoint_id: Some(id),
        conversation_id: None,
        message_id: None,
    });
    Ok(Json(json!({ "endpoint": ep })))
}

async fn http_delete_endpoint(
    State(core): State<Arc<P2pCore>>,
    headers: HeaderMap,
    AxumPath((owner, slug)): AxumPath<(String, String)>,
) -> Result<Json<Value>, ApiErr> {
    check_local_auth(&core, &headers)?;
    let id = format!("{owner}/{slug}");
    if owner != core.identity.handle {
        return Err(ApiErr::new(
            StatusCode::FORBIDDEN,
            "forbidden",
            format!("You do not own endpoint {id}"),
        ));
    }
    if core.get_local_endpoint(&id).is_none() {
        return Err(ApiErr::new(
            StatusCode::NOT_FOUND,
            "endpoint_not_found",
            format!("Endpoint {id} not found"),
        ));
    }
    {
        let db = core.db.lock().unwrap();
        let _ = db.execute("DELETE FROM local_endpoints WHERE id = ?1", params![&id]);
        P2pCore::log_audit(
            &db,
            "endpoint.unadvertised",
            &core.identity.handle,
            Some(&id),
            None,
            None,
            json!({}),
        );
    }
    core.thread_views.remove(&id);
    core.sync_endpoints_to_peers(None);
    let _ = core.events_tx.send(WakeupEvent {
        event_type: "endpoint.updated".to_string(),
        seq: None,
        endpoint_id: Some(id),
        conversation_id: None,
        message_id: None,
    });
    Ok(Json(json!({ "ok": true })))
}

async fn http_submission(
    State(core): State<Arc<P2pCore>>,
    headers: HeaderMap,
    AxumPath(op): AxumPath<String>,
) -> Result<Json<delivery::SavedSubmission>, ApiErr> {
    check_local_auth(&core, &headers)?;
    let db = core.db.lock().unwrap();
    Ok(Json(delivery::find_submission(&db, &core.identity.handle, &op)?))
}

async fn http_attention(
    State(core): State<Arc<P2pCore>>,
    headers: HeaderMap,
    Query(query): Query<StatusQuery>,
) -> Result<Json<Vec<delivery::Attention>>, ApiErr> {
    check_local_auth(&core, &headers)?;
    let db = core.db.lock().unwrap();
    Ok(Json(delivery::attention(&db, &core.identity.handle, query)?))
}

async fn http_request_status(
    State(core): State<Arc<P2pCore>>,
    headers: HeaderMap,
    AxumPath(id): AxumPath<String>,
    Query(query): Query<StatusQuery>,
) -> Result<Json<RequestStatus>, ApiErr> {
    check_local_auth(&core, &headers)?;
    let db = core.db.lock().unwrap();
    Ok(Json(delivery::status(&db, &core.identity.handle, &id, query)?))
}

async fn http_report_status(
    State(core): State<Arc<P2pCore>>,
    headers: HeaderMap,
    AxumPath(id): AxumPath<String>,
    Json(update): Json<Progress>,
) -> Result<StatusCode, ApiErr> {
    check_local_auth(&core, &headers)?;
    {
        let mut db = core.db.lock().unwrap();
        let err = |e: rusqlite::Error| ApiErr::new(StatusCode::INTERNAL_SERVER_ERROR, "db_error", e.to_string());
        let tx = db.transaction().map_err(err)?;
        let Some(m) = delivery::report(&tx, &core.identity.handle, &id, update)? else {
            return Ok(StatusCode::NO_CONTENT);
        };
        tx.execute(
            "INSERT OR REPLACE INTO receipt_outbox (message_id, peer_id, state)
             SELECT m.id, json_extract(a.detail_json, '$.irohPeerId'), m.state
             FROM messages m JOIN audit a ON a.message_id = m.id
             WHERE m.id = ?1 AND a.event_type IN ('message.queued','message.pending-approval')
               AND json_extract(a.detail_json, '$.irohPeerId') IS NOT NULL", [&id],
        ).map_err(err)?;
        tx.commit().map_err(err)?;
        if m.from_user == core.identity.handle {
            let _ = core.events_tx.send(WakeupEvent {
                event_type: "task.updated".into(),
                seq: Some(m.seq), endpoint_id: Some(m.from_endpoint),
                conversation_id: Some(m.conversation_id), message_id: Some(m.id),
            });
        }
    }
    core.flush_receipts(None, Some(&id));
    Ok(StatusCode::NO_CONTENT)
}

async fn http_send_message(
    State(core): State<Arc<P2pCore>>,
    headers: HeaderMap,
    Json(input): Json<Submission>,
) -> Result<(StatusCode, Json<SendMessageResult>), ApiErr> {
    check_local_auth(&core, &headers)?;
    let res = core.send_message_local_or_p2p(input.message, input.operation_id).await?;
    Ok((StatusCode::CREATED, Json(res)))
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct ReplyBody {
    operation_id: Option<String>,
    body: String,
    from_endpoint: Option<String>,
}

async fn http_reply_message(
    State(core): State<Arc<P2pCore>>,
    headers: HeaderMap,
    AxumPath(message_id): AxumPath<String>,
    Json(input): Json<ReplyBody>,
) -> Result<(StatusCode, Json<SendMessageResult>), ApiErr> {
    check_local_auth(&core, &headers)?;
    let orig = {
        let db = core.db.lock().unwrap();
        load_message_by_id(&db, &message_id).map_err(|_| {
            ApiErr::new(
                StatusCode::NOT_FOUND,
                "message_not_found",
                format!("Message {message_id} not found"),
            )
        })?
    };
    let reply_from = input.from_endpoint.unwrap_or_else(|| {
        if orig.to_user == core.identity.handle {
            orig.to_endpoint.clone()
        } else {
            orig.from_endpoint.clone()
        }
    });
    let reply_to_ep = if orig.to_user == core.identity.handle {
        orig.from_endpoint
    } else {
        orig.to_endpoint
    };
    let res = core
        .send_message_local_or_p2p(SendMessageInput {
            to_endpoint: reply_to_ep,
            from_endpoint: Some(reply_from),
            conversation_id: Some(orig.conversation_id),
            reply_to: Some(orig.id),
            body: input.body,
        }, input.operation_id)
        .await?;
    Ok((StatusCode::CREATED, Json(res)))
}

async fn http_ack_message(
    State(core): State<Arc<P2pCore>>,
    headers: HeaderMap,
    AxumPath(message_id): AxumPath<String>,
) -> Result<Json<Value>, ApiErr> {
    check_local_auth(&core, &headers)?;
    let db = core.db.lock().unwrap();
    let msg = load_message_by_id(&db, &message_id).map_err(|_| {
        ApiErr::new(
            StatusCode::NOT_FOUND,
            "message_not_found",
            format!("Message {message_id} not found"),
        )
    })?;
    if msg.to_user != core.identity.handle {
        return Err(ApiErr::new(
            StatusCode::FORBIDDEN,
            "forbidden",
            "Only recipient can ack message",
        ));
    }
    if matches!(
        msg.state,
        MessageState::PendingApproval | MessageState::Rejected
    ) {
        return Err(ApiErr::new(
            StatusCode::CONFLICT,
            "invalid_state",
            format!("Cannot ack message in state \"{}\"", msg.state.as_str()),
        ));
    }
    let now = now_ms();
    let _ = db.execute(
        "UPDATE messages SET state = 'acked', acked_at = COALESCE(acked_at, ?1), updated_at = ?1 WHERE id = ?2",
        params![now, &message_id],
    );
    let updated = load_message_by_id(&db, &message_id).unwrap();
    drop(db);
    core.flush_receipts(None, Some(&message_id));
    Ok(Json(json!({ "message": updated })))
}

#[derive(Deserialize, Default)]
#[serde(rename_all = "camelCase")]
struct ApproveBody {
    #[serde(default)]
    add_to_allowlist: bool,
}

async fn http_approve_message(
    State(core): State<Arc<P2pCore>>,
    headers: HeaderMap,
    AxumPath(message_id): AxumPath<String>,
    body: Option<Json<ApproveBody>>,
) -> Result<Json<Value>, ApiErr> {
    check_local_auth(&core, &headers)?;
    let add_to_allowlist = body.map(|b| b.add_to_allowlist).unwrap_or(false);
    let updated = {
        let mut db = core.db.lock().unwrap();
        let msg = load_message_by_id(&db, &message_id).map_err(|_| {
            ApiErr::new(
                StatusCode::NOT_FOUND,
                "message_not_found",
                format!("Message {message_id} not found"),
            )
        })?;
        if msg.to_user != core.identity.handle || msg.state != MessageState::PendingApproval {
            return Err(ApiErr::new(
                StatusCode::CONFLICT,
                "invalid_state",
                "Message is not pending your approval",
            ));
        }
        let conv = load_conversation_row(&db, &msg.conversation_id).map_err(|_| {
            ApiErr::new(
                StatusCode::NOT_FOUND,
                "conversation_not_found",
                "Conversation not found",
            )
        })?;
        let now = now_ms();
        let tx = db.transaction().map_err(|e| {
            ApiErr::new(StatusCode::INTERNAL_SERVER_ERROR, "db_error", e.to_string())
        })?;
        let _ = tx.execute(
            "UPDATE messages SET state = 'queued', updated_at = ?1 WHERE id = ?2",
            params![now, &message_id],
        );
        let next_count = conv.turn_count + 1;
        let next_state = "open";
        let _ = tx.execute(
            "UPDATE conversations SET turn_count = ?1, state = ?2, updated_at = ?3 WHERE id = ?4",
            params![next_count, next_state, now, &conv.id],
        );
        let _ = tx.execute(
            "INSERT OR IGNORE INTO reply_grants (conversation_id, granted_user, target_endpoint, created_at)
             VALUES (?1, ?2, ?3, ?4)",
            params![&conv.id, &msg.from_user, &msg.to_endpoint, now],
        );
        if add_to_allowlist {
            if let Ok(allow_json) = tx.query_row::<String, _, _>(
                "SELECT allowlist_json FROM local_endpoints WHERE id = ?1",
                params![&msg.to_endpoint],
                |r| r.get(0),
            ) {
                let mut list: Vec<String> = serde_json::from_str(&allow_json).unwrap_or_default();
                if !list.contains(&msg.from_user) && !list.iter().any(|x| x == "*") {
                    list.push(msg.from_user.clone());
                    let _ = tx.execute(
                        "UPDATE local_endpoints SET allowlist_json = ?1, updated_at = ?2 WHERE id = ?3",
                        params![serde_json::to_string(&list).unwrap(), now, &msg.to_endpoint],
                    );
                }
            }
        }
        P2pCore::log_audit(
            &tx,
            "message.approved",
            &core.identity.handle,
            Some(&msg.to_endpoint),
            Some(&msg.conversation_id),
            Some(&message_id),
            json!({ "addToAllowlist": add_to_allowlist }),
        );
        tx.commit().map_err(|e| {
            ApiErr::new(StatusCode::INTERNAL_SERVER_ERROR, "db_error", e.to_string())
        })?;
        load_message_by_id(&db, &message_id).unwrap()
    };

    core.flush_receipts(None, Some(&message_id));
    if add_to_allowlist {
        core.sync_endpoints_to_peers(None);
    }
    let _ = core.events_tx.send(WakeupEvent {
        event_type: "message.approved".to_string(),
        seq: Some(updated.seq),
        endpoint_id: Some(updated.to_endpoint.clone()),
        conversation_id: Some(updated.conversation_id.clone()),
        message_id: Some(updated.id.clone()),
    });
    Ok(Json(json!({ "message": updated })))
}

async fn http_reject_message(
    State(core): State<Arc<P2pCore>>,
    headers: HeaderMap,
    AxumPath(message_id): AxumPath<String>,
) -> Result<Json<Value>, ApiErr> {
    check_local_auth(&core, &headers)?;
    let db = core.db.lock().unwrap();
    let msg = load_message_by_id(&db, &message_id).map_err(|_| {
        ApiErr::new(
            StatusCode::NOT_FOUND,
            "message_not_found",
            format!("Message {message_id} not found"),
        )
    })?;
    if msg.to_user != core.identity.handle || msg.state != MessageState::PendingApproval {
        return Err(ApiErr::new(
            StatusCode::CONFLICT,
            "invalid_state",
            "Message is not pending your approval",
        ));
    }
    let _ = db.execute(
        "UPDATE messages SET state = 'rejected', updated_at = ?1 WHERE id = ?2",
        params![now_ms(), &message_id],
    );
    let updated = load_message_by_id(&db, &message_id).unwrap();
    drop(db);
    core.flush_receipts(None, Some(&message_id));
    Ok(Json(json!({ "message": updated })))
}

#[derive(Deserialize)]
struct InboxQuery {
    after_seq: Option<i64>,
    include_acked: Option<String>,
    limit: Option<i64>,
    wait_ms: Option<u64>,
}

async fn http_get_inbox(
    State(core): State<Arc<P2pCore>>,
    headers: HeaderMap,
    AxumPath((owner, slug)): AxumPath<(String, String)>,
    Query(q): Query<InboxQuery>,
) -> Result<Json<InboxResponse>, ApiErr> {
    check_local_auth(&core, &headers)?;
    let endpoint_id = format!("{owner}/{slug}");
    if owner != core.identity.handle {
        return Err(ApiErr::new(
            StatusCode::FORBIDDEN,
            "forbidden",
            format!("You do not own inbox {endpoint_id}"),
        ));
    }
    let after_seq = q.after_seq.unwrap_or(0);
    let include_acked = q.include_acked.as_deref() == Some("1");
    let limit = q.limit.unwrap_or(50).clamp(1, 200);
    let wait_ms = q.wait_ms.unwrap_or(0).min(25_000);

    let query_fn = || {
        let db = core.db.lock().unwrap();
        query_inbox_rows(&db, &endpoint_id, after_seq, include_acked, limit)
    };

    let mut rx = core.events_tx.subscribe();
    let mut inbox = query_fn();
    if inbox.messages.is_empty() && wait_ms > 0 {
        let deadline = tokio::time::Instant::now() + Duration::from_millis(wait_ms);
        while inbox.messages.is_empty() && tokio::time::Instant::now() < deadline {
            let rem = deadline.saturating_duration_since(tokio::time::Instant::now());
            match tokio::time::timeout(rem, rx.recv()).await {
                Ok(Ok(evt))
                    if evt.endpoint_id.as_deref() == Some(endpoint_id.as_str())
                        && (evt.event_type == "message.queued"
                            || evt.event_type == "message.approved") =>
                {
                    inbox = query_fn();
                }
                Ok(Ok(_)) => continue,
                _ => break,
            }
        }
    }
    Ok(Json(inbox))
}

#[derive(Deserialize)]
struct ApprovalsQuery {
    endpoint: Option<String>,
}

async fn http_list_approvals(
    State(core): State<Arc<P2pCore>>,
    headers: HeaderMap,
    Query(q): Query<ApprovalsQuery>,
) -> Result<Json<Value>, ApiErr> {
    check_local_auth(&core, &headers)?;
    let db = core.db.lock().unwrap();
    let messages = if let Some(ep) = q.endpoint {
        let mut stmt = db
            .prepare(
                "SELECT seq, id, conversation_id, from_user, from_endpoint, to_user, to_endpoint,
                        body, reply_to, state, created_at, updated_at, acked_at
                 FROM messages
                 WHERE to_user = ?1 AND to_endpoint = ?2 AND state = 'pending-approval'
                 ORDER BY seq ASC",
            )
            .unwrap();
        stmt.query_map(params![&core.identity.handle, ep], row_to_message)
            .unwrap()
            .filter_map(Result::ok)
            .collect::<Vec<_>>()
    } else {
        let mut stmt = db
            .prepare(
                "SELECT seq, id, conversation_id, from_user, from_endpoint, to_user, to_endpoint,
                        body, reply_to, state, created_at, updated_at, acked_at
                 FROM messages
                 WHERE to_user = ?1 AND state = 'pending-approval'
                 ORDER BY seq ASC",
            )
            .unwrap();
        stmt.query_map(params![&core.identity.handle], row_to_message)
            .unwrap()
            .filter_map(Result::ok)
            .collect::<Vec<_>>()
    };
    Ok(Json(json!({ "messages": messages })))
}

async fn http_get_conversation(
    State(core): State<Arc<P2pCore>>,
    headers: HeaderMap,
    AxumPath(conv_id): AxumPath<String>,
    Query(q): Query<StatusQuery>,
) -> Result<Json<ConversationDetail>, ApiErr> {
    check_local_auth(&core, &headers)?;
    let db = core.db.lock().unwrap();
    let conv = load_conversation_row(&db, &conv_id).map_err(|_| {
        ApiErr::new(
            StatusCode::NOT_FOUND,
            "conversation_not_found",
            format!("Conversation {conv_id} not found"),
        )
    })?;
    let messages = load_conversation_messages(&db, &conv_id, q.after_seq.unwrap_or(0));
    Ok(Json(ConversationDetail {
        conversation: conv,
        messages,
    }))
}

#[derive(Deserialize)]
struct WaitQuery {
    after_seq: Option<i64>,
    reply_to: Option<String>,
    timeout_ms: Option<u64>,
}

async fn http_wait_conversation(
    State(core): State<Arc<P2pCore>>,
    headers: HeaderMap,
    AxumPath(conv_id): AxumPath<String>,
    Query(q): Query<WaitQuery>,
) -> Result<Json<WaitReplyResponse>, ApiErr> {
    check_local_auth(&core, &headers)?;
    let after_seq = q.after_seq.unwrap_or(0);
    let timeout_ms = q.timeout_ms.unwrap_or(30_000).min(60_000);

    let find_fn = || -> Result<WaitReplyResponse, ApiErr> {
        let db = core.db.lock().unwrap();
        let conv = load_conversation_row(&db, &conv_id).map_err(|_| {
            ApiErr::new(
                StatusCode::NOT_FOUND,
                "conversation_not_found",
                format!("Conversation {conv_id} not found"),
            )
        })?;
        let reply = delivery::next_reply(&db, &conv_id, &core.identity.handle, after_seq, q.reply_to.as_deref())?;
        Ok(WaitReplyResponse {
            reply,
            conversation: conv,
        })
    };

    let mut rx = core.events_tx.subscribe();
    let mut res = find_fn()?;
    let deadline = tokio::time::Instant::now() + Duration::from_millis(timeout_ms);
    while res.reply.is_none() && tokio::time::Instant::now() < deadline {
        let rem = deadline.saturating_duration_since(tokio::time::Instant::now());
        match tokio::time::timeout(rem, rx.recv()).await {
            Ok(Ok(evt)) if evt.conversation_id.as_deref() == Some(conv_id.as_str()) => {
                res = find_fn()?;
            }
            Ok(Ok(_)) => continue,
            _ => break,
        }
    }
    Ok(Json(res))
}

#[derive(Deserialize)]
struct AuditQuery {
    limit: Option<i64>,
}

async fn http_list_audit(
    State(core): State<Arc<P2pCore>>,
    headers: HeaderMap,
    Query(q): Query<AuditQuery>,
) -> Result<Json<Value>, ApiErr> {
    check_local_auth(&core, &headers)?;
    let limit = q.limit.unwrap_or(50).clamp(1, 200);
    let db = core.db.lock().unwrap();
    let mut stmt = db
        .prepare(
            "SELECT seq, event_type, actor, endpoint_id, conversation_id, message_id, detail_json, created_at
             FROM audit ORDER BY seq DESC LIMIT ?1",
        )
        .unwrap();
    let entries: Vec<AuditEntry> = stmt
        .query_map(params![limit], |r| {
            let detail_str: String = r.get(6)?;
            Ok(AuditEntry {
                seq: r.get(0)?,
                event_type: r.get(1)?,
                actor: r.get(2)?,
                endpoint_id: r.get(3)?,
                conversation_id: r.get(4)?,
                message_id: r.get(5)?,
                detail: serde_json::from_str(&detail_str).unwrap_or(json!({})),
                created_at: r.get(7)?,
            })
        })
        .unwrap()
        .filter_map(Result::ok)
        .collect();
    Ok(Json(json!({ "entries": entries })))
}

// --- SQLite row helpers (shared cleanly) ---

pub(crate) fn row_to_endpoint(
    r: &rusqlite::Row<'_>,
    now: i64,
    check_ttl: bool,
) -> rusqlite::Result<Endpoint> {
    let status_str: String = r.get(9)?;
    let allow_str: String = r.get(11)?;
    let mode_str: String = r.get(12)?;
    let last_seen_at: i64 = r.get(13)?;
    let ttl_ms: i64 = r.get(14)?;
    let status = EndpointStatus::parse(&status_str).unwrap_or(EndpointStatus::Idle);
    let presence = if status == EndpointStatus::Offline || (check_ttl && now - last_seen_at > ttl_ms)
    {
        EndpointPresence::MachineOffline
    } else {
        EndpointPresence::Online
    };
    Ok(Endpoint {
        id: r.get(0)?,
        owner: r.get(1)?,
        slug: r.get(2)?,
        title: r.get(3)?,
        description: r.get(4)?,
        agent_kind: r.get(5)?,
        machine: r.get(6)?,
        project: r.get(7)?,
        branch: r.get(8)?,
        status,
        presence,
        status_note: r.get(10)?,
        allowlist: serde_json::from_str(&allow_str).unwrap_or_default(),
        mode: EndpointMode::parse(&mode_str).unwrap_or(EndpointMode::AskOnly),
        last_seen_at,
        ttl_ms,
        created_at: r.get(15)?,
        updated_at: r.get(16)?,
    })
}

pub(crate) fn row_to_message(r: &rusqlite::Row<'_>) -> rusqlite::Result<Message> {
    let state_str: String = r.get(9)?;
    Ok(Message {
        seq: r.get(0)?,
        id: r.get(1)?,
        conversation_id: r.get(2)?,
        from_user: r.get(3)?,
        from_endpoint: r.get(4)?,
        to_user: r.get(5)?,
        to_endpoint: r.get(6)?,
        body: r.get(7)?,
        reply_to: r.get(8)?,
        state: MessageState::parse(&state_str).unwrap_or(MessageState::Queued),
        created_at: r.get(10)?,
        updated_at: r.get(11)?,
        acked_at: r.get(12)?,
    })
}

pub(crate) fn load_message_by_id(db: &SqlConnection, id: &str) -> rusqlite::Result<Message> {
    db.query_row(
        "SELECT seq, id, conversation_id, from_user, from_endpoint, to_user, to_endpoint,
                body, reply_to, state, created_at, updated_at, acked_at
         FROM messages WHERE id = ?1",
        params![id],
        row_to_message,
    )
}

pub(crate) fn load_conversation_row(db: &SqlConnection, id: &str) -> rusqlite::Result<Conversation> {
    db.query_row(
        "SELECT id, initiator_user, initiator_endpoint, target_user, target_endpoint,
                turn_count, state, created_at, updated_at
         FROM conversations WHERE id = ?1",
        params![id],
        |r| {
            let state_str: String = r.get(6)?;
            Ok(Conversation {
                id: r.get(0)?,
                initiator_user: r.get(1)?,
                initiator_endpoint: r.get(2)?,
                target_user: r.get(3)?,
                target_endpoint: r.get(4)?,
                turn_count: r.get(5)?,
                state: ConversationState::parse(&state_str).unwrap_or(ConversationState::Open),
                created_at: r.get(7)?,
                updated_at: r.get(8)?,
            })
        },
    )
}

pub(crate) fn load_conversation_messages(db: &SqlConnection, conv_id: &str, after: i64) -> Vec<Message> {
    let mut stmt = db
        .prepare(
            "SELECT seq, id, conversation_id, from_user, from_endpoint, to_user, to_endpoint,
                    body, reply_to, state, created_at, updated_at, acked_at
             FROM messages WHERE conversation_id = ?1 AND seq > ?2 ORDER BY seq ASC",
        )
        .unwrap();
    stmt.query_map(params![conv_id, after], row_to_message)
        .unwrap()
        .filter_map(Result::ok)
        .collect()
}

pub(crate) fn query_inbox_rows(
    db: &SqlConnection,
    endpoint_id: &str,
    after_seq: i64,
    include_acked: bool,
    limit: i64,
) -> InboxResponse {
    let sql = if include_acked {
        "SELECT seq, id, conversation_id, from_user, from_endpoint, to_user, to_endpoint,
                body, reply_to, state, created_at, updated_at, acked_at
         FROM messages
         WHERE to_endpoint = ?1 AND seq > ?2 AND state IN ('queued', 'delivered', 'acked')
         ORDER BY seq ASC LIMIT ?3"
    } else {
        "SELECT seq, id, conversation_id, from_user, from_endpoint, to_user, to_endpoint,
                body, reply_to, state, created_at, updated_at, acked_at
         FROM messages
         WHERE to_endpoint = ?1 AND seq > ?2 AND state IN ('queued', 'delivered')
         ORDER BY seq ASC LIMIT ?3"
    };
    let mut stmt = db.prepare(sql).unwrap();
    let mut messages: Vec<Message> = stmt
        .query_map(params![endpoint_id, after_seq, limit], row_to_message)
        .unwrap()
        .filter_map(Result::ok)
        .collect();
    let now = now_ms();
    for m in &mut messages {
        if m.state == MessageState::Queued {
            let _ = db.execute(
                "UPDATE messages SET state = 'delivered', updated_at = ?1 WHERE id = ?2 AND state = 'queued'",
                params![now, &m.id],
            );
            m.state = MessageState::Delivered;
            m.updated_at = now;
        }
    }
    let cursor = messages.last().map(|m| m.seq).unwrap_or(after_seq);
    InboxResponse {
        endpoint: endpoint_id.to_string(),
        messages,
        cursor,
    }
}

#[cfg(test)]
mod receipt_tests {
    use super::*;

    #[test]
    fn upgrading_only_relabels_confirmed_peer_receipts() {
        let db = SqlConnection::open_in_memory().unwrap();
        P2pCore::init_schema(&db).unwrap();
        for id in ["accepted", "inflight", "unconfirmed", "incoming"] {
            db.execute(
                "INSERT INTO messages (id, conversation_id, from_user, from_endpoint,
                 to_user, to_endpoint, body, state, created_at, updated_at)
                 VALUES (?1, 'conv', 'alice', 'alice/_adhoc', 'bob', 'bob/room', '', 'queued', 1, ?2)",
                params![id, if id == "unconfirmed" { 1 } else { 2 }],
            ).unwrap();
            if id != "incoming" {
                P2pCore::log_audit(
                    &db,
                    "message.sent_p2p",
                    "alice",
                    None,
                    None,
                    Some(id),
                    json!({}),
                );
            }
        }
        db.execute(
            "INSERT INTO outbox VALUES ('inflight', 'bob', 'bob/room', '{}', 1)",
            [],
        )
        .unwrap();
        P2pCore::init_schema(&db).unwrap();
        for id in ["accepted", "inflight", "unconfirmed", "incoming"] {
            let expected = if id == "accepted" {
                MessageState::Delivered
            } else {
                MessageState::Queued
            };
            assert_eq!(load_message_by_id(&db, id).unwrap().state, expected);
        }
    }
}
