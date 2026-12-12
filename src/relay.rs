use std::collections::{HashMap, HashSet};
use std::convert::Infallible;
use std::net::SocketAddr;
use std::path::PathBuf;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use anyhow::Result;
use axum::extract::{Path as AxumPath, Query, State};
use axum::http::{HeaderMap, StatusCode};
use axum::response::sse::{Event as SseEvent, KeepAlive, Sse};
use axum::response::{Html, IntoResponse, Response};
use axum::routing::{get, post};
use axum::{Json, Router};
use futures_util::Stream;
use rand::RngCore;
use rusqlite::{params, Connection as SqlConnection};
use serde::Deserialize;
use serde_json::{json, Value};
use sha2::{Digest, Sha256};
use tokio::sync::broadcast;
use tokio_stream::wrappers::BroadcastStream;
use tokio_stream::StreamExt;
use tokio_util::sync::CancellationToken;

use crate::p2p::{
    load_conversation_messages, load_conversation_row, load_message_by_id, query_inbox_rows,
    row_to_endpoint, row_to_message,
};
use crate::delivery::{self, Operation, Progress, RequestStatus, StatusQuery, Submission};
use crate::protocol::{
    is_valid_endpoint_id, is_valid_slug, normalize_handle, now_ms, parse_endpoint_id,
    AdvertiseEndpointInput, AuditEntry, ConversationDetail, ConversationState, Endpoint,
    EndpointPresence, EndpointStatus, InboxResponse, Message, MessageState, SendMessageInput,
    SendMessageResult, UpdateEndpointInput, UserInfo, WaitReplyResponse, WakeupEvent,
    DEFAULT_ENDPOINT_TTL_MS, MAX_MESSAGE_BYTES, VERSION,
};
use crate::thread_view::{PublishThreadViews, ThreadView, ThreadViewQuery, ThreadViews};

pub struct RelayOptions {
    pub host: String,
    pub port: u16,
    pub db_path: Option<PathBuf>,
    pub allow_dev_auth: bool,
    pub trust_tailscale_headers: bool,
    pub allowed_users: Vec<String>,
    pub rate_limit_per_minute: usize,
}

pub struct RunningRelay {
    pub url: String,
    pub port: u16,
    state: Arc<RelayState>,
    cancel: CancellationToken,
}

impl RunningRelay {
    pub fn create_token(&self, handle: &str, label: &str) -> String {
        let mut raw_bytes = [0u8; 24];
        rand::rng().fill_bytes(&mut raw_bytes);
        let raw = format!("hlw_{}", hex::encode(raw_bytes));
        let hash = sha256_hex(&raw);
        let db = self.state.db.lock().unwrap();
        let _ = db.execute(
            "INSERT INTO tokens (token_hash, handle, label, created_at) VALUES (?1, ?2, ?3, ?4)",
            params![hash, normalize_handle(handle), label, now_ms()],
        );
        raw
    }

    pub async fn close(self) {
        self.cancel.cancel();
    }
}

struct RelayState {
    thread_views: ThreadViews,
    db: Mutex<SqlConnection>,
    allow_dev_auth: bool,
    trust_tailscale_headers: bool,
    allowed_users: Option<HashSet<String>>,
    rate_limit: usize,
    rate_buckets: Mutex<HashMap<String, Vec<i64>>>,
    events_tx: broadcast::Sender<(Option<String>, WakeupEvent)>,
}

#[derive(Debug)]
struct RelayErr {
    status: StatusCode,
    code: String,
    message: String,
}

impl RelayErr {
    fn new(status: StatusCode, code: impl Into<String>, message: impl Into<String>) -> Self {
        Self {
            status,
            code: code.into(),
            message: message.into(),
        }
    }
}

impl From<delivery::Failure> for RelayErr {
    fn from((status, code, message): delivery::Failure) -> Self {
        Self::new(status, code, message)
    }
}

impl IntoResponse for RelayErr {
    fn into_response(self) -> Response {
        (
            self.status,
            Json(json!({ "error": { "code": self.code, "message": self.message } })),
        )
            .into_response()
    }
}

fn sha256_hex(s: &str) -> String {
    let mut h = Sha256::new();
    h.update(s.as_bytes());
    hex::encode(h.finalize())
}

fn gen_id(prefix: &str) -> String {
    let mut bytes = [0u8; 6];
    rand::rng().fill_bytes(&mut bytes);
    format!("{prefix}_{}", hex::encode(bytes))
}

impl RelayState {
    fn init_schema(db: &SqlConnection) -> Result<()> {
        db.execute_batch(&format!(
            "
            PRAGMA journal_mode = WAL;
            PRAGMA busy_timeout = 5000;

            CREATE TABLE IF NOT EXISTS users (
                handle TEXT PRIMARY KEY,
                login TEXT NOT NULL,
                display_name TEXT NOT NULL,
                created_at INTEGER NOT NULL,
                last_seen_at INTEGER NOT NULL
            );
            CREATE TABLE IF NOT EXISTS tokens (
                token_hash TEXT PRIMARY KEY,
                handle TEXT NOT NULL,
                label TEXT NOT NULL,
                created_at INTEGER NOT NULL
            );
            CREATE TABLE IF NOT EXISTS endpoints (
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
            CREATE INDEX IF NOT EXISTS idx_relay_inbox ON messages(to_endpoint, state, seq);
            CREATE INDEX IF NOT EXISTS idx_relay_conv ON messages(conversation_id, seq);
            CREATE INDEX IF NOT EXISTS idx_relay_approvals ON messages(to_user, state, seq);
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
            "
        ))?;
        delivery::init(db)?;
        Ok(())
    }

    fn authenticate(&self, headers: &HeaderMap) -> Result<UserInfo, RelayErr> {
        let enforce = |user: UserInfo| -> Result<UserInfo, RelayErr> {
            if let Some(ref allowed) = self.allowed_users {
                if !allowed.contains(&user.handle) {
                    return Err(RelayErr::new(
                        StatusCode::FORBIDDEN,
                        "user_not_allowed",
                        format!("Account \"{}\" is not enabled on this Hallway relay.", user.handle),
                    ));
                }
            }
            let db = self.db.lock().unwrap();
            let now = now_ms();
            let _ = db.execute(
                "INSERT INTO users (handle, login, display_name, created_at, last_seen_at)
                 VALUES (?1, ?2, ?3, ?4, ?4)
                 ON CONFLICT(handle) DO UPDATE SET
                   login = excluded.login,
                   display_name = excluded.display_name,
                   last_seen_at = excluded.last_seen_at",
                params![&user.handle, &user.login, &user.display_name, now],
            );
            Ok(user)
        };

        if self.trust_tailscale_headers {
            if let Some(ts_login) = headers
                .get("tailscale-user-login")
                .and_then(|v| v.to_str().ok())
                .map(str::trim)
                .filter(|s| !s.is_empty())
            {
                let handle = normalize_handle(ts_login);
                let display = headers
                    .get("tailscale-user-name")
                    .and_then(|v| v.to_str().ok())
                    .map(str::trim)
                    .filter(|s| !s.is_empty())
                    .unwrap_or(&handle)
                    .to_string();
                return enforce(UserInfo {
                    handle,
                    login: ts_login.to_string(),
                    display_name: display,
                    auth_method: "tailscale".to_string(),
                });
            }
        }

        if let Some(auth) = headers.get("authorization").and_then(|v| v.to_str().ok()) {
            if let Some(raw) = auth
                .strip_prefix("Bearer ")
                .or_else(|| auth.strip_prefix("bearer "))
                .map(str::trim)
                .filter(|s| !s.is_empty())
            {
                let hash = sha256_hex(raw);
                let found: Option<(String, Option<String>, Option<String>)> = {
                    let db = self.db.lock().unwrap();
                    db.query_row(
                        "SELECT t.handle, u.login, u.display_name
                         FROM tokens t LEFT JOIN users u ON u.handle = t.handle
                         WHERE t.token_hash = ?1",
                        params![hash],
                        |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)),
                    )
                    .ok()
                };
                let Some((handle, login, display)) = found else {
                    return Err(RelayErr::new(
                        StatusCode::UNAUTHORIZED,
                        "invalid_token",
                        "Invalid bearer token",
                    ));
                };
                return enforce(UserInfo {
                    login: login.unwrap_or_else(|| handle.clone()),
                    display_name: display.unwrap_or_else(|| handle.clone()),
                    handle,
                    auth_method: "bearer".to_string(),
                });
            }
        }

        if self.allow_dev_auth {
            if let Some(dev) = headers
                .get("x-hallway-dev-user")
                .and_then(|v| v.to_str().ok())
                .map(str::trim)
                .filter(|s| !s.is_empty())
            {
                let handle = normalize_handle(dev);
                return enforce(UserInfo {
                    login: format!("{handle}@dev"),
                    display_name: handle.clone(),
                    handle,
                    auth_method: "dev".to_string(),
                });
            }
        }

        Err(RelayErr::new(
            StatusCode::UNAUTHORIZED,
            "unauthenticated",
            "Authentication required. Connect via Tailscale Serve or supply a Bearer token.",
        ))
    }

    fn check_rate(&self, handle: &str) -> Result<(), RelayErr> {
        let now = now_ms();
        let cutoff = now - 60_000;
        let mut buckets = self.rate_buckets.lock().unwrap();
        let entry = buckets.entry(handle.to_string()).or_default();
        entry.retain(|ts| *ts >= cutoff);
        if entry.len() >= self.rate_limit {
            return Err(RelayErr::new(
                StatusCode::TOO_MANY_REQUESTS,
                "rate_limited",
                "Message rate limit exceeded; try again shortly",
            ));
        }
        entry.push(now);
        Ok(())
    }

    fn get_endpoint(&self, id: &str) -> Option<Endpoint> {
        let db = self.db.lock().unwrap();
        db.query_row(
            "SELECT id, owner, slug, title, description, agent_kind, machine, project, branch,
                    status, status_note, allowlist_json, mode, last_seen_at, ttl_ms, created_at, updated_at
             FROM endpoints WHERE id = ?1",
            params![id],
            |r| row_to_endpoint(r, now_ms(), true),
        )
        .ok()
    }

    fn list_endpoints(
        &self,
        owner: Option<&str>,
        q: Option<&str>,
        include_offline: bool,
    ) -> Vec<Endpoint> {
        let db = self.db.lock().unwrap();
        let now = now_ms();
        let mut stmt = db
            .prepare(
                "SELECT id, owner, slug, title, description, agent_kind, machine, project, branch,
                        status, status_note, allowlist_json, mode, last_seen_at, ttl_ms, created_at, updated_at
                 FROM endpoints ORDER BY updated_at DESC",
            )
            .unwrap();
        let mut eps: Vec<Endpoint> = stmt
            .query_map([], |r| row_to_endpoint(r, now, true))
            .unwrap()
            .filter_map(Result::ok)
            .collect();
        if let Some(o) = owner {
            eps.retain(|e| e.owner == o);
        }
        if !include_offline {
            eps.retain(|e| e.presence == EndpointPresence::Online);
        }
        if let Some(needle) = q {
            let n = needle.to_ascii_lowercase();
            eps.retain(|e| {
                e.id.to_ascii_lowercase().contains(&n)
                    || e.title.to_ascii_lowercase().contains(&n)
                    || e.description.to_ascii_lowercase().contains(&n)
                    || e.project.to_ascii_lowercase().contains(&n)
                    || e.branch.to_ascii_lowercase().contains(&n)
                    || e.status_note.to_ascii_lowercase().contains(&n)
            });
        }
        eps
    }

    fn send_message_internal(
        &self,
        from_user: &str,
        input: SendMessageInput,
        operation_id: Option<String>,
    ) -> Result<SendMessageResult, RelayErr> {
        let operation = Operation::new(from_user, operation_id, &input)?;
        if input.body.is_empty() {
            return Err(RelayErr::new(
                StatusCode::BAD_REQUEST,
                "validation_error",
                "Message body cannot be empty",
            ));
        }
        if input.body.len() > MAX_MESSAGE_BYTES {
            return Err(RelayErr::new(
                StatusCode::PAYLOAD_TOO_LARGE,
                "message_too_large",
                format!("Message body exceeds {MAX_MESSAGE_BYTES} bytes"),
            ));
        }
        if !is_valid_endpoint_id(&input.to_endpoint) {
            return Err(RelayErr::new(
                StatusCode::BAD_REQUEST,
                "validation_error",
                "Target must be <owner>/<slug>",
            ));
        }

        let from_endpoint = input
            .from_endpoint
            .unwrap_or_else(|| format!("{from_user}/_adhoc"));
        let (from_owner, _) = parse_endpoint_id(&from_endpoint)
            .map_err(|m| RelayErr::new(StatusCode::BAD_REQUEST, "validation_error", m))?;
        if from_owner != from_user {
            return Err(RelayErr::new(
                StatusCode::FORBIDDEN,
                "invalid_from_endpoint",
                format!("fromEndpoint \"{from_endpoint}\" must belong to \"{from_user}\""),
            ));
        }
        let (to_owner, to_slug) = parse_endpoint_id(&input.to_endpoint)
            .map_err(|m| RelayErr::new(StatusCode::BAD_REQUEST, "validation_error", m))?;

        let target_ep = self.get_endpoint(&input.to_endpoint);

        let (existing_conv, has_reply_grant) = {
            let db = self.db.lock().unwrap();
            let conv = if let Some(ref cid) = input.conversation_id {
                let c = load_conversation_row(&db, cid).map_err(|_| {
                    RelayErr::new(
                        StatusCode::NOT_FOUND,
                        "conversation_not_found",
                        format!("Conversation {cid} not found"),
                    )
                })?;
                if c.initiator_user != from_user && c.target_user != from_user {
                    return Err(RelayErr::new(
                        StatusCode::FORBIDDEN,
                        "forbidden",
                        format!("You are not a participant in conversation {cid}"),
                    ));
                }
                if c.state == ConversationState::Closed {
                    return Err(RelayErr::new(
                        StatusCode::CONFLICT,
                        "conversation_closed",
                        format!("Conversation {} is closed", c.id),
                    ));
                }
                Some(c)
            } else {
                None
            };
            let grant = if let Some(ref c) = conv {
                db.query_row(
                    "SELECT 1 FROM reply_grants WHERE conversation_id = ?1 AND granted_user = ?2 AND target_endpoint = ?3",
                    params![&c.id, from_user, &input.to_endpoint],
                    |_| Ok(()),
                )
                .is_ok()
            } else {
                false
            };
            (conv, grant)
        };

        if target_ep.is_none() && !(existing_conv.is_some() && has_reply_grant && to_slug == "_adhoc") {
            return Err(RelayErr::new(
                StatusCode::NOT_FOUND,
                "endpoint_not_found",
                format!("Target endpoint {} is not advertised", input.to_endpoint),
            ));
        }

        let to_user = target_ep
            .as_ref()
            .map(|e| e.owner.as_str())
            .unwrap_or(to_owner);
        let allowlist = target_ep
            .as_ref()
            .map(|e| e.allowlist.clone())
            .unwrap_or_default();
        let allowed = from_user == to_user
            || allowlist.iter().any(|u| u == "*" || u == from_user)
            || has_reply_grant;
        let msg_state = if allowed {
            MessageState::Queued
        } else {
            MessageState::PendingApproval
        };

        let now = now_ms();
        let conv_id = existing_conv
            .as_ref()
            .map(|c| c.id.clone())
            .unwrap_or_else(|| gen_id("conv"));
        let msg_id = gen_id("msg");

        let (saved_msg, saved_conv) = {
            let mut db = self.db.lock().unwrap();
            let tx = db.transaction().map_err(|e| {
                RelayErr::new(StatusCode::INTERNAL_SERVER_ERROR, "db_error", e.to_string())
            })?;
            if let Some(saved) = operation.claim(&tx, &msg_id, target_ep.as_ref())? {
                return Ok(saved);
            }
            if existing_conv.is_none() {
                let init_turns = if msg_state == MessageState::Queued { 1 } else { 0 };
                tx.execute(
                    "INSERT INTO conversations (
                        id, initiator_user, initiator_endpoint, target_user, target_endpoint,
                        turn_count, state, created_at, updated_at
                     ) VALUES (?1, ?2, ?3, ?4, ?5, ?6, 'open', ?7, ?7)",
                    params![
                        &conv_id,
                        from_user,
                        &from_endpoint,
                        to_user,
                        &input.to_endpoint,
                        init_turns,
                        now
                    ],
                ).map_err(delivery::db_error)?;
            } else if let Some(ref c) = existing_conv {
                if msg_state == MessageState::Queued {
                    tx.execute(
                        "UPDATE conversations SET turn_count = turn_count + 1, state = 'open', updated_at = ?1 WHERE id = ?2",
                        params![now, &c.id],
                    ).map_err(delivery::db_error)?;
                } else {
                    tx.execute(
                        "UPDATE conversations SET updated_at = ?1 WHERE id = ?2",
                        params![now, &c.id],
                    ).map_err(delivery::db_error)?;
                }
            }
            tx.execute(
                "INSERT OR IGNORE INTO reply_grants (conversation_id, granted_user, target_endpoint, created_at)
                 VALUES (?1, ?2, ?3, ?4)",
                params![&conv_id, to_user, &from_endpoint, now],
            ).map_err(delivery::db_error)?;
            tx.execute(
                "INSERT INTO messages (
                    id, conversation_id, from_user, from_endpoint, to_user, to_endpoint,
                    body, reply_to, state, created_at, updated_at, acked_at
                 ) VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?10, NULL)",
                params![
                    &msg_id,
                    &conv_id,
                    from_user,
                    &from_endpoint,
                    to_user,
                    &input.to_endpoint,
                    &input.body,
                    &input.reply_to,
                    msg_state.as_str(),
                    now
                ],
            ).map_err(delivery::db_error)?;
            tx.execute(
                "INSERT INTO audit (event_type, actor, endpoint_id, conversation_id, message_id, detail_json, created_at)
                 VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7)",
                params![
                    if msg_state == MessageState::Queued {
                        "message.queued"
                    } else {
                        "message.pending-approval"
                    },
                    from_user,
                    &input.to_endpoint,
                    &conv_id,
                    &msg_id,
                    json!({ "fromEndpoint": from_endpoint }).to_string(),
                    now
                ],
            ).map_err(delivery::db_error)?;
            tx.commit().map_err(|e| {
                RelayErr::new(StatusCode::INTERNAL_SERVER_ERROR, "db_error", e.to_string())
            })?;
            (
                load_message_by_id(&db, &msg_id).unwrap(),
                load_conversation_row(&db, &conv_id).unwrap(),
            )
        };

        let _ = self.events_tx.send((
            Some(saved_msg.to_user.clone()),
            WakeupEvent {
                event_type: if msg_state == MessageState::Queued {
                    "message.queued".to_string()
                } else {
                    "message.pending-approval".to_string()
                },
                seq: Some(saved_msg.seq),
                endpoint_id: Some(saved_msg.to_endpoint.clone()),
                conversation_id: Some(saved_msg.conversation_id.clone()),
                message_id: Some(saved_msg.id.clone()),
            },
        ));

        Ok(SendMessageResult {
            message: saved_msg,
            conversation: saved_conv,
            target_presence: target_ep
                .as_ref()
                .map(|e| e.presence)
                .unwrap_or(EndpointPresence::Online),
            target_status: target_ep
                .as_ref()
                .map(|e| e.status)
                .unwrap_or(EndpointStatus::Idle),
            requires_approval: msg_state == MessageState::PendingApproval,
        })
    }
}

pub async fn start_relay_server(opts: RelayOptions) -> Result<RunningRelay> {
    let db = match &opts.db_path {
        Some(path) => {
            if let Some(parent) = path.parent() {
                std::fs::create_dir_all(parent)?;
            }
            SqlConnection::open(path)?
        }
        None => SqlConnection::open_in_memory()?,
    };
    RelayState::init_schema(&db)?;

    let allowed_users = if opts.allowed_users.is_empty() {
        None
    } else {
        Some(
            opts.allowed_users
                .into_iter()
                .map(|u| normalize_handle(&u))
                .collect(),
        )
    };

    let (events_tx, _) = broadcast::channel(512);
    let state = Arc::new(RelayState {
        thread_views: ThreadViews::default(),
        db: Mutex::new(db),
        allow_dev_auth: opts.allow_dev_auth,
        trust_tailscale_headers: opts.trust_tailscale_headers,
        allowed_users,
        rate_limit: opts.rate_limit_per_minute.max(1),
        rate_buckets: Mutex::new(HashMap::new()),
        events_tx,
    });

    let app = Router::new()
        .route("/healthz", get(r_healthz))
        .route("/", get(r_directory_html))
        .route("/v1/whoami", get(r_whoami))
        .route("/v1/events", get(r_events))
        .route(
            "/v1/endpoints",
            get(r_list_endpoints).post(r_advertise_endpoint),
        )
        .route(
            "/v1/endpoints/{owner}/{slug}",
            get(r_get_endpoint)
                .patch(r_update_endpoint)
                .delete(r_delete_endpoint),
        )
        .route(
            "/v1/thread-views/{owner}/{slug}",
            get(r_thread_view).put(r_publish_thread_views),
        )
        .route("/v1/attention", get(r_attention))
        .route("/v1/operations/{id}", get(r_submission))
        .route("/v1/messages/{id}/status", get(r_request_status).patch(r_report_status))
        .route("/v1/messages", post(r_send_message).put(r_send_message))
        .route("/v1/messages/{id}/reply", post(r_reply_message).put(r_reply_message))
        .route("/v1/messages/{id}/ack", post(r_ack_message))
        .route("/v1/messages/{id}/approve", post(r_approve_message))
        .route("/v1/messages/{id}/reject", post(r_reject_message))
        .route("/v1/inbox/{owner}/{slug}", get(r_get_inbox))
        .route("/v1/approvals", get(r_list_approvals))
        .route("/v1/conversations/{id}", get(r_get_conversation))
        .route("/v1/conversations/{id}/wait", get(r_wait_conversation))
        .route("/v1/audit", get(r_list_audit))
        .with_state(state.clone());

    let addr: SocketAddr = format!("{}:{}", opts.host, opts.port).parse()?;
    let listener = tokio::net::TcpListener::bind(addr).await?;
    let port = listener.local_addr()?.port();
    let url = format!("http://{}:{port}", opts.host);

    let cancel = CancellationToken::new();
    let c = cancel.clone();
    tokio::spawn(async move {
        let _ = axum::serve(listener, app)
            .with_graceful_shutdown(async move { c.cancelled().await })
            .await;
    });

    Ok(RunningRelay {
        url,
        port,
        state,
        cancel,
    })
}

async fn r_healthz() -> impl IntoResponse {
    Json(json!({ "ok": true, "version": VERSION, "mode": "relay" }))
}

async fn r_directory_html(
    State(st): State<Arc<RelayState>>,
    headers: HeaderMap,
) -> Result<Html<String>, RelayErr> {
    let user = st.authenticate(&headers)?;
    let eps = st.list_endpoints(None, None, true);
    let rows: String = eps
        .iter()
        .map(|e| {
            format!(
                "<tr><td><code>{}</code></td><td>{}</td><td>{}</td><td>{}</td><td>{}</td></tr>",
                html_escape(&e.id),
                html_escape(e.presence.as_str()),
                html_escape(e.mode.as_str()),
                html_escape(&e.title),
                html_escape(&e.status_note)
            )
        })
        .collect();
    Ok(Html(format!(
        "<!doctype html><html><head><meta charset='utf-8'><title>Hallway Directory</title>\
         <style>body{{font-family:system-ui,sans-serif;max-width:900px;margin:2rem auto;padding:0 1rem;background:#0d1117;color:#e6edf3}}\
         table{{width:100%;border-collapse:collapse}}th,td{{text-align:left;padding:0.6rem;border-bottom:1px solid #30363d}}</style></head>\
         <body><h1>Hallway Directory</h1><p>Signed in as <strong>{}</strong> ({})</p>\
         <table><thead><tr><th>Endpoint</th><th>Presence</th><th>Mode</th><th>Title</th><th>Status Note</th></tr></thead>\
         <tbody>{}</tbody></table></body></html>",
        html_escape(&user.handle),
        html_escape(&user.auth_method),
        if rows.is_empty() {
            "<tr><td colspan='5'>No advertised agents yet.</td></tr>".to_string()
        } else {
            rows
        }
    )))
}

fn html_escape(s: &str) -> String {
    s.replace('&', "&amp;")
        .replace('<', "&lt;")
        .replace('>', "&gt;")
        .replace('"', "&quot;")
}

async fn r_whoami(
    State(st): State<Arc<RelayState>>,
    headers: HeaderMap,
) -> Result<Json<UserInfo>, RelayErr> {
    Ok(Json(st.authenticate(&headers)?))
}

#[derive(Deserialize)]
struct EventsQ {
    endpoint: Option<String>,
}

async fn r_events(
    State(st): State<Arc<RelayState>>,
    headers: HeaderMap,
    Query(q): Query<EventsQ>,
) -> Result<Sse<impl Stream<Item = Result<SseEvent, Infallible>>>, RelayErr> {
    let user = st.authenticate(&headers)?;
    let rx = st.events_tx.subscribe();
    let filter_ep = q.endpoint;
    let stream = BroadcastStream::new(rx).filter_map(move |item| match item {
        Ok((target_user, evt)) => {
            if let Some(ref tu) = target_user {
                if tu != &user.handle {
                    return None;
                }
            }
            if let (Some(want), Some(got)) = (&filter_ep, &evt.endpoint_id) {
                if want != got {
                    return None;
                }
            }
            Some(Ok(
                SseEvent::default().data(serde_json::to_string(&evt).unwrap_or_default())
            ))
        }
        Err(_) => None,
    });
    Ok(Sse::new(stream).keep_alive(KeepAlive::new().interval(Duration::from_secs(20))))
}

#[derive(Deserialize)]
struct EpListQ {
    owner: Option<String>,
    q: Option<String>,
    include_offline: Option<String>,
}

async fn r_list_endpoints(
    State(st): State<Arc<RelayState>>,
    headers: HeaderMap,
    Query(q): Query<EpListQ>,
) -> Result<Json<Value>, RelayErr> {
    st.authenticate(&headers)?;
    let inc = q
        .include_offline
        .as_deref()
        .map(|v| v != "0" && v != "false")
        .unwrap_or(true);
    Ok(Json(json!({
        "endpoints": st.list_endpoints(q.owner.as_deref(), q.q.as_deref(), inc)
    })))
}

async fn r_advertise_endpoint(
    State(st): State<Arc<RelayState>>,
    headers: HeaderMap,
    Json(input): Json<AdvertiseEndpointInput>,
) -> Result<Json<Value>, RelayErr> {
    let user = st.authenticate(&headers)?;
    if !is_valid_slug(&input.slug) || input.title.trim().is_empty() {
        return Err(RelayErr::new(
            StatusCode::BAD_REQUEST,
            "validation_error",
            "Invalid slug or title",
        ));
    }
    let id = format!("{}/{}", user.handle, input.slug);
    let now = now_ms();
    let mut allowlist: Vec<String> = input
        .allowlist
        .into_iter()
        .map(|s| s.trim().to_ascii_lowercase())
        .filter(|s| !s.is_empty())
        .collect();
    allowlist.sort();
    allowlist.dedup();
    let allow_json = serde_json::to_string(&allowlist).unwrap();
    let existing = st.get_endpoint(&id).is_some();
    {
        let db = st.db.lock().unwrap();
        if existing {
            let _ = db.execute(
                "UPDATE endpoints SET
                    title=?1, description=?2, agent_kind=?3, machine=?4, project=?5, branch=?6,
                    status=?7, status_note=?8, allowlist_json=?9, mode=?10,
                    last_seen_at=?11, ttl_ms=?12, updated_at=?11
                 WHERE id=?13",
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
                "INSERT INTO endpoints (
                    id, owner, slug, title, description, agent_kind, machine, project, branch,
                    status, status_note, allowlist_json, mode, last_seen_at, ttl_ms, created_at, updated_at
                 ) VALUES (?1,?2,?3,?4,?5,?6,?7,?8,?9,?10,?11,?12,?13,?14,?15,?14,?14)",
                params![
                    &id,
                    &user.handle,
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
    }
    let ep = st.get_endpoint(&id).unwrap();
    let _ = st.events_tx.send((
        None,
        WakeupEvent {
            event_type: "endpoint.updated".to_string(),
            seq: None,
            endpoint_id: Some(id),
            conversation_id: None,
            message_id: None,
        },
    ));
    Ok(Json(json!({ "endpoint": ep })))
}

async fn r_publish_thread_views(
    State(st): State<Arc<RelayState>>,
    headers: HeaderMap,
    AxumPath((owner, slug)): AxumPath<(String, String)>,
    Json(input): Json<PublishThreadViews>,
) -> Result<StatusCode, RelayErr> {
    let user = st.authenticate(&headers)?;
    if owner != user.handle {
        return Err(RelayErr::new(
            StatusCode::FORBIDDEN,
            "forbidden",
            "You do not own this endpoint",
        ));
    }
    let endpoint = st.get_endpoint(&format!("{owner}/{slug}")).ok_or_else(|| {
        RelayErr::new(
            StatusCode::NOT_FOUND,
            "endpoint_not_found",
            "Endpoint not found",
        )
    })?;
    if input.grants.iter().any(|grant| grant.peer_id.is_some()) {
        return Err(RelayErr::new(
            StatusCode::BAD_REQUEST,
            "invalid_view",
            "Use the authenticated relay identity for this endpoint",
        ));
    }
    st.thread_views
        .publish(&endpoint, input)
        .map_err(|error| RelayErr::new(StatusCode::BAD_REQUEST, "invalid_view", error))?;
    Ok(StatusCode::NO_CONTENT)
}

async fn r_thread_view(
    State(st): State<Arc<RelayState>>,
    headers: HeaderMap,
    AxumPath((owner, slug)): AxumPath<(String, String)>,
    Query(query): Query<ThreadViewQuery>,
) -> Result<Json<ThreadView>, RelayErr> {
    let user = st.authenticate(&headers)?;
    let view =
        st.get_endpoint(&format!("{owner}/{slug}"))
            .map_or(ThreadView::Unavailable, |endpoint| {
                st.thread_views
                    .read(&endpoint, &user.handle, None, query.after.as_deref())
            });
    Ok(Json(view))
}

async fn r_get_endpoint(
    State(st): State<Arc<RelayState>>,
    headers: HeaderMap,
    AxumPath((owner, slug)): AxumPath<(String, String)>,
) -> Result<Json<Value>, RelayErr> {
    st.authenticate(&headers)?;
    let id = format!("{owner}/{slug}");
    let ep = st.get_endpoint(&id).ok_or_else(|| {
        RelayErr::new(
            StatusCode::NOT_FOUND,
            "endpoint_not_found",
            format!("Endpoint {id} not found"),
        )
    })?;
    Ok(Json(json!({ "endpoint": ep })))
}

async fn r_update_endpoint(
    State(st): State<Arc<RelayState>>,
    headers: HeaderMap,
    AxumPath((owner, slug)): AxumPath<(String, String)>,
    Json(patch): Json<UpdateEndpointInput>,
) -> Result<Json<Value>, RelayErr> {
    let user = st.authenticate(&headers)?;
    let id = format!("{owner}/{slug}");
    if owner != user.handle {
        return Err(RelayErr::new(
            StatusCode::FORBIDDEN,
            "forbidden",
            format!("You do not own endpoint {id}"),
        ));
    }
    let existing = st.get_endpoint(&id).ok_or_else(|| {
        RelayErr::new(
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
        let db = st.db.lock().unwrap();
        let _ = db.execute(
            "UPDATE endpoints SET
                title=?1, description=?2, agent_kind=?3, machine=?4, project=?5, branch=?6,
                status=?7, status_note=?8, allowlist_json=?9, mode=?10,
                last_seen_at=?11, ttl_ms=?12, updated_at=?11
             WHERE id=?13",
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
    let ep = st.get_endpoint(&id).unwrap();
    Ok(Json(json!({ "endpoint": ep })))
}

async fn r_delete_endpoint(
    State(st): State<Arc<RelayState>>,
    headers: HeaderMap,
    AxumPath((owner, slug)): AxumPath<(String, String)>,
) -> Result<Json<Value>, RelayErr> {
    let user = st.authenticate(&headers)?;
    let id = format!("{owner}/{slug}");
    if owner != user.handle {
        return Err(RelayErr::new(
            StatusCode::FORBIDDEN,
            "forbidden",
            format!("You do not own endpoint {id}"),
        ));
    }
    if st.get_endpoint(&id).is_none() {
        return Err(RelayErr::new(
            StatusCode::NOT_FOUND,
            "endpoint_not_found",
            format!("Endpoint {id} not found"),
        ));
    }
    let db = st.db.lock().unwrap();
    let _ = db.execute("DELETE FROM endpoints WHERE id = ?1", params![&id]);
    st.thread_views.remove(&id);
    Ok(Json(json!({ "ok": true })))
}

async fn r_submission(
    State(st): State<Arc<RelayState>>,
    headers: HeaderMap,
    AxumPath(op): AxumPath<String>,
) -> Result<Json<delivery::SavedSubmission>, RelayErr> {
    let user = st.authenticate(&headers)?;
    let db = st.db.lock().unwrap();
    Ok(Json(delivery::find_submission(&db, &user.handle, &op)?))
}

async fn r_attention(
    State(st): State<Arc<RelayState>>,
    headers: HeaderMap,
    Query(query): Query<StatusQuery>,
) -> Result<Json<Vec<delivery::Attention>>, RelayErr> {
    let user = st.authenticate(&headers)?;
    let db = st.db.lock().unwrap();
    Ok(Json(delivery::attention(&db, &user.handle, query)?))
}

async fn r_request_status(
    State(st): State<Arc<RelayState>>,
    headers: HeaderMap,
    AxumPath(id): AxumPath<String>,
    Query(query): Query<StatusQuery>,
) -> Result<Json<RequestStatus>, RelayErr> {
    let user = st.authenticate(&headers)?;
    let db = st.db.lock().unwrap();
    Ok(Json(delivery::status(&db, &user.handle, &id, query)?))
}

async fn r_report_status(
    State(st): State<Arc<RelayState>>,
    headers: HeaderMap,
    AxumPath(id): AxumPath<String>,
    Json(update): Json<Progress>,
) -> Result<StatusCode, RelayErr> {
    let user = st.authenticate(&headers)?;
    if let Some(m) = delivery::report(&st.db.lock().unwrap(), &user.handle, &id, update)? {
        let _ = st.events_tx.send((Some(m.from_user), WakeupEvent {
            event_type: "task.updated".into(),
            seq: Some(m.seq), endpoint_id: Some(m.from_endpoint),
            conversation_id: Some(m.conversation_id), message_id: Some(m.id),
        }));
    }
    Ok(StatusCode::NO_CONTENT)
}

async fn r_send_message(
    State(st): State<Arc<RelayState>>,
    headers: HeaderMap,
    Json(input): Json<Submission>,
) -> Result<(StatusCode, Json<SendMessageResult>), RelayErr> {
    let user = st.authenticate(&headers)?;
    st.check_rate(&user.handle)?;
    let res = st.send_message_internal(&user.handle, input.message, input.operation_id)?;
    Ok((StatusCode::CREATED, Json(res)))
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct ReplyIn {
    operation_id: Option<String>,
    body: String,
    from_endpoint: Option<String>,
}

async fn r_reply_message(
    State(st): State<Arc<RelayState>>,
    headers: HeaderMap,
    AxumPath(msg_id): AxumPath<String>,
    Json(input): Json<ReplyIn>,
) -> Result<(StatusCode, Json<SendMessageResult>), RelayErr> {
    let user = st.authenticate(&headers)?;
    st.check_rate(&user.handle)?;
    let orig = {
        let db = st.db.lock().unwrap();
        load_message_by_id(&db, &msg_id).map_err(|_| {
            RelayErr::new(
                StatusCode::NOT_FOUND,
                "message_not_found",
                format!("Message {msg_id} not found"),
            )
        })?
    };
    if orig.to_user != user.handle && orig.from_user != user.handle {
        return Err(RelayErr::new(
            StatusCode::FORBIDDEN,
            "forbidden",
            "Not authorized to reply to this message",
        ));
    }
    let reply_from = input.from_endpoint.unwrap_or_else(|| {
        if orig.to_user == user.handle {
            orig.to_endpoint.clone()
        } else {
            orig.from_endpoint.clone()
        }
    });
    let reply_to_ep = if orig.to_user == user.handle {
        orig.from_endpoint
    } else {
        orig.to_endpoint
    };
    let res = st.send_message_internal(
        &user.handle,
        SendMessageInput {
            to_endpoint: reply_to_ep,
            from_endpoint: Some(reply_from),
            conversation_id: Some(orig.conversation_id),
            reply_to: Some(orig.id),
            body: input.body,
        },
        input.operation_id,
    )?;
    Ok((StatusCode::CREATED, Json(res)))
}

async fn r_ack_message(
    State(st): State<Arc<RelayState>>,
    headers: HeaderMap,
    AxumPath(msg_id): AxumPath<String>,
) -> Result<Json<Value>, RelayErr> {
    let user = st.authenticate(&headers)?;
    let db = st.db.lock().unwrap();
    let msg = load_message_by_id(&db, &msg_id).map_err(|_| {
        RelayErr::new(
            StatusCode::NOT_FOUND,
            "message_not_found",
            format!("Message {msg_id} not found"),
        )
    })?;
    if msg.to_user != user.handle {
        return Err(RelayErr::new(
            StatusCode::FORBIDDEN,
            "forbidden",
            "Only recipient can ack",
        ));
    }
    if matches!(
        msg.state,
        MessageState::PendingApproval | MessageState::Rejected
    ) {
        return Err(RelayErr::new(
            StatusCode::CONFLICT,
            "invalid_state",
            "Cannot ack message in current state",
        ));
    }
    let now = now_ms();
    db.execute(
        "UPDATE messages SET state='acked', acked_at=COALESCE(acked_at, ?1), updated_at=?1 WHERE id=?2",
        params![now, &msg_id],
    ).map_err(delivery::db_error)?;
    Ok(Json(json!({ "message": load_message_by_id(&db, &msg_id).unwrap() })))
}

#[derive(Deserialize, Default)]
#[serde(rename_all = "camelCase")]
struct ApproveIn {
    #[serde(default)]
    add_to_allowlist: bool,
}

async fn r_approve_message(
    State(st): State<Arc<RelayState>>,
    headers: HeaderMap,
    AxumPath(msg_id): AxumPath<String>,
    body: Option<Json<ApproveIn>>,
) -> Result<Json<Value>, RelayErr> {
    let user = st.authenticate(&headers)?;
    let add = body.map(|b| b.add_to_allowlist).unwrap_or(false);
    let updated = {
        let mut db = st.db.lock().unwrap();
        let msg = load_message_by_id(&db, &msg_id).map_err(|_| {
            RelayErr::new(
                StatusCode::NOT_FOUND,
                "message_not_found",
                format!("Message {msg_id} not found"),
            )
        })?;
        if msg.to_user != user.handle || msg.state != MessageState::PendingApproval {
            return Err(RelayErr::new(
                StatusCode::CONFLICT,
                "invalid_state",
                "Message is not pending your approval",
            ));
        }
        let conv = load_conversation_row(&db, &msg.conversation_id).unwrap();
        let now = now_ms();
        let tx = db.transaction().unwrap();
        let _ = tx.execute(
            "UPDATE messages SET state='queued', updated_at=?1 WHERE id=?2",
            params![now, &msg_id],
        );
        let next_count = conv.turn_count + 1;
        let next_state = "open";
        let _ = tx.execute(
            "UPDATE conversations SET turn_count=?1, state=?2, updated_at=?3 WHERE id=?4",
            params![next_count, next_state, now, &conv.id],
        );
        let _ = tx.execute(
            "INSERT OR IGNORE INTO reply_grants (conversation_id, granted_user, target_endpoint, created_at)
             VALUES (?1,?2,?3,?4)",
            params![&conv.id, &msg.from_user, &msg.to_endpoint, now],
        );
        if add {
            if let Ok(aj) = tx.query_row::<String, _, _>(
                "SELECT allowlist_json FROM endpoints WHERE id=?1",
                params![&msg.to_endpoint],
                |r| r.get(0),
            ) {
                let mut list: Vec<String> = serde_json::from_str(&aj).unwrap_or_default();
                if !list.contains(&msg.from_user) && !list.iter().any(|x| x == "*") {
                    list.push(msg.from_user.clone());
                    let _ = tx.execute(
                        "UPDATE endpoints SET allowlist_json=?1, updated_at=?2 WHERE id=?3",
                        params![serde_json::to_string(&list).unwrap(), now, &msg.to_endpoint],
                    );
                }
            }
        }
        tx.commit().unwrap();
        load_message_by_id(&db, &msg_id).unwrap()
    };
    let _ = st.events_tx.send((
        Some(updated.to_user.clone()),
        WakeupEvent {
            event_type: "message.approved".to_string(),
            seq: Some(updated.seq),
            endpoint_id: Some(updated.to_endpoint.clone()),
            conversation_id: Some(updated.conversation_id.clone()),
            message_id: Some(updated.id.clone()),
        },
    ));
    Ok(Json(json!({ "message": updated })))
}

async fn r_reject_message(
    State(st): State<Arc<RelayState>>,
    headers: HeaderMap,
    AxumPath(msg_id): AxumPath<String>,
) -> Result<Json<Value>, RelayErr> {
    let user = st.authenticate(&headers)?;
    let db = st.db.lock().unwrap();
    let msg = load_message_by_id(&db, &msg_id).map_err(|_| {
        RelayErr::new(
            StatusCode::NOT_FOUND,
            "message_not_found",
            format!("Message {msg_id} not found"),
        )
    })?;
    if msg.to_user != user.handle || msg.state != MessageState::PendingApproval {
        return Err(RelayErr::new(
            StatusCode::CONFLICT,
            "invalid_state",
            "Message is not pending your approval",
        ));
    }
    db.execute(
        "UPDATE messages SET state='rejected', updated_at=?1 WHERE id=?2",
        params![now_ms(), &msg_id],
    ).map_err(delivery::db_error)?;
    let _ = st.events_tx.send((Some(msg.from_user), WakeupEvent {
        event_type: "message.receipt".into(), seq: Some(msg.seq),
        endpoint_id: Some(msg.from_endpoint), conversation_id: Some(msg.conversation_id),
        message_id: Some(msg.id),
    }));
    Ok(Json(json!({ "message": load_message_by_id(&db, &msg_id).unwrap() })))
}

#[derive(Deserialize)]
struct InboxQ {
    after_seq: Option<i64>,
    include_acked: Option<String>,
    limit: Option<i64>,
    wait_ms: Option<u64>,
}

async fn r_get_inbox(
    State(st): State<Arc<RelayState>>,
    headers: HeaderMap,
    AxumPath((owner, slug)): AxumPath<(String, String)>,
    Query(q): Query<InboxQ>,
) -> Result<Json<InboxResponse>, RelayErr> {
    let user = st.authenticate(&headers)?;
    let endpoint_id = format!("{owner}/{slug}");
    if owner != user.handle {
        return Err(RelayErr::new(
            StatusCode::FORBIDDEN,
            "forbidden",
            format!("You do not own inbox {endpoint_id}"),
        ));
    }
    let after_seq = q.after_seq.unwrap_or(0);
    let include_acked = q.include_acked.as_deref() == Some("1");
    let limit = q.limit.unwrap_or(50).clamp(1, 200);
    let wait_ms = q.wait_ms.unwrap_or(0).min(25_000);

    let mut rx = st.events_tx.subscribe();
    let mut inbox = {
        let db = st.db.lock().unwrap();
        query_inbox_rows(&db, &endpoint_id, after_seq, include_acked, limit)
    };
    if inbox.messages.is_empty() && wait_ms > 0 {
        let deadline = tokio::time::Instant::now() + Duration::from_millis(wait_ms);
        while inbox.messages.is_empty() && tokio::time::Instant::now() < deadline {
            let rem = deadline.saturating_duration_since(tokio::time::Instant::now());
            match tokio::time::timeout(rem, rx.recv()).await {
                Ok(Ok((_, evt)))
                    if evt.endpoint_id.as_deref() == Some(endpoint_id.as_str())
                        && (evt.event_type == "message.queued"
                            || evt.event_type == "message.approved") =>
                {
                    let db = st.db.lock().unwrap();
                    inbox = query_inbox_rows(&db, &endpoint_id, after_seq, include_acked, limit);
                }
                Ok(Ok(_)) => continue,
                _ => break,
            }
        }
    }
    Ok(Json(inbox))
}

#[derive(Deserialize)]
struct ApprovalsQ {
    endpoint: Option<String>,
}

async fn r_list_approvals(
    State(st): State<Arc<RelayState>>,
    headers: HeaderMap,
    Query(q): Query<ApprovalsQ>,
) -> Result<Json<Value>, RelayErr> {
    let user = st.authenticate(&headers)?;
    let db = st.db.lock().unwrap();
    let msgs: Vec<Message> = if let Some(ep) = q.endpoint {
        let mut stmt = db
            .prepare(
                "SELECT seq, id, conversation_id, from_user, from_endpoint, to_user, to_endpoint,
                        body, reply_to, state, created_at, updated_at, acked_at
                 FROM messages WHERE to_user=?1 AND to_endpoint=?2 AND state='pending-approval' ORDER BY seq ASC",
            )
            .unwrap();
        stmt.query_map(params![&user.handle, ep], row_to_message)
            .unwrap()
            .filter_map(Result::ok)
            .collect()
    } else {
        let mut stmt = db
            .prepare(
                "SELECT seq, id, conversation_id, from_user, from_endpoint, to_user, to_endpoint,
                        body, reply_to, state, created_at, updated_at, acked_at
                 FROM messages WHERE to_user=?1 AND state='pending-approval' ORDER BY seq ASC",
            )
            .unwrap();
        stmt.query_map(params![&user.handle], row_to_message)
            .unwrap()
            .filter_map(Result::ok)
            .collect()
    };
    Ok(Json(json!({ "messages": msgs })))
}

async fn r_get_conversation(
    State(st): State<Arc<RelayState>>,
    headers: HeaderMap,
    AxumPath(conv_id): AxumPath<String>,
    Query(q): Query<StatusQuery>,
) -> Result<Json<ConversationDetail>, RelayErr> {
    let user = st.authenticate(&headers)?;
    let db = st.db.lock().unwrap();
    let conv = load_conversation_row(&db, &conv_id).map_err(|_| {
        RelayErr::new(
            StatusCode::NOT_FOUND,
            "conversation_not_found",
            format!("Conversation {conv_id} not found"),
        )
    })?;
    if conv.initiator_user != user.handle && conv.target_user != user.handle {
        return Err(RelayErr::new(
            StatusCode::FORBIDDEN,
            "forbidden",
            "Not a participant in this conversation",
        ));
    }
    let messages = load_conversation_messages(&db, &conv_id, q.after_seq.unwrap_or(0));
    Ok(Json(ConversationDetail {
        conversation: conv,
        messages,
    }))
}

#[derive(Deserialize)]
struct WaitQ {
    after_seq: Option<i64>,
    reply_to: Option<String>,
    timeout_ms: Option<u64>,
}

async fn r_wait_conversation(
    State(st): State<Arc<RelayState>>,
    headers: HeaderMap,
    AxumPath(conv_id): AxumPath<String>,
    Query(q): Query<WaitQ>,
) -> Result<Json<WaitReplyResponse>, RelayErr> {
    let user = st.authenticate(&headers)?;
    let after_seq = q.after_seq.unwrap_or(0);
    let timeout_ms = q.timeout_ms.unwrap_or(30_000).min(60_000);

    let find_fn = || -> Result<WaitReplyResponse, RelayErr> {
        let db = st.db.lock().unwrap();
        let conv = load_conversation_row(&db, &conv_id).map_err(|_| {
            RelayErr::new(
                StatusCode::NOT_FOUND,
                "conversation_not_found",
                format!("Conversation {conv_id} not found"),
            )
        })?;
        if conv.initiator_user != user.handle && conv.target_user != user.handle {
            return Err(RelayErr::new(StatusCode::FORBIDDEN, "forbidden", "Forbidden"));
        }
        let reply = delivery::next_reply(&db, &conv_id, &user.handle, after_seq, q.reply_to.as_deref())?;
        Ok(WaitReplyResponse {
            reply,
            conversation: conv,
        })
    };

    let mut rx = st.events_tx.subscribe();
    let mut res = find_fn()?;
    let deadline = tokio::time::Instant::now() + Duration::from_millis(timeout_ms);
    while res.reply.is_none() && tokio::time::Instant::now() < deadline {
        let rem = deadline.saturating_duration_since(tokio::time::Instant::now());
        match tokio::time::timeout(rem, rx.recv()).await {
            Ok(Ok((_, evt))) if evt.conversation_id.as_deref() == Some(conv_id.as_str()) => {
                res = find_fn()?;
            }
            Ok(Ok(_)) => continue,
            _ => break,
        }
    }
    Ok(Json(res))
}

#[derive(Deserialize)]
struct AuditQ {
    limit: Option<i64>,
}

async fn r_list_audit(
    State(st): State<Arc<RelayState>>,
    headers: HeaderMap,
    Query(q): Query<AuditQ>,
) -> Result<Json<Value>, RelayErr> {
    let user = st.authenticate(&headers)?;
    let limit = q.limit.unwrap_or(50).clamp(1, 200);
    let db = st.db.lock().unwrap();
    let mut stmt = db
        .prepare(
            "SELECT seq, event_type, actor, endpoint_id, conversation_id, message_id, detail_json, created_at
             FROM audit
             WHERE actor = ?1 OR endpoint_id LIKE ?2
             ORDER BY seq DESC LIMIT ?3",
        )
        .unwrap();
    let entries: Vec<AuditEntry> = stmt
        .query_map(params![&user.handle, format!("{}/%", user.handle), limit], |r| {
            let ds: String = r.get(6)?;
            Ok(AuditEntry {
                seq: r.get(0)?,
                event_type: r.get(1)?,
                actor: r.get(2)?,
                endpoint_id: r.get(3)?,
                conversation_id: r.get(4)?,
                message_id: r.get(5)?,
                detail: serde_json::from_str(&ds).unwrap_or(json!({})),
                created_at: r.get(7)?,
            })
        })
        .unwrap()
        .filter_map(Result::ok)
        .collect();
    Ok(Json(json!({ "entries": entries })))
}
