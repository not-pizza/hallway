//! Shared by the local daemon and central relay. Only routing data and hashes
//! are duplicated here. The authoritative message stays in the messages table.
use axum::http::StatusCode;
use rusqlite::{Connection, OptionalExtension, Transaction, params};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};

use crate::p2p::{load_conversation_row, load_message_by_id, row_to_message};
use crate::protocol::{
    Endpoint, EndpointPresence, EndpointStatus, Message, MessageState, SendMessageInput,
    SendMessageResult, now_ms,
};

pub(crate) type Failure = (StatusCode, &'static str, String);
pub(crate) fn db_error(e: rusqlite::Error) -> Failure {
    (StatusCode::INTERNAL_SERVER_ERROR, "db_error", e.to_string())
}

pub(crate) fn init(db: &Connection) -> rusqlite::Result<()> {
    db.execute_batch(
        "CREATE TABLE IF NOT EXISTS submissions (
           actor TEXT NOT NULL, operation TEXT NOT NULL, digest BLOB NOT NULL,
           message_id TEXT NOT NULL, PRIMARY KEY (actor, operation)
         );
         CREATE TABLE IF NOT EXISTS task_progress (
           message_id TEXT PRIMARY KEY, revision INTEGER NOT NULL,
           stage TEXT NOT NULL, changed_at INTEGER NOT NULL
         );
         CREATE INDEX IF NOT EXISTS requests_by_origin ON messages(from_endpoint,seq);
         CREATE INDEX IF NOT EXISTS replies_by_request ON messages(reply_to, seq);",
    )
}

pub fn operation_id() -> String {
    format!("op_{:032x}", rand::random::<u128>())
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct Submission {
    pub operation_id: Option<String>,
    #[serde(flatten)]
    pub message: SendMessageInput,
}

pub(crate) struct Operation {
    actor: String,
    id: String,
    digest: Vec<u8>,
}

impl Operation {
    pub fn new(actor: &str, id: Option<String>, input: &SendMessageInput) -> Result<Self, Failure> {
        let id = id.unwrap_or_default();
        if id.len() > 128
            || !id
                .bytes()
                .all(|b| b.is_ascii_alphanumeric() || b"-_.".contains(&b))
        {
            return Err((
                StatusCode::BAD_REQUEST,
                "invalid_operation",
                "Invalid operation ID".into(),
            ));
        }
        Ok(Self {
            actor: actor.into(),
            id,
            digest: Sha256::digest(serde_json::to_vec(input).expect("serializable message"))
                .to_vec(),
        })
    }

    // Called inside the transaction writing the message, before the conversation
    // counter changes. Concurrent HTTP retries can only commit one submission.
    pub fn claim(
        &self,
        tx: &Transaction<'_>,
        message_id: &str,
        target: Option<&Endpoint>,
    ) -> Result<Option<SendMessageResult>, Failure> {
        if self.id.is_empty() {
            return Ok(None); // unkeyed legacy sender
        }
        let inserted = tx
            .execute(
                "INSERT OR IGNORE INTO submissions VALUES (?1, ?2, ?3, ?4)",
                params![self.actor, self.id, self.digest, message_id],
            )
            .map_err(db_error)?;
        if inserted == 1 {
            return Ok(None);
        }
        let (digest, saved): (Vec<u8>, String) = tx
            .query_row(
                "SELECT digest, message_id FROM submissions WHERE actor = ? AND operation = ?",
                params![self.actor, self.id],
                |r| Ok((r.get(0)?, r.get(1)?)),
            )
            .map_err(db_error)?;
        if digest != self.digest {
            return Err((
                StatusCode::CONFLICT,
                "operation_conflict",
                "That operation ID belongs to a different message".into(),
            ));
        }
        let message = load_message_by_id(tx, &saved).map_err(db_error)?;
        Ok(Some(SendMessageResult {
            conversation: load_conversation_row(tx, &message.conversation_id).map_err(db_error)?,
            target_presence: target
                .map(|e| e.presence)
                .unwrap_or(EndpointPresence::Online),
            target_status: target.map(|e| e.status).unwrap_or(EndpointStatus::Idle),
            requires_approval: message.state == MessageState::PendingApproval,
            message,
        }))
    }
}

#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "kebab-case")]
pub enum Stage {
    Queued,
    Running,
    NeedsInput,
    Failed,
    FinishedWithoutReply,
    Answered,
}

#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub struct Progress {
    pub stage: Stage,
    pub revision: i64,
    #[serde(default)]
    pub changed_at: i64,
}

#[derive(Debug, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct RequestStatus {
    pub message_id: String,
    pub conversation_id: String,
    pub endpoint: String,
    pub delivery: MessageState,
    pub updated_at: i64,
    pub task: Option<Progress>,
    pub replies: Vec<Message>,
    pub more: bool,
}

#[derive(Default, Deserialize)]
pub(crate) struct StatusQuery {
    pub after_seq: Option<i64>,
}

pub(crate) fn read_progress(db: &Connection, id: &str) -> rusqlite::Result<Option<Progress>> {
    db.query_row(
        "SELECT stage, revision, changed_at FROM task_progress WHERE message_id = ?1",
        [id],
        |r| {
            let stage = serde_json::from_value(serde_json::Value::String(r.get(0)?))
                .map_err(|_| rusqlite::Error::InvalidQuery)?;
            Ok(Progress {
                stage,
                revision: r.get(1)?,
                changed_at: r.get(2)?,
            })
        },
    )
    .optional()
}

pub(crate) fn save_progress(db: &Connection, id: &str, update: Progress) -> rusqlite::Result<bool> {
    let count = db.execute(
        "INSERT INTO task_progress (message_id, revision, stage, changed_at)
         VALUES (?1, ?2, ?3, ?4)
         ON CONFLICT(message_id) DO UPDATE SET revision=excluded.revision,
           stage=excluded.stage, changed_at=excluded.changed_at
         WHERE excluded.revision > task_progress.revision",
        params![
            id,
            update.revision,
            serde_json::to_value(update.stage)
                .unwrap()
                .as_str()
                .unwrap(),
            update.changed_at
        ],
    )?;
    Ok(count == 1)
}

// Only the recipient may report progress. The protocol carries no thread IDs,
// free-form status text, private tool data, prompts or transcript fragments.
pub(crate) fn report(
    db: &Connection,
    actor: &str,
    id: &str,
    mut update: Progress,
) -> Result<Option<Message>, Failure> {
    let m = load_message_by_id(db, id)
        .optional()
        .map_err(db_error)?
        .filter(|m| {
            m.to_user == actor
                && matches!(
                    m.state,
                    MessageState::Queued | MessageState::Delivered | MessageState::Acked
                )
        })
        .ok_or_else(missing)?;
    if update.revision <= 0 {
        return Err((
            StatusCode::BAD_REQUEST,
            "invalid_revision",
            "Expected a positive revision".into(),
        ));
    }
    update.changed_at = now_ms();
    Ok(save_progress(db, &m.id, update)
        .map_err(db_error)?
        .then_some(m))
}

fn missing() -> Failure {
    (
        StatusCode::NOT_FOUND,
        "request_not_found",
        "Request not found".into(),
    )
}

pub(crate) fn status(
    db: &Connection,
    actor: &str,
    id: &str,
    query: StatusQuery,
) -> Result<RequestStatus, Failure> {
    let m = load_message_by_id(db, id)
        .optional()
        .map_err(db_error)?
        .filter(|m| m.from_user == actor)
        .ok_or_else(missing)?;
    let mut stmt = db
        .prepare(
            "SELECT seq, id, conversation_id, from_user, from_endpoint, to_user, to_endpoint,
                body, reply_to, state, created_at, updated_at, acked_at
         FROM messages WHERE reply_to = ?1 AND conversation_id = ?2 AND seq > ?3
           AND from_user = ?4 AND from_endpoint = ?5 AND to_user = ?6 AND to_endpoint = ?7
           AND state IN ('queued', 'delivered', 'acked')
         ORDER BY seq LIMIT 6",
        )
        .map_err(db_error)?;
    let mut replies = stmt
        .query_map(
            params![
                id,
                m.conversation_id,
                query.after_seq.unwrap_or(0).max(m.seq),
                m.to_user,
                m.to_endpoint,
                actor,
                m.from_endpoint
            ],
            row_to_message,
        )
        .map_err(db_error)?
        .collect::<rusqlite::Result<Vec<_>>>()
        .map_err(db_error)?;
    let more = replies.len() > 5;
    replies.truncate(5);
    Ok(RequestStatus {
        message_id: m.id,
        conversation_id: m.conversation_id,
        endpoint: m.to_endpoint,
        delivery: m.state,
        updated_at: m.updated_at,
        task: read_progress(db, id).map_err(db_error)?,
        replies,
        more,
    })
}

#[derive(Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct SavedSubmission {
    pub message_id: String,
    pub conversation_id: String,
    pub seq: i64,
    pub endpoint: String,
}

pub(crate) fn find_submission(
    db: &Connection,
    actor: &str,
    op: &str,
) -> Result<SavedSubmission, Failure> {
    db.query_row(
        "SELECT m.id, m.conversation_id, m.seq, m.to_endpoint FROM submissions s
         JOIN messages m ON s.message_id=m.id
         WHERE s.actor=?1 AND m.from_user=?1 AND s.operation=?2",
        params![actor, op],
        |r| {
            Ok(SavedSubmission {
                message_id: r.get(0)?,
                conversation_id: r.get(1)?,
                seq: r.get(2)?,
                endpoint: r.get(3)?,
            })
        },
    )
    .optional()
    .map_err(db_error)?
    .ok_or_else(missing)
}

// The long-poll path is also used by text-only hosts. A receipt or another
// task's answer should never cause a full conversation download or wakeup.
pub(crate) fn next_reply(
    db: &Connection,
    conversation: &str,
    recipient: &str,
    after: i64,
    reply_to: Option<&str>,
) -> Result<Option<Message>, Failure> {
    db.query_row(
        "SELECT seq,id,conversation_id,from_user,from_endpoint,to_user,to_endpoint,
             body,reply_to,state,created_at,updated_at,acked_at FROM messages AS m
         WHERE conversation_id=?1 AND seq>?2 AND to_user=?3 AND state IN ('queued','delivered','acked')
           AND (?4 IS NULL OR (reply_to=?4 AND EXISTS (
              SELECT 1 FROM messages AS original WHERE original.id=?4
                AND original.conversation_id=m.conversation_id
                AND original.from_endpoint=m.to_endpoint AND original.to_endpoint=m.from_endpoint
                AND original.from_user=m.to_user AND original.to_user=m.from_user
           )))
         ORDER BY seq LIMIT 1", params![conversation,after,recipient,reply_to], row_to_message,
    ).optional().map_err(db_error)
}

// One small page of notifications across conversations. No bodies are read or
// marked delivered here, even for unrelated clients using the same account.
#[derive(Debug, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct Attention {
    pub seq: i64,
    pub request: String,
    pub conversation_id: String,
    pub endpoint: String,
    pub reply: Option<String>,
    pub revision: Option<i64>,
}

pub(crate) fn attention(
    db: &Connection,
    actor: &str,
    query: StatusQuery,
) -> Result<Vec<Attention>, Failure> {
    let mut stmt = db.prepare(
        "SELECT m.seq, req.id, req.conversation_id, req.to_endpoint, m.id, NULL
           FROM messages m JOIN messages req ON req.id = m.reply_to
          WHERE m.seq > ?3 AND m.to_endpoint = ?2 AND m.to_user = ?1
            AND m.state IN ('queued','delivered') AND m.seq > req.seq
            AND req.from_user = ?1 AND req.from_endpoint = ?2
            AND m.conversation_id = req.conversation_id
            AND m.from_user = req.to_user AND m.from_endpoint = req.to_endpoint
          UNION ALL
         SELECT req.seq, req.id, req.conversation_id, req.to_endpoint, NULL, COALESCE(p.revision,0)
           FROM messages req LEFT JOIN task_progress p ON p.message_id=req.id
          WHERE req.seq > ?3 AND req.from_user = ?1 AND req.from_endpoint = ?2
            AND (req.state='rejected' OR p.stage IN ('needs-input','failed','finished-without-reply'))
            AND NOT EXISTS (
              SELECT 1 FROM messages m WHERE m.reply_to = req.id AND m.conversation_id = req.conversation_id
                AND m.from_user = req.to_user AND m.from_endpoint = req.to_endpoint
                AND m.to_user = ?1 AND m.to_endpoint = ?2
                AND m.state IN ('queued','delivered','acked'))
         ORDER BY 1 LIMIT 100"
    ).map_err(db_error)?;
    stmt.query_map(
        params![
            actor,
            format!("{actor}/_adhoc"),
            query.after_seq.unwrap_or(0)
        ],
        |row| {
            Ok(Attention {
                seq: row.get(0)?,
                request: row.get(1)?,
                conversation_id: row.get(2)?,
                endpoint: row.get(3)?,
                reply: row.get(4)?,
                revision: row.get(5)?,
            })
        },
    )
    .map_err(db_error)?
    .collect::<rusqlite::Result<Vec<_>>>()
    .map_err(db_error)
}
