use std::process::Stdio;
use std::time::Duration;

use anyhow::{anyhow, Result};
use serde_json::json;
use tokio::io::AsyncWriteExt;
use tokio::process::Command;
use tokio_util::sync::CancellationToken;

use crate::client::HallwayClient;
use crate::config::{load_cursor, save_cursor};
use crate::protocol::{format_inbound_message, EndpointMode, Message};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum WatchAdapter {
    Codex,
    Exec,
    Stdout,
}

impl WatchAdapter {
    pub fn parse(s: &str) -> Result<Self> {
        match s {
            "codex" => Ok(Self::Codex),
            "exec" => Ok(Self::Exec),
            "stdout" => Ok(Self::Stdout),
            other => Err(anyhow!(
                "Unknown watch adapter \"{other}\" — expected codex, exec, or stdout"
            )),
        }
    }
}

pub struct WatchOptions {
    pub client: HallwayClient,
    pub endpoint_id: String,
    pub mode: EndpointMode,
    pub adapter: WatchAdapter,
    pub codex_thread: Option<String>,
    pub exec_cmd: Option<String>,
    pub heartbeat_ms: u64,
}

async fn deliver(msg: &Message, formatted: &str, opts: &WatchOptions) -> Result<()> {
    match opts.adapter {
        WatchAdapter::Stdout => {
            println!(
                "{}",
                serde_json::to_string(&json!({ "message": msg, "formatted": formatted }))?
            );
            Ok(())
        }
        WatchAdapter::Codex => {
            let thread = opts
                .codex_thread
                .as_deref()
                .ok_or_else(|| anyhow!("--thread <codex-session-id> is required for --adapter codex"))?;
            let out = Command::new("codex")
                .args(["queue", "--thread", thread, "--message", formatted, "--resume"])
                .output()
                .await?;
            if !out.status.success() {
                let err = String::from_utf8_lossy(&out.stderr);
                return Err(anyhow!("codex queue failed: {}", err.trim()));
            }
            eprintln!(
                "[hallway watch] queued msg {} into codex thread {}",
                msg.id, thread
            );
            Ok(())
        }
        WatchAdapter::Exec => {
            let cmd = opts
                .exec_cmd
                .as_deref()
                .ok_or_else(|| anyhow!("--exec <cmd> is required for --adapter exec"))?;
            let payload = serde_json::to_vec(&json!({
                "endpoint": opts.endpoint_id,
                "mode": opts.mode,
                "message": msg,
                "formatted": formatted,
            }))?;
            let mut child = Command::new("sh")
                .args(["-c", cmd])
                .stdin(Stdio::piped())
                .stdout(Stdio::inherit())
                .stderr(Stdio::piped())
                .spawn()?;
            if let Some(mut stdin) = child.stdin.take() {
                let _ = stdin.write_all(&payload).await;
            }
            let out = child.wait_with_output().await?;
            if !out.status.success() {
                let err = String::from_utf8_lossy(&out.stderr);
                return Err(anyhow!("exec command failed: {}", err.trim()));
            }
            Ok(())
        }
    }
}

pub async fn run_watch(opts: WatchOptions, cancel: CancellationToken) -> Result<()> {
    let mut cursor = load_cursor(&opts.endpoint_id);
    let mut sse_rx = opts
        .client
        .subscribe_events(Some(opts.endpoint_id.clone()), cancel.clone());
    let mut hb = tokio::time::interval(Duration::from_millis(opts.heartbeat_ms.max(5_000)));

    let drain = |cursor: &mut i64| {
        let client = opts.client.clone();
        let ep = opts.endpoint_id.clone();
        let cur = *cursor;
        async move {
            client.get_inbox(&ep, cur, false, None, 50).await
        }
    };

    // Initial drain
    if let Ok(inbox) = drain(&mut cursor).await {
        for msg in inbox.messages {
            let formatted = format_inbound_message(&msg, opts.mode, None);
            if deliver(&msg, &formatted, &opts).await.is_ok() {
                if opts.client.ack_message(&msg.id).await.is_ok() {
                    cursor = cursor.max(msg.seq);
                    let _ = save_cursor(&opts.endpoint_id, cursor);
                }
            } else {
                break;
            }
        }
    }

    loop {
        let should_drain = tokio::select! {
            _ = cancel.cancelled() => break,
            _ = hb.tick() => {
                let _ = opts.client.heartbeat(&opts.endpoint_id, None, None).await;
                true
            }
            maybe = sse_rx.recv() => {
                match maybe {
                    Some(None) => true,
                    Some(Some(evt)) if evt.event_type == "message.queued" || evt.event_type == "message.approved" => true,
                    Some(Some(_)) => false,
                    None => break,
                }
            }
        };

        if should_drain {
            if let Ok(inbox) = drain(&mut cursor).await {
                for msg in inbox.messages {
                    let formatted = format_inbound_message(&msg, opts.mode, None);
                    match deliver(&msg, &formatted, &opts).await {
                        Ok(()) => {
                            if opts.client.ack_message(&msg.id).await.is_ok() {
                                cursor = cursor.max(msg.seq);
                                let _ = save_cursor(&opts.endpoint_id, cursor);
                            }
                        }
                        Err(e) => {
                            eprintln!("[hallway watch] delivery failed for {}: {e}", msg.id);
                            break;
                        }
                    }
                }
            }
        }
    }

    Ok(())
}
