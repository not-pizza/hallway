use std::path::PathBuf;
use std::process::{Command, Stdio};
use std::time::{Duration, Instant};

use anyhow::{anyhow, Context, Result};
use clap::{Parser, Subcommand};
use rand::RngCore;
use serde_json::json;
use tokio::io::BufReader;
use tokio_util::sync::CancellationToken;

use hallway::client::HallwayClient;
use hallway::config::{
    clear_daemon_state, detect_git_context, get_config_path, get_p2p_db_path, hostname_string,
    load_config, load_daemon_state, load_identity, load_or_create_identity, save_config,
    save_daemon_state, DaemonRuntimeState, HallwayP2pConfig, DEFAULT_P2P_PORT,
};
use hallway::mcp::{run_mcp_server, run_shared_chats_browser, McpServerOptions};
use hallway::mcp_config::{render_mcp_config, McpConfigOptions};
use hallway::p2p::{
    create_room_invite_with_policy, encode_room_invite, parse_room_invite, start_p2p_node,
    P2pNodeOptions, RelayPolicy,
};
use hallway::protocol::{
    format_inbound_message, now_ms, AdvertiseEndpointInput, EndpointMode, EndpointPresence,
    EndpointStatus, P2pStatus, SendMessageInput, DEFAULT_ENDPOINT_TTL_MS, VERSION,
};
use hallway::relay::{start_relay_server, RelayOptions};
use hallway::watch::{run_watch, WatchAdapter, WatchOptions};

#[derive(Parser)]
#[command(
    name = "hallway",
    version = VERSION,
    about = "Cross-person coding agent messaging — zero-admin iroh P2P, MCP server with Claude Channels, and optional relay"
)]
struct Cli {
    /// Override relay URL (forces relay mode)
    #[arg(long, global = true)]
    url: Option<String>,
    /// Optional bearer token
    #[arg(long, global = true)]
    token: Option<String>,
    /// Dev user handle (only if relay enables dev auth)
    #[arg(long = "dev-user", global = true)]
    dev_user: Option<String>,
    /// Output JSON where supported
    #[arg(long, global = true)]
    json: bool,

    #[command(subcommand)]
    command: Commands,
}

#[derive(Subcommand)]
enum Commands {
    /// Zero-admin iroh P2P rooms (no server needed)
    Room {
        #[command(subcommand)]
        action: RoomAction,
    },
    /// Manage the local P2P background daemon
    Daemon {
        #[command(subcommand)]
        action: Option<DaemonAction>,
    },
    /// List connected P2P teammates
    Peers,
    /// Show authenticated identity
    Whoami,
    /// View or edit config
    Config {
        #[command(subcommand)]
        action: Option<ConfigAction>,
    },
    /// List advertised coworker coding agents
    Agents {
        #[arg(long)]
        owner: Option<String>,
        #[arg(short = 'q', long = "q")]
        query: Option<String>,
        #[arg(long)]
        online: bool,
        /// List coworker agents that allow your Hallway handle
        #[arg(long)]
        shared_with_me: bool,
    },
    /// Advertise a coding session on Hallway
    Advertise {
        slug: String,
        #[arg(long)]
        title: String,
        #[arg(long, default_value = "")]
        desc: String,
        #[arg(long)]
        allow: Option<String>,
        #[arg(long, default_value = "ask-only")]
        mode: String,
        #[arg(long, default_value = "idle")]
        status: String,
        #[arg(long, default_value = "")]
        note: String,
        #[arg(long = "agent-kind", default_value = "cli")]
        agent_kind: String,
        #[arg(long)]
        project: Option<String>,
        #[arg(long)]
        branch: Option<String>,
    },
    /// Stop advertising a session
    Unadvertise { slug: String },
    /// Update status and send heartbeat
    Status {
        slug: String,
        status: String,
        #[arg(long)]
        note: Option<String>,
    },
    /// Send a message (optionally waiting for a reply)
    Send {
        target: String,
        #[arg(required = true)]
        message: Vec<String>,
        #[arg(long)]
        from: Option<String>,
        #[arg(long)]
        conv: Option<String>,
        #[arg(long, num_args = 0..=1, default_missing_value = "30")]
        wait: Option<u64>,
    },
    /// Reply to a message by ID
    Reply {
        message_id: String,
        #[arg(required = true)]
        message: Vec<String>,
        #[arg(long)]
        from: Option<String>,
    },
    /// Read an endpoint's inbox
    Inbox {
        slug: String,
        #[arg(long, default_value_t = 0)]
        after: i64,
        #[arg(long)]
        all: bool,
        #[arg(long)]
        ack: bool,
    },
    /// List messages pending your approval
    Approvals {
        #[arg(long)]
        endpoint: Option<String>,
    },
    /// Approve a pending message
    Approve {
        message_id: String,
        #[arg(long = "allow-user")]
        allow_user: bool,
    },
    /// Reject a pending message
    Reject { message_id: String },
    /// View and message shared threads in a local browser
    SharedChats,
    /// Read the live timeline of your assigned Hallway thread
    ThreadView {
        endpoint: String,
        /// Skip the snapshot when this revision is still current
        #[arg(long)]
        after: Option<String>,
        /// Keep watching and recover on reconnect
        #[arg(long)]
        watch: bool,
    },
    /// Inspect a conversation
    Conv { conversation_id: String },
    /// Show recent audit log entries
    Audit {
        #[arg(long, default_value_t = 30)]
        limit: u32,
    },
    /// Watch an endpoint inbox and deliver to codex / exec / stdout
    Watch {
        slug: String,
        #[arg(long, default_value = "stdout")]
        adapter: String,
        #[arg(long)]
        thread: Option<String>,
        #[arg(long)]
        exec: Option<String>,
        #[arg(long, default_value = "ask-only")]
        mode: String,
    },
    /// Supply pending Hallway reply notices to a native client hook on stdin
    ClientHook {
        #[arg(long, value_enum)]
        client: hallway::native::Host,
    },
    /// Run the stdio MCP server (supports Claude Code Channels via --channel)
    Mcp {
        /// Enable durable native delivery for this specific client
        #[arg(long, value_enum)]
        client: Option<hallway::native::Host>,
        #[arg(long)]
        endpoint: Option<String>,
        #[arg(long)]
        mode: Option<String>,
        #[arg(long)]
        channel: bool,
    },
    /// Run an optional self-hosted central Hallway relay server
    Relay {
        #[arg(long, env = "HALLWAY_HOST", default_value = "127.0.0.1")]
        host: String,
        #[arg(long, env = "HALLWAY_PORT", default_value_t = 8844)]
        port: u16,
        #[arg(long, env = "HALLWAY_DB")]
        db: Option<PathBuf>,
        #[arg(long = "allow-users", env = "HALLWAY_ALLOWED_USERS")]
        allow_users: Option<String>,
        #[arg(long = "dev-auth", env = "HALLWAY_ALLOW_DEV_AUTH")]
        dev_auth: bool,
    },
    /// Check setup, connectivity, identity, and P2P peers
    Doctor,
    /// Print ready-to-paste MCP configs for Claude Code, Cursor, VS Code, Codex, Claude Desktop
    #[command(name = "mcp-config")]
    McpConfig {
        #[arg(long, default_value = "all")]
        client: String,
        #[arg(long)]
        command: Option<String>,
        #[arg(long)]
        endpoint: Option<String>,
        #[arg(long)]
        channel: bool,
    },
}

#[derive(Subcommand)]
enum RoomAction {
    /// Create a new zero-admin iroh P2P room and print a shareable invite
    Create {
        #[arg(long, default_value = "my-team")]
        name: String,
        #[arg(long)]
        handle: Option<String>,
        #[arg(long)]
        port: Option<u16>,
        /// Disable third-party relays completely (direct IP/UDP + LAN discovery only)
        #[arg(long = "direct-only")]
        direct_only: bool,
        /// Custom self-hosted iroh-relay URL(s), comma-separated (replaces n0's public relays)
        #[arg(long = "iroh-relay")]
        iroh_relay: Option<String>,
        #[arg(long = "no-daemon")]
        no_daemon: bool,
    },
    /// Join an existing P2P room using an invite code
    Join {
        invite_code: String,
        #[arg(long)]
        handle: Option<String>,
        #[arg(long)]
        port: Option<u16>,
        /// Enforce direct-only mode locally (never route bytes through any relay)
        #[arg(long = "direct-only")]
        direct_only: bool,
        /// Override custom iroh-relay URL(s), comma-separated
        #[arg(long = "iroh-relay")]
        iroh_relay: Option<String>,
        #[arg(long = "no-daemon")]
        no_daemon: bool,
    },
    /// Show current room details and shareable invite code
    Show,
    /// Leave the P2P room and stop the local daemon
    Leave,
}

#[derive(Subcommand)]
enum DaemonAction {
    /// Start the local P2P daemon in the background
    Start,
    /// Stop the background P2P daemon
    Stop,
    /// Show daemon status and connected peers
    Status,
    /// Run the P2P daemon in the foreground
    Run {
        #[arg(long)]
        port: Option<u16>,
        /// Override: disable relays completely
        #[arg(long = "direct-only")]
        direct_only: bool,
        /// Override: custom self-hosted iroh-relay URL(s), comma-separated
        #[arg(long = "iroh-relay")]
        iroh_relay: Option<String>,
    },
}

#[derive(Subcommand)]
enum ConfigAction {
    Show,
    Set { key: String, value: String },
}

async fn probe_daemon(state: &DaemonRuntimeState) -> bool {
    let client = HallwayClient::new(&state.url, Some(state.token.clone()), None);
    client
        .health(Some(Duration::from_millis(800)))
        .await
        .map(|h| h.ok)
        .unwrap_or(false)
}

async fn get_running_daemon() -> Option<(DaemonRuntimeState, P2pStatus)> {
    let state = load_daemon_state()?;
    let client = HallwayClient::new(&state.url, Some(state.token.clone()), None);
    let status = client
        .p2p_status(Some(Duration::from_millis(1200)))
        .await
        .ok()??;
    Some((state, status))
}

async fn stop_background_daemon() -> bool {
    let Some(state) = load_daemon_state() else {
        return false;
    };
    #[cfg(unix)]
    {
        let _ = Command::new("kill")
            .args(["-TERM", &state.pid.to_string()])
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .status();
    }
    #[cfg(windows)]
    {
        let _ = Command::new("taskkill")
            .args(["/PID", &state.pid.to_string(), "/F"])
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .status();
    }
    let deadline = Instant::now() + Duration::from_secs(2);
    while Instant::now() < deadline {
        if !probe_daemon(&state).await {
            break;
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    clear_daemon_state();
    true
}

async fn ensure_background_daemon() -> Result<DaemonRuntimeState> {
    if let Some(existing) = load_daemon_state() {
        if probe_daemon(&existing).await {
            return Ok(existing);
        }
    }

    let exe = std::env::current_exe().context("cannot locate hallway binary")?;
    let mut cmd = Command::new(exe);
    cmd.args(["daemon", "run"])
        .stdin(Stdio::null())
        .stdout(Stdio::null())
        .stderr(Stdio::null());
    #[cfg(unix)]
    {
        use std::os::unix::process::CommandExt;
        unsafe {
            cmd.pre_exec(|| {
                // Detach into new session so closing terminal/MCP doesn't kill daemon
                let _ = libc_setsid();
                Ok(())
            });
        }
    }
    cmd.spawn().context("failed to spawn hallway P2P daemon")?;

    let deadline = Instant::now() + Duration::from_secs(6);
    while Instant::now() < deadline {
        tokio::time::sleep(Duration::from_millis(120)).await;
        if let Some(st) = load_daemon_state() {
            if probe_daemon(&st).await {
                return Ok(st);
            }
        }
    }
    Err(anyhow!(
        "Timed out waiting for local Hallway P2P daemon to start. Try `hallway daemon run` to inspect logs."
    ))
}

#[cfg(unix)]
fn libc_setsid() -> i32 {
    unsafe extern "C" {
        fn setsid() -> i32;
    }
    unsafe { setsid() }
}

async fn resolve_client(cli: &Cli, allow_unconfigured: bool) -> Result<(HallwayClient, &'static str)> {
    if let Some(ref u) = cli.url {
        let cfg = load_config();
        return Ok((
            HallwayClient::new(
                u,
                cli.token.clone().or(cfg.token),
                cli.dev_user.clone().or(cfg.dev_user),
            ),
            "relay",
        ));
    }
    if let Ok(env_url) = std::env::var("HALLWAY_URL") {
        if !env_url.trim().is_empty() {
            let cfg = load_config();
            return Ok((
                HallwayClient::new(
                    env_url,
                    cli.token.clone().or(cfg.token),
                    cli.dev_user.clone().or(cfg.dev_user),
                ),
                "relay",
            ));
        }
    }

    let cfg = load_config();
    if cfg.mode == "p2p" && cfg.p2p.is_some() {
        let daemon = ensure_background_daemon().await?;
        return Ok((
            HallwayClient::new(daemon.url, Some(daemon.token), None),
            "p2p",
        ));
    }

    if let Some(ref url) = cfg.url {
        if !url.trim().is_empty() {
            return Ok((
                HallwayClient::new(
                    url,
                    cli.token.clone().or(cfg.token),
                    cli.dev_user.clone().or(cfg.dev_user),
                ),
                "relay",
            ));
        }
    }

    if allow_unconfigured {
        return Ok((HallwayClient::new("", None, None), "unconfigured"));
    }

    Err(anyhow!(
        "Hallway is not configured yet.\n\n\
         Create or join a zero-admin P2P room:\n\
           hallway room create --name my-team\n\
           hallway room join <invite-code>\n\n\
         Or point at a self-hosted relay:\n\
           hallway config set url https://<your-relay>"
    ))
}

async fn resolve_full_endpoint(client: &HallwayClient, slug_or_full: &str) -> Result<String> {
    if slug_or_full.contains('/') {
        return Ok(slug_or_full.to_string());
    }
    let me = client.whoami(Some(Duration::from_secs(10))).await?;
    Ok(format!("{}/{slug_or_full}", me.handle))
}

#[tokio::main]
async fn main() {
    if let Err(err) = run().await {
        eprintln!("{err}");
        std::process::exit(1);
    }
}

async fn run() -> Result<()> {
    let cli = Cli::parse();

    match &cli.command {
        Commands::ClientHook { client: host } => {
            use tokio::io::AsyncReadExt;
            let dir = hallway::config::get_state_dir();
            if !dir.join("native-replies.db").is_file() { return Ok(()); }
            let hook = async {
                let mut raw = Vec::new();
                tokio::io::stdin().take(512 * 1024).read_to_end(&mut raw).await?;
                let event: serde_json::Value = serde_json::from_slice(&raw)?;
                let native = hallway::native::Native::new(*host, &dir, None);
                if !native.prepare_hook(&event)? { return Ok(None); }
                let (client, _) = resolve_client(&cli, false).await?;
                native.hook(&client, &event).await
            };
            // A disconnected Hallway should never delay an unrelated prompt.
            if let Ok(Ok(Some(value))) = tokio::time::timeout(Duration::from_secs(2), hook).await {
                println!("{value}");
            }
            return Ok(());
        }
        Commands::McpConfig {
            client,
            command,
            endpoint,
            channel,
        } => {
            let default_cmd = std::env::current_exe()
                .ok()
                .and_then(|p| p.to_str().map(str::to_string))
                .unwrap_or_else(|| "hallway".to_string());
            let cmd_str = command.as_deref().unwrap_or(&default_cmd);
            println!(
                "{}",
                render_mcp_config(McpConfigOptions {
                    client: &client.to_ascii_lowercase(),
                    command: cmd_str,
                    endpoint: endpoint.as_deref(),
                    channel: *channel,
                    url: cli.url.as_deref(),
                })
            );
            return Ok(());
        }

        Commands::Config { action } => {
            let mut cfg = load_config();
            match action {
                None | Some(ConfigAction::Show) => {
                    println!("{}", serde_json::to_string_pretty(&cfg)?);
                }
                Some(ConfigAction::Set { key, value }) => {
                    match key.as_str() {
                        "url" => {
                            cfg.url = Some(value.clone());
                            cfg.mode = "relay".to_string();
                        }
                        "token" => cfg.token = Some(value.clone()),
                        "mode" => {
                            if value != "p2p" && value != "relay" {
                                return Err(anyhow!(
                                    "Invalid mode \"{value}\" — expected \"p2p\" or \"relay\""
                                ));
                            }
                            cfg.mode = value.clone();
                        }
                        _ => return Err(anyhow!("Unknown config key: {key}")),
                    }
                    save_config(&cfg)?;
                    println!("Saved {key}.");
                }
            }
            return Ok(());
        }

        Commands::Room { action } => {
            match action {
                RoomAction::Create {
                    name,
                    handle,
                    port,
                    direct_only,
                    iroh_relay,
                    no_daemon,
                } => {
                    let relays: Vec<String> = iroh_relay
                        .as_deref()
                        .unwrap_or("")
                        .split(',')
                        .map(str::trim)
                        .filter(|s| !s.is_empty())
                        .map(str::to_string)
                        .collect();
                    let policy = RelayPolicy::from_flags(*direct_only, relays.clone());
                    let identity = load_or_create_identity(handle.as_deref())?;
                    let (invite, invite_code, room_id) = create_room_invite_with_policy(
                        name,
                        vec![identity.peer_id.clone()],
                        *direct_only,
                        relays.clone(),
                    );
                    let mut cfg = load_config();
                    cfg.mode = "p2p".to_string();
                    cfg.p2p = Some(HallwayP2pConfig {
                        room_name: invite.name.clone(),
                        invite_code: invite_code.clone(),
                        port: port
                            .or_else(|| cfg.p2p.as_ref().and_then(|p| p.port))
                            .or(Some(DEFAULT_P2P_PORT)),
                        direct_only: *direct_only,
                        iroh_relays: relays,
                    });
                    save_config(&cfg)?;
                    stop_background_daemon().await;
                    let daemon = if *no_daemon {
                        None
                    } else {
                        Some(ensure_background_daemon().await?)
                    };
                    if cli.json {
                        println!(
                            "{}",
                            serde_json::to_string_pretty(&json!({
                                "roomName": invite.name,
                                "roomId": room_id,
                                "relayPolicy": policy.as_str(),
                                "irohRelays": policy.custom_urls(),
                                "inviteCode": invite_code,
                                "handle": identity.handle,
                                "peerId": identity.peer_id,
                                "daemon": daemon
                            }))?
                        );
                    } else {
                        println!(
                            "Created iroh P2P room \"{}\" (relay={}) as {} (peer={})",
                            invite.name,
                            policy.as_str(),
                            identity.handle,
                            identity.peer_id
                        );
                        if let Some(d) = daemon {
                            println!("Local P2P daemon running on {} (pid={})", d.url, d.pid);
                        }
                        println!("\nShare this invite command with teammates (zero server/admin needed):");
                        println!("  hallway room join {invite_code} --handle <their-name>");
                        println!("\nWire up your MCP client:");
                        println!("  hallway mcp-config");
                    }
                }
                RoomAction::Join {
                    invite_code,
                    handle,
                    port,
                    direct_only,
                    iroh_relay,
                    no_daemon,
                } => {
                    let (invite, room_id) = parse_room_invite(invite_code)?;
                    let cli_relays: Vec<String> = iroh_relay
                        .as_deref()
                        .unwrap_or("")
                        .split(',')
                        .map(str::trim)
                        .filter(|s| !s.is_empty())
                        .map(str::to_string)
                        .collect();
                    let effective_direct_only = *direct_only || invite.direct_only;
                    let effective_relays = if !cli_relays.is_empty() {
                        cli_relays
                    } else {
                        invite.iroh_relays.clone()
                    };
                    let policy =
                        RelayPolicy::from_flags(effective_direct_only, effective_relays.clone());
                    let identity = load_or_create_identity(handle.as_deref())?;
                    let mut cfg = load_config();
                    cfg.mode = "p2p".to_string();
                    cfg.p2p = Some(HallwayP2pConfig {
                        room_name: invite.name.clone(),
                        invite_code: invite_code.trim().to_string(),
                        port: port
                            .or_else(|| cfg.p2p.as_ref().and_then(|p| p.port))
                            .or(Some(DEFAULT_P2P_PORT)),
                        direct_only: effective_direct_only,
                        iroh_relays: effective_relays,
                    });
                    save_config(&cfg)?;
                    stop_background_daemon().await;
                    let daemon = if *no_daemon {
                        None
                    } else {
                        Some(ensure_background_daemon().await?)
                    };
                    if cli.json {
                        println!(
                            "{}",
                            serde_json::to_string_pretty(&json!({
                                "roomName": invite.name,
                                "roomId": room_id,
                                "relayPolicy": policy.as_str(),
                                "irohRelays": policy.custom_urls(),
                                "handle": identity.handle,
                                "peerId": identity.peer_id,
                                "daemon": daemon
                            }))?
                        );
                    } else {
                        println!(
                            "Joined iroh P2P room \"{}\" (relay={}) as {} (peer={})",
                            invite.name,
                            policy.as_str(),
                            identity.handle,
                            identity.peer_id
                        );
                        if let Some(d) = daemon {
                            println!("Local P2P daemon running on {} (pid={})", d.url, d.pid);
                        }
                        println!("Check peers & direct/relayed paths with `hallway peers`, or wire up MCP with `hallway mcp-config`.");
                    }
                }
                RoomAction::Show => {
                    let cfg = load_config();
                    let id = load_identity();
                    let running = get_running_daemon().await;
                    let share_invite = cfg.p2p.as_ref().map(|p| {
                        if let Ok((mut inv, _)) = parse_room_invite(&p.invite_code) {
                            if let Some(ref me) = id {
                                if !inv.bootstrap.contains(&me.peer_id) {
                                    inv.bootstrap.push(me.peer_id.clone());
                                }
                            }
                            if let Some((_, ref st)) = running {
                                for peer in &st.connected_peers {
                                    if !inv.bootstrap.contains(&peer.peer_id) {
                                        inv.bootstrap.push(peer.peer_id.clone());
                                    }
                                }
                            }
                            encode_room_invite(&inv)
                        } else {
                            p.invite_code.clone()
                        }
                    });
                    if cli.json {
                        println!(
                            "{}",
                            serde_json::to_string_pretty(&json!({
                                "mode": cfg.mode,
                                "roomName": cfg.p2p.as_ref().map(|p| &p.room_name),
                                "inviteCode": share_invite,
                                "handle": id.as_ref().map(|i| &i.handle),
                                "peerId": id.as_ref().map(|i| &i.peer_id),
                                "daemonRunning": running.is_some(),
                                "connectedPeers": running.as_ref().map(|(_, s)| &s.connected_peers)
                            }))?
                        );
                    } else if let Some(p) = cfg.p2p {
                        let policy = RelayPolicy::from_flags(p.direct_only, p.iroh_relays.clone());
                        println!("Room:    {} (relay={})", p.room_name, policy.as_str());
                        if !p.iroh_relays.is_empty() && !p.direct_only {
                            println!("Relays:  {}", p.iroh_relays.join(", "));
                        }
                        println!(
                            "Handle:  {} (peer={})",
                            id.as_ref().map(|i| i.handle.as_str()).unwrap_or("-"),
                            id.as_ref().map(|i| i.peer_id.as_str()).unwrap_or("-")
                        );
                        if let Some((st, status)) = running {
                            println!("Daemon:  running on {} (pid={})", st.url, st.pid);
                            let peer_list = if status.connected_peers.is_empty() {
                                "none connected yet".to_string()
                            } else {
                                status
                                    .connected_peers
                                    .iter()
                                    .map(|p| {
                                        let rtt = p
                                            .rtt_ms
                                            .map(|ms| format!(", {ms}ms"))
                                            .unwrap_or_default();
                                        format!("{} ({}{})", p.handle, p.connection_type, rtt)
                                    })
                                    .collect::<Vec<_>>()
                                    .join(", ")
                            };
                            println!("Peers:   {peer_list}");
                        } else {
                            println!("Daemon:  stopped (auto-starts on demand)");
                        }
                        if let Some(code) = share_invite {
                            println!("Invite:  {code}");
                        }
                    } else {
                        println!("No P2P room configured (mode={}).", cfg.mode);
                        println!("Run `hallway room create --name <team>` or `hallway room join <invite>`.");
                    }
                }
                RoomAction::Leave => {
                    stop_background_daemon().await;
                    let mut cfg = load_config();
                    cfg.p2p = None;
                    cfg.mode = if cfg.url.is_some() {
                        "relay".to_string()
                    } else {
                        "p2p".to_string()
                    };
                    save_config(&cfg)?;
                    println!("Left P2P room and stopped local daemon.");
                }
            }
            return Ok(());
        }

        Commands::Daemon { action } => {
            match action.as_ref().unwrap_or(&DaemonAction::Status) {
                DaemonAction::Run {
                    port,
                    direct_only,
                    iroh_relay,
                } => {
                    let cfg = load_config();
                    let p2p_cfg = cfg.p2p.ok_or_else(|| {
                        anyhow!("No P2P room configured. Run `hallway room create` or `hallway room join` first.")
                    })?;
                    let (invite, room_id) = parse_room_invite(&p2p_cfg.invite_code)?;
                    let cli_relays: Vec<String> = iroh_relay
                        .as_deref()
                        .unwrap_or("")
                        .split(',')
                        .map(str::trim)
                        .filter(|s| !s.is_empty())
                        .map(str::to_string)
                        .collect();
                    let effective_direct = *direct_only || p2p_cfg.direct_only || invite.direct_only;
                    let effective_relays = if !cli_relays.is_empty() {
                        cli_relays
                    } else if !p2p_cfg.iroh_relays.is_empty() {
                        p2p_cfg.iroh_relays.clone()
                    } else {
                        invite.iroh_relays.clone()
                    };
                    let relay_policy =
                        RelayPolicy::from_flags(effective_direct, effective_relays);
                    let identity = load_or_create_identity(None)?;
                    let mut tok_bytes = [0u8; 16];
                    rand::rng().fill_bytes(&mut tok_bytes);
                    let local_token = format!("hlwd_{}", hex::encode(tok_bytes));
                    let desired_port = port.or(p2p_cfg.port).unwrap_or(DEFAULT_P2P_PORT);

                    let node = match start_p2p_node(P2pNodeOptions {
                        identity: identity.clone(),
                        room_name: invite.name.clone(),
                        room_secret: invite.secret.clone(),
                        bootstrap_peers: invite.bootstrap.clone(),
                        bootstrap_addrs: vec![],
                        db_path: Some(get_p2p_db_path()),
                        host: "127.0.0.1".to_string(),
                        port: desired_port,
                        local_token: Some(local_token.clone()),
                        use_n0_network: true,
                        relay_policy: relay_policy.clone(),
                        enable_lan_discovery: true,
                        log_stderr: true,
                    })
                    .await
                    {
                        Ok(n) => n,
                        Err(_) if desired_port != 0 => {
                            start_p2p_node(P2pNodeOptions {
                                identity: identity.clone(),
                                room_name: invite.name.clone(),
                                room_secret: invite.secret.clone(),
                                bootstrap_peers: invite.bootstrap.clone(),
                                bootstrap_addrs: vec![],
                                db_path: Some(get_p2p_db_path()),
                                host: "127.0.0.1".to_string(),
                                port: 0,
                                local_token: Some(local_token.clone()),
                                use_n0_network: true,
                                relay_policy: relay_policy.clone(),
                                enable_lan_discovery: true,
                                log_stderr: true,
                            })
                            .await?
                        }
                        Err(e) => return Err(e),
                    };

                    save_daemon_state(&DaemonRuntimeState {
                        pid: std::process::id(),
                        url: node.url.clone(),
                        token: local_token,
                        room_name: invite.name.clone(),
                        room_id,
                        handle: identity.handle.clone(),
                        peer_id: identity.peer_id.clone(),
                        started_at: now_ms(),
                    })?;

                    eprintln!(
                        "[hallway-p2p] iroh room=\"{}\" relay={} handle={} peer={} listening on {}",
                        node.room_name,
                        relay_policy.as_str(),
                        node.identity.handle,
                        node.identity.peer_id,
                        node.url
                    );

                    wait_for_shutdown_signal().await;
                    if let Some(cur) = load_daemon_state() {
                        if cur.pid == std::process::id() {
                            clear_daemon_state();
                        }
                    }
                    node.close().await;
                }
                DaemonAction::Start => {
                    let st = ensure_background_daemon().await?;
                    if cli.json {
                        println!("{}", serde_json::to_string_pretty(&st)?);
                    } else {
                        println!(
                            "Hallway P2P daemon running on {} (pid={}, room={})",
                            st.url, st.pid, st.room_name
                        );
                    }
                }
                DaemonAction::Stop => {
                    let stopped = stop_background_daemon().await;
                    println!(
                        "{}",
                        if stopped {
                            "Stopped Hallway P2P daemon."
                        } else {
                            "No running Hallway P2P daemon."
                        }
                    );
                }
                DaemonAction::Status => {
                    if let Some((st, s)) = get_running_daemon().await {
                        if cli.json {
                            println!(
                                "{}",
                                serde_json::to_string_pretty(&json!({ "state": st, "status": s }))?
                            );
                        } else {
                            println!("Hallway P2P daemon running on {} (pid={})", st.url, st.pid);
                            println!(
                                "  Room:    {} (id={}…, relay={})",
                                s.room_name,
                                &s.room_id[..12.min(s.room_id.len())],
                                s.relay_policy
                            );
                            if !s.iroh_relays.is_empty() {
                                println!("  Relays:  {}", s.iroh_relays.join(", "));
                            }
                            println!("  Me:      {} (peer={})", s.handle, s.peer_id);
                            println!(
                                "  Peers:   {} connected / {} known{}",
                                s.connected_peers.len(),
                                s.known_peers,
                                if s.connected_peers.is_empty() {
                                    String::new()
                                } else {
                                    format!(
                                        " ({})",
                                        s.connected_peers
                                            .iter()
                                            .map(|p| {
                                                let rtt = p
                                                    .rtt_ms
                                                    .map(|ms| format!(" {ms}ms"))
                                                    .unwrap_or_default();
                                                format!("{}: {}{}", p.handle, p.connection_type, rtt)
                                            })
                                            .collect::<Vec<_>>()
                                            .join(", ")
                                    )
                                }
                            );
                            println!(
                                "  Agents:  {} local, {} remote, {} queued outbox",
                                s.local_endpoints, s.remote_endpoints, s.pending_outbox
                            );
                        }
                    } else if cli.json {
                        println!("{}", json!({ "running": false }));
                    } else {
                        println!("Hallway P2P daemon is not running.");
                    }
                }
            }
            return Ok(());
        }

        Commands::Relay {
            host,
            port,
            db,
            allow_users,
            dev_auth,
        } => {
            let allowed: Vec<String> = allow_users
                .as_deref()
                .unwrap_or("")
                .split(',')
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .map(str::to_string)
                .collect();
            let db_path = db.clone().or_else(|| {
                Some(hallway::config::get_state_dir().join("relay.db"))
            });
            let running = start_relay_server(RelayOptions {
                host: host.clone(),
                port: *port,
                db_path: db_path.clone(),
                allow_dev_auth: *dev_auth,
                trust_tailscale_headers: true,
                allowed_users: allowed.clone(),
                rate_limit_per_minute: 60,
            })
            .await?;
            eprintln!(
                "[hallway-relay] listening on {} (db={:?}, devAuth={}, allowedUsers={})",
                running.url,
                db_path,
                dev_auth,
                if allowed.is_empty() {
                    "*".to_string()
                } else {
                    allowed.join(",")
                }
            );
            wait_for_shutdown_signal().await;
            running.close().await;
            return Ok(());
        }

        _ => {}
    }

    let allow_unconfigured = matches!(cli.command, Commands::Mcp { .. } | Commands::Doctor);
    let (client, mode) = resolve_client(&cli, allow_unconfigured).await?;

    match cli.command {
        Commands::Peers => {
            let Some(st) = client.p2p_status(Some(Duration::from_secs(5))).await? else {
                return Err(anyhow!(
                    "Not in P2P mode (connected to central relay). Run `hallway room create` or `hallway room join` for P2P mode."
                ));
            };
            if cli.json {
                println!("{}", serde_json::to_string_pretty(&st)?);
            } else {
                println!(
                    "Room \"{}\" (relay={}) — {} (peer={})",
                    st.room_name, st.relay_policy, st.handle, st.peer_id
                );
                if st.connected_peers.is_empty() {
                    println!("No teammates connected yet. Share your invite with `hallway room show`.");
                } else {
                    for p in st.connected_peers {
                        let rtt = p
                            .rtt_ms
                            .map(|ms| format!("{ms}ms"))
                            .unwrap_or_else(|| "-".to_string());
                        let addr = p.remote_addr.as_deref().unwrap_or("-");
                        println!(
                            "  {:<18} {:<8} {:<7} {:<36} peer={}",
                            p.handle,
                            p.connection_type,
                            rtt,
                            addr,
                            &p.peer_id[..12.min(p.peer_id.len())]
                        );
                    }
                }
            }
        }

        Commands::Whoami => {
            let me = client.whoami(Some(Duration::from_secs(10))).await?;
            if cli.json {
                println!("{}", serde_json::to_string_pretty(&me)?);
            } else {
                println!(
                    "{} ({}, auth={}) @ {}",
                    me.handle, me.login, me.auth_method, client.base_url
                );
            }
        }

        Commands::Agents {
            owner,
            query,
            online,
            shared_with_me,
        } => {
            let eps = if shared_with_me {
                client
                    .list_shared_with_me(owner.as_deref(), query.as_deref(), !online)
                    .await?
            } else {
                client
                    .list_endpoints(owner.as_deref(), query.as_deref(), !online)
                    .await?
            };
            if cli.json {
                println!("{}", serde_json::to_string_pretty(&eps)?);
            } else if eps.is_empty() {
                if shared_with_me {
                    println!("No threads shared with you.");
                } else {
                    println!("No advertised agents.");
                }
            } else {
                for ep in eps {
                    let state = if ep.presence == EndpointPresence::MachineOffline {
                        "machine-offline"
                    } else {
                        ep.status.as_str()
                    };
                    let allow = if ep.allowlist.is_empty() {
                        "approval".to_string()
                    } else {
                        ep.allowlist.join(",")
                    };
                    let note = if ep.status_note.is_empty() {
                        String::new()
                    } else {
                        format!(" — {}", ep.status_note)
                    };
                    println!(
                        "{:<28} {:<16} {:<11} {} [allow={}]{}",
                        ep.id,
                        state,
                        ep.mode.as_str(),
                        ep.title,
                        allow,
                        note
                    );
                }
            }
        }

        Commands::Advertise {
            slug,
            title,
            desc,
            allow,
            mode: mode_str,
            status,
            note,
            agent_kind,
            project,
            branch,
        } => {
            let allowlist: Vec<String> = allow
                .unwrap_or_default()
                .split(',')
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .map(str::to_string)
                .collect();
            let cwd = std::env::current_dir().unwrap_or_else(|_| PathBuf::from("."));
            let (gp, gb) = if project.is_none() || branch.is_none() {
                detect_git_context(&cwd)
            } else {
                (String::new(), String::new())
            };
            let ep = client
                .advertise_endpoint(&AdvertiseEndpointInput {
                    slug,
                    title,
                    description: desc,
                    agent_kind,
                    machine: hostname_string(),
                    project: project.unwrap_or(gp),
                    branch: branch.unwrap_or(gb),
                    status: EndpointStatus::parse(&status).unwrap_or(EndpointStatus::Idle),
                    status_note: note,
                    allowlist,
                    mode: EndpointMode::parse(&mode_str).unwrap_or(EndpointMode::AskOnly),
                    ttl_ms: DEFAULT_ENDPOINT_TTL_MS,
                })
                .await?;
            if cli.json {
                println!("{}", serde_json::to_string_pretty(&ep)?);
            } else {
                println!(
                    "Advertised {} ({}, allow=[{}])",
                    ep.id,
                    ep.mode.as_str(),
                    ep.allowlist.join(", ")
                );
            }
        }

        Commands::Unadvertise { slug } => {
            let ep_id = resolve_full_endpoint(&client, &slug).await?;
            client.unadvertise_endpoint(&ep_id).await?;
            println!("Unadvertised {ep_id}");
        }

        Commands::Status { slug, status, note } => {
            let st = EndpointStatus::parse(&status)
                .ok_or_else(|| anyhow!("Invalid status \"{status}\""))?;
            let ep_id = resolve_full_endpoint(&client, &slug).await?;
            let ep = client.heartbeat(&ep_id, Some(st), note).await?;
            if cli.json {
                println!("{}", serde_json::to_string_pretty(&ep)?);
            } else {
                println!(
                    "{}: {} ({}){}",
                    ep.id,
                    ep.status.as_str(),
                    ep.presence.as_str(),
                    if ep.status_note.is_empty() {
                        String::new()
                    } else {
                        format!(" — {}", ep.status_note)
                    }
                );
            }
        }

        Commands::Send {
            target,
            message,
            from,
            conv,
            wait,
        } => {
            let body = message.join(" ");
            let from_ep = match from {
                Some(f) => Some(resolve_full_endpoint(&client, &f).await?),
                None => None,
            };
            let res = client
                .send_message(&SendMessageInput {
                    to_endpoint: target.clone(),
                    from_endpoint: from_ep,
                    conversation_id: conv,
                    reply_to: None,
                    body,
                })
                .await?;

            if let Some(wait_sec) = wait {
                if !res.requires_approval && res.target_presence == EndpointPresence::Online {
                    let secs = wait_sec.clamp(1, 60);
                    let waited = client
                        .wait_for_reply_to(
                            &res.conversation.id,
                            res.message.seq,
                            Some(&res.message.id),
                            secs * 1000,
                        )
                        .await?;
                    if cli.json {
                        println!(
                            "{}",
                            serde_json::to_string_pretty(&json!({ "sent": res, "waited": waited }))?
                        );
                    } else if let Some(reply) = waited.reply {
                        println!(
                            "[{} msg={} conv={}]:\n{}",
                            reply.from_endpoint, reply.id, res.conversation.id, reply.body
                        );
                    } else {
                        println!(
                            "Sent {} (conv={}); no reply within {secs}s.",
                            res.message.id, res.conversation.id
                        );
                    }
                    return Ok(());
                }
            }

            if cli.json {
                println!("{}", serde_json::to_string_pretty(&res)?);
            } else {
                let extra = if res.requires_approval {
                    " [PENDING OWNER APPROVAL]"
                } else if res.target_presence == EndpointPresence::MachineOffline {
                    " [TARGET MACHINE OFFLINE — QUEUED]"
                } else {
                    ""
                };
                println!(
                    "Sent {} → {} (conv={}, turn={}){extra}",
                    res.message.id,
                    target,
                    res.conversation.id,
                    res.conversation.turn_count
                );
            }
        }

        Commands::Reply {
            message_id,
            message,
            from,
        } => {
            let body = message.join(" ");
            let from_ep = match from {
                Some(f) => Some(resolve_full_endpoint(&client, &f).await?),
                None => None,
            };
            let res = client
                .reply_message(&message_id, &body, from_ep.as_deref())
                .await?;
            if cli.json {
                println!("{}", serde_json::to_string_pretty(&res)?);
            } else {
                println!(
                    "Replied {} → {} (conv={}, turn={})",
                    res.message.id,
                    res.message.to_endpoint,
                    res.conversation.id,
                    res.conversation.turn_count
                );
            }
        }

        Commands::Inbox {
            slug,
            after,
            all,
            ack,
        } => {
            let ep_id = resolve_full_endpoint(&client, &slug).await?;
            let inbox = client.get_inbox(&ep_id, after, all, None, 50).await?;
            if ack {
                for m in &inbox.messages {
                    let _ = client.ack_message(&m.id).await;
                }
            }
            if cli.json {
                println!("{}", serde_json::to_string_pretty(&inbox)?);
            } else if inbox.messages.is_empty() {
                println!("Inbox {ep_id} is empty (cursor={}).", inbox.cursor);
            } else {
                for m in &inbox.messages {
                    println!(
                        "{}\n",
                        format_inbound_message(m, EndpointMode::AskOnly, None)
                    );
                }
                println!("cursor={}", inbox.cursor);
            }
        }

        Commands::Approvals { endpoint } => {
            let ep = match endpoint {
                Some(e) => Some(resolve_full_endpoint(&client, &e).await?),
                None => None,
            };
            let msgs = client.list_approvals(ep.as_deref()).await?;
            if cli.json {
                println!("{}", serde_json::to_string_pretty(&msgs)?);
            } else if msgs.is_empty() {
                println!("No pending approvals.");
            } else {
                for m in msgs {
                    let preview: String = m.body.chars().take(100).collect();
                    println!("{}  from={} -> {}  {preview}", m.id, m.from_endpoint, m.to_endpoint);
                }
            }
        }

        Commands::Approve {
            message_id,
            allow_user,
        } => {
            let m = client.approve_message(&message_id, allow_user).await?;
            println!("Approved {} (state={})", m.id, m.state.as_str());
        }

        Commands::Reject { message_id } => {
            let m = client.reject_message(&message_id).await?;
            println!("Rejected {}", m.id);
        }

        Commands::SharedChats => run_shared_chats_browser(client).await?,

        Commands::ThreadView {
            endpoint,
            after,
            watch,
        } => {
            use hallway::thread_view::{ThreadRow, ThreadView};
            let mut revision = after;
            let mut previous_state = "";
            loop {
                let view = match client.thread_view(&endpoint, revision.as_deref()).await {
                    Ok(view) => view,
                    Err(_) if watch => ThreadView::Offline,
                    Err(error) => return Err(error.into()),
                };
                match &view {
                    ThreadView::Snapshot { snapshot } => revision = Some(snapshot.revision.clone()),
                    ThreadView::Unavailable => revision = None,
                    _ => {}
                }
                let state = match &view {
                    ThreadView::Snapshot { .. } | ThreadView::Unchanged => "connected",
                    ThreadView::Unavailable => "unavailable",
                    ThreadView::Offline => "offline",
                };
                if !watch || matches!(&view, ThreadView::Snapshot { .. }) || state != previous_state
                {
                    if cli.json {
                        println!("{}", serde_json::to_string(&view)?);
                    } else {
                        let display = |value: &str| -> String {
                            value
                                .chars()
                                .filter(|c| !c.is_control() || matches!(*c, '\n' | '\t'))
                                .collect()
                        };
                        match view {
                            ThreadView::Unavailable => {
                                println!("No live timeline is shared for {}.", display(&endpoint))
                            }
                            ThreadView::Offline => println!("Timeline offline."),
                            ThreadView::Unchanged => println!("Timeline unchanged."),
                            ThreadView::Snapshot { snapshot } => {
                                println!(
                                    "{} · {}{}",
                                    display(&snapshot.title),
                                    display(&snapshot.status),
                                    if snapshot.plan_mode {
                                        " · Plan mode"
                                    } else {
                                        ""
                                    }
                                );
                                if snapshot.truncated {
                                    println!("Showing recent activity.");
                                }
                                for row in snapshot.rows {
                                    match row {
                                        ThreadRow::Message { role, text, .. } => {
                                            println!("[{}] {}", display(&role), display(&text))
                                        }
                                        ThreadRow::Activity { label, status, .. } => {
                                            println!("  {} · {}", display(&label), display(&status))
                                        }
                                    }
                                }
                                for task in snapshot.tasks {
                                    println!(
                                        "  [{}] {}",
                                        display(&task.status),
                                        display(&task.text)
                                    );
                                }
                            }
                        }
                    }
                }
                previous_state = state;
                if !watch {
                    break;
                }
                tokio::time::sleep(Duration::from_secs(2)).await;
            }
        }

        Commands::Conv { conversation_id } => {
            let d = client.get_conversation(&conversation_id).await?;
            if cli.json {
                println!("{}", serde_json::to_string_pretty(&d)?);
            } else {
                println!(
                    "Conversation {} ({}, turns={})",
                    d.conversation.id,
                    d.conversation.state.as_str(),
                    d.conversation.turn_count
                );
                for m in d.messages {
                    println!(
                        "  [{}] {} {} -> {} ({}): {}",
                        m.seq,
                        m.id,
                        m.from_endpoint,
                        m.to_endpoint,
                        m.state.as_str(),
                        m.body
                    );
                }
            }
        }

        Commands::Audit { limit } => {
            let entries = client.list_audit(limit).await?;
            if cli.json {
                println!("{}", serde_json::to_string_pretty(&entries)?);
            } else {
                for e in entries {
                    println!(
                        "{}\t{}\tactor={}{}{}",
                        e.seq,
                        e.event_type,
                        e.actor,
                        e.endpoint_id
                            .as_deref()
                            .map(|s| format!(" ep={s}"))
                            .unwrap_or_default(),
                        e.message_id
                            .as_deref()
                            .map(|s| format!(" msg={s}"))
                            .unwrap_or_default()
                    );
                }
            }
        }

        Commands::Watch {
            slug,
            adapter,
            thread,
            exec,
            mode: mode_str,
        } => {
            let ep_id = resolve_full_endpoint(&client, &slug).await?;
            let cancel = CancellationToken::new();
            let c = cancel.clone();
            tokio::spawn(async move {
                wait_for_shutdown_signal().await;
                c.cancel();
            });
            run_watch(
                WatchOptions {
                    client,
                    endpoint_id: ep_id,
                    mode: EndpointMode::parse(&mode_str).unwrap_or(EndpointMode::AskOnly),
                    adapter: WatchAdapter::parse(&adapter)?,
                    codex_thread: thread,
                    exec_cmd: exec,
                    heartbeat_ms: 30_000,
                },
                cancel,
            )
            .await?;
        }

        Commands::Mcp {
            client: host,
            endpoint,
            mode: mode_str,
            channel,
        } => {
            let cancel = CancellationToken::new();
            let c = cancel.clone();
            tokio::spawn(async move {
                wait_for_shutdown_signal().await;
                c.cancel();
            });
            let mut opts = McpServerOptions::new(client);
            opts.endpoint_id = endpoint;
            opts.mode = mode_str.as_deref().and_then(EndpointMode::parse);
            if host == Some(hallway::native::Host::Codex) && channel {
                anyhow::bail!("Use --channel with Claude Code, not the Codex adapter.");
            }
            opts.enable_channel = channel;
            opts.native = host.map(|h| hallway::native::Native::new(
                h, &hallway::config::get_state_dir(),
                if h == hallway::native::Host::ClaudeCode {
                    std::env::var("CLAUDE_CODE_SESSION_ID").ok()
                } else { None },
            ));
            run_mcp_server(opts, BufReader::new(tokio::io::stdin()), tokio::io::stdout(), cancel)
                .await?;
        }

        Commands::Doctor => {
            let cfg_path = get_config_path();
            let cfg_exists = cfg_path.exists();
            let start = Instant::now();
            let health = client.health(Some(Duration::from_secs(5))).await;
            let latency_ms = start.elapsed().as_millis();
            let reachable = health.as_ref().map(|h| h.ok).unwrap_or(false);
            let whoami = if reachable {
                client.whoami(Some(Duration::from_secs(5))).await.ok()
            } else {
                None
            };
            let p2p = if reachable {
                client
                    .p2p_status(Some(Duration::from_secs(5)))
                    .await
                    .ok()
                    .flatten()
            } else {
                None
            };
            let (total_eps, online_eps, pending_approvals) = if whoami.is_some() {
                let eps = client.list_endpoints(None, None, true).await.unwrap_or_default();
                let on = eps
                    .iter()
                    .filter(|e| e.presence == EndpointPresence::Online)
                    .count();
                let app = client.list_approvals(None).await.unwrap_or_default().len();
                (eps.len(), on, app)
            } else {
                (0, 0, 0)
            };

            if cli.json {
                println!(
                    "{}",
                    serde_json::to_string_pretty(&json!({
                        "version": VERSION,
                        "transportMode": mode,
                        "configPath": cfg_path,
                        "configExists": cfg_exists,
                        "url": client.base_url,
                        "reachable": reachable,
                        "latencyMs": latency_ms,
                        "user": whoami,
                        "p2p": p2p,
                        "totalEndpoints": total_eps,
                        "onlineEndpoints": online_eps,
                        "pendingApprovals": pending_approvals
                    }))?
                );
                if !reachable || whoami.is_none() {
                    std::process::exit(1);
                }
            } else {
                println!("Hallway Doctor (v{VERSION}, Rust + iroh, mode={mode})");
                println!(
                    "  ✓ Config:  {} ({})",
                    cfg_path.display(),
                    if cfg_exists { "found" } else { "defaults/env" }
                );
                match &health {
                    Ok(h) => println!(
                        "  ✓ {}:  {} (v{}, {}ms)",
                        if mode == "p2p" { "Daemon" } else { "Relay" },
                        client.base_url,
                        h.version,
                        latency_ms
                    ),
                    Err(e) => println!(
                        "  ✗ {}:  {} — {e}",
                        if mode == "p2p" { "Daemon" } else { "Relay" },
                        client.base_url
                    ),
                }
                if let Some(u) = whoami {
                    println!("  ✓ Auth:    {} ({}, method={})", u.handle, u.login, u.auth_method);
                    if let Some(p) = p2p {
                        let direct_n = p
                            .connected_peers
                            .iter()
                            .filter(|x| x.connection_type == "direct")
                            .count();
                        let relayed_n = p
                            .connected_peers
                            .iter()
                            .filter(|x| x.connection_type == "relayed")
                            .count();
                        println!(
                            "  ✓ iroh:    room=\"{}\" relay={} peer={} ({} connected: {} direct / {} relayed, {} known, {} queued outbox)",
                            p.room_name,
                            p.relay_policy,
                            p.peer_id,
                            p.connected_peers.len(),
                            direct_n,
                            relayed_n,
                            p.known_peers,
                            p.pending_outbox
                        );
                    }
                    println!(
                        "  ✓ Agents:  {online_eps} online / {total_eps} total, {pending_approvals} pending approvals"
                    );
                    println!("\nEverything looks ready! Run `hallway mcp-config` to wire up Claude Code, Cursor, or Codex.");
                } else {
                    println!("  ✗ Auth:    unauthenticated or unreachable");
                    println!("\nTroubleshooting:");
                    println!("  - Zero-admin P2P: run `hallway room create --name my-team`");
                    println!("  - Central relay:  check Tailscale or run `hallway config set url <relay-url>`");
                    std::process::exit(1);
                }
            }
        }

        Commands::Room { .. }
        | Commands::Daemon { .. }
        | Commands::Config { .. }
        | Commands::ClientHook { .. }
        | Commands::McpConfig { .. }
        | Commands::Relay { .. } => unreachable!(),
    }

    Ok(())
}

async fn wait_for_shutdown_signal() {
    #[cfg(unix)]
    {
        use tokio::signal::unix::{signal, SignalKind};
        let mut sigterm = signal(SignalKind::terminate()).ok();
        tokio::select! {
            _ = tokio::signal::ctrl_c() => {}
            _ = async {
                if let Some(ref mut s) = sigterm {
                    s.recv().await;
                } else {
                    std::future::pending::<()>().await;
                }
            } => {}
        }
    }
    #[cfg(not(unix))]
    {
        let _ = tokio::signal::ctrl_c().await;
    }
}
