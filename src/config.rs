use std::fs;
use std::path::{Path, PathBuf};
use std::process::Command;

use anyhow::{Context, Result};
use base64::{engine::general_purpose::URL_SAFE_NO_PAD, Engine};
use iroh::SecretKey;
use rand::RngCore;
use serde::{Deserialize, Serialize};

use crate::protocol::{normalize_handle, now_ms};

pub const DEFAULT_P2P_PORT: u16 = 18844;

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct HallwayP2pConfig {
    pub room_name: String,
    pub invite_code: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub port: Option<u16>,
    /// Disable iroh relay fallback completely (direct IP/UDP connections only).
    #[serde(default)]
    pub direct_only: bool,
    /// Optional custom self-hosted iroh-relay URL(s) instead of n0's public relays.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub iroh_relays: Vec<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct HallwayConfig {
    #[serde(default = "default_mode")]
    pub mode: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub url: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub token: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub dev_user: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub p2p: Option<HallwayP2pConfig>,
}

fn default_mode() -> String {
    "p2p".to_string()
}

impl Default for HallwayConfig {
    fn default() -> Self {
        Self {
            mode: "p2p".to_string(),
            url: None,
            token: None,
            dev_user: None,
            p2p: None,
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct PeerIdentity {
    pub handle: String,
    pub display_name: String,
    /// Full iroh EndpointId (Ed25519 public key).
    pub peer_id: String,
    /// Base64url-encoded 32-byte Ed25519 secret seed.
    pub secret_key: String,
    pub created_at: i64,
}

impl PeerIdentity {
    pub fn generate(handle: &str, display_name: Option<&str>) -> Self {
        let mut seed = [0u8; 32];
        rand::rng().fill_bytes(&mut seed);
        let sk = SecretKey::from_bytes(&seed);
        let peer_id = sk.public().to_string();
        let norm = normalize_handle(handle);
        Self {
            handle: norm.clone(),
            display_name: display_name
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .unwrap_or(&norm)
                .to_string(),
            peer_id,
            secret_key: URL_SAFE_NO_PAD.encode(seed),
            created_at: now_ms(),
        }
    }

    pub fn to_iroh_secret_key(&self) -> Result<SecretKey> {
        let bytes = URL_SAFE_NO_PAD
            .decode(&self.secret_key)
            .context("invalid secret_key base64url in identity.json")?;
        let arr: [u8; 32] = bytes
            .try_into()
            .map_err(|_| anyhow::anyhow!("identity secret_key must be 32 bytes"))?;
        Ok(SecretKey::from_bytes(&arr))
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct DaemonRuntimeState {
    pub pid: u32,
    pub url: String,
    pub token: String,
    pub room_name: String,
    pub room_id: String,
    pub handle: String,
    pub peer_id: String,
    pub started_at: i64,
}

fn home_dir() -> PathBuf {
    std::env::var_os("HOME")
        .or_else(|| std::env::var_os("USERPROFILE"))
        .map(PathBuf::from)
        .unwrap_or_else(|| PathBuf::from("."))
}

pub fn get_config_path() -> PathBuf {
    std::env::var_os("HALLWAY_CONFIG")
        .map(PathBuf::from)
        .unwrap_or_else(|| home_dir().join(".config").join("hallway").join("config.json"))
}

pub fn get_identity_path() -> PathBuf {
    std::env::var_os("HALLWAY_IDENTITY")
        .map(PathBuf::from)
        .unwrap_or_else(|| {
            get_config_path()
                .parent()
                .unwrap_or_else(|| Path::new("."))
                .join("identity.json")
        })
}

pub fn get_state_dir() -> PathBuf {
    std::env::var_os("HALLWAY_STATE_DIR")
        .map(PathBuf::from)
        .unwrap_or_else(|| home_dir().join(".local").join("state").join("hallway"))
}

pub fn get_daemon_state_path() -> PathBuf {
    get_state_dir().join("daemon.json")
}

pub fn get_p2p_db_path() -> PathBuf {
    get_state_dir().join("p2p.db")
}

pub fn load_config() -> HallwayConfig {
    let path = get_config_path();
    let mut cfg = if let Ok(raw) = fs::read_to_string(&path) {
        serde_json::from_str::<HallwayConfig>(&raw).unwrap_or_default()
    } else {
        HallwayConfig::default()
    };
    if let Ok(env_url) = std::env::var("HALLWAY_URL") {
        if !env_url.trim().is_empty() {
            cfg.url = Some(env_url);
            cfg.mode = "relay".to_string();
        }
    } else if cfg.p2p.is_some() && cfg.mode != "relay" {
        cfg.mode = "p2p".to_string();
    } else if cfg.url.as_deref().map(|s| !s.trim().is_empty()).unwrap_or(false) && cfg.p2p.is_none() {
        cfg.mode = "relay".to_string();
    }
    if let Ok(tok) = std::env::var("HALLWAY_TOKEN") {
        if !tok.trim().is_empty() {
            cfg.token = Some(tok);
        }
    }
    if let Ok(dev) = std::env::var("HALLWAY_DEV_USER") {
        if !dev.trim().is_empty() {
            cfg.dev_user = Some(dev);
        }
    }
    cfg
}

pub fn save_config(cfg: &HallwayConfig) -> Result<()> {
    write_private_json(&get_config_path(), cfg)
}

pub fn load_identity() -> Option<PeerIdentity> {
    let raw = fs::read_to_string(get_identity_path()).ok()?;
    serde_json::from_str(&raw).ok()
}

pub fn save_identity(id: &PeerIdentity) -> Result<()> {
    write_private_json(&get_identity_path(), id)
}

pub fn load_or_create_identity(handle_override: Option<&str>) -> Result<PeerIdentity> {
    if let Some(mut existing) = load_identity() {
        // Ensure existing identity is valid for iroh (32-byte seed)
        if existing.to_iroh_secret_key().is_ok() {
            if let Some(h) = handle_override {
                let norm = normalize_handle(h);
                if norm != existing.handle {
                    existing.handle = norm;
                    existing.display_name = h.trim().to_string();
                    save_identity(&existing)?;
                }
            }
            return Ok(existing);
        }
    }
    let default_handle = handle_override
        .map(str::to_string)
        .or_else(|| std::env::var("USER").ok())
        .or_else(|| std::env::var("USERNAME").ok())
        .unwrap_or_else(|| "user".to_string());
    let id = PeerIdentity::generate(&default_handle, handle_override);
    save_identity(&id)?;
    Ok(id)
}

pub fn load_daemon_state() -> Option<DaemonRuntimeState> {
    let raw = fs::read_to_string(get_daemon_state_path()).ok()?;
    serde_json::from_str(&raw).ok()
}

pub fn save_daemon_state(state: &DaemonRuntimeState) -> Result<()> {
    write_private_json(&get_daemon_state_path(), state)
}

pub fn clear_daemon_state() {
    let _ = fs::remove_file(get_daemon_state_path());
}

pub fn load_cursor(endpoint_id: &str) -> i64 {
    let safe: String = endpoint_id
        .chars()
        .map(|c| {
            if c.is_ascii_alphanumeric() || matches!(c, '.' | '_' | '-') {
                c
            } else {
                '_'
            }
        })
        .collect();
    let path = get_state_dir().join("cursors").join(format!("{safe}.cursor"));
    fs::read_to_string(path)
        .ok()
        .and_then(|s| s.trim().parse::<i64>().ok())
        .unwrap_or(0)
}

pub fn save_cursor(endpoint_id: &str, seq: i64) -> Result<()> {
    let safe: String = endpoint_id
        .chars()
        .map(|c| {
            if c.is_ascii_alphanumeric() || matches!(c, '.' | '_' | '-') {
                c
            } else {
                '_'
            }
        })
        .collect();
    let path = get_state_dir().join("cursors").join(format!("{safe}.cursor"));
    if let Some(parent) = path.parent() {
        fs::create_dir_all(parent)?;
    }
    fs::write(path, format!("{seq}\n"))?;
    Ok(())
}

pub fn hostname_string() -> String {
    Command::new("hostname")
        .output()
        .ok()
        .and_then(|o| {
            if o.status.success() {
                let s = String::from_utf8_lossy(&o.stdout).trim().to_string();
                if !s.is_empty() {
                    return Some(s);
                }
            }
            None
        })
        .or_else(|| std::env::var("HOSTNAME").ok())
        .unwrap_or_else(|| "localhost".to_string())
}

pub fn detect_git_context(cwd: &Path) -> (String, String) {
    let project = Command::new("git")
        .args(["rev-parse", "--show-toplevel"])
        .current_dir(cwd)
        .output()
        .ok()
        .filter(|o| o.status.success())
        .and_then(|o| {
            let p = String::from_utf8_lossy(&o.stdout).trim().to_string();
            Path::new(&p)
                .file_name()
                .map(|n| n.to_string_lossy().to_string())
        })
        .unwrap_or_default();

    let branch = Command::new("git")
        .args(["rev-parse", "--abbrev-ref", "HEAD"])
        .current_dir(cwd)
        .output()
        .ok()
        .filter(|o| o.status.success())
        .map(|o| String::from_utf8_lossy(&o.stdout).trim().to_string())
        .filter(|b| !b.is_empty() && b != "HEAD")
        .unwrap_or_default();

    (project, branch)
}

fn write_private_json<T: Serialize>(path: &Path, val: &T) -> Result<()> {
    if let Some(parent) = path.parent() {
        fs::create_dir_all(parent)?;
    }
    let body = format!("{}\n", serde_json::to_string_pretty(val)?);
    fs::write(path, body)?;
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        let _ = fs::set_permissions(path, fs::Permissions::from_mode(0o600));
    }
    Ok(())
}
