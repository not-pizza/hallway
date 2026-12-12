use serde_json::json;

pub struct McpConfigOptions<'a> {
    pub client: &'a str,
    pub command: &'a str,
    pub endpoint: Option<&'a str>,
    pub channel: bool,
    pub url: Option<&'a str>,
}

pub fn render_mcp_config(opts: McpConfigOptions<'_>) -> String {
    let mut base_args = vec!["mcp".to_string()];
    if opts.client == "codex" && !opts.channel {
        base_args.extend(["--client".to_string(), "codex".to_string()]);
    }
    if opts.channel || opts.client == "claude-code" {
        base_args.push("--channel".to_string());
    }
    if let Some(ep) = opts.endpoint {
        base_args.push("--endpoint".to_string());
        base_args.push(ep.to_string());
    }
    if let Some(u) = opts.url {
        base_args.push("--url".to_string());
        base_args.push(u.to_string());
    }

    let non_channel_args: Vec<String> = base_args
        .iter()
        .filter(|a| a.as_str() != "--channel" || opts.channel)
        .cloned()
        .collect();

    let server_json = json!({
        "mcpServers": {
            "hallway": {
                "command": opts.command,
                "args": base_args,
            }
        }
    });

    match opts.client {
        "claude-code" => format!(
            "# Claude Code (channel delivery requires host opt-in):\nclaude mcp add hallway -- {} {}",
            opts.command,
            base_args.join(" ")
        ),
        "cursor" => format!(
            "# Cursor (~/.cursor/mcp.json or .cursor/mcp.json):\n{}",
            serde_json::to_string_pretty(&server_json).unwrap()
        ),
        "claude-desktop" => format!(
            "# Claude Desktop (claude_desktop_config.json):\n{}",
            serde_json::to_string_pretty(&server_json).unwrap()
        ),
        "vscode" => {
            let v = json!({
                "servers": {
                    "hallway": {
                        "type": "stdio",
                        "command": opts.command,
                        "args": base_args,
                    }
                }
            });
            format!(
                "# VS Code (.vscode/mcp.json):\n{}",
                serde_json::to_string_pretty(&v).unwrap()
            )
        }
        "codex" => format!(
            "# Codex CLI (~/.codex/config.toml):\n[mcp_servers.hallway]\ncommand = {}\nargs = [{}]",
            serde_json::to_string(opts.command).unwrap(),
            base_args
                .iter()
                .map(|a| serde_json::to_string(a).unwrap())
                .collect::<Vec<_>>()
                .join(", ")
        ),
        "json" => serde_json::to_string_pretty(&server_json).unwrap(),
        _ => {
            let mut cc = format!("claude mcp add hallway -- {} mcp --channel", opts.command);
            if let Some(ep) = opts.endpoint {
                cc.push_str(&format!(" --endpoint {ep}"));
            }
            if let Some(u) = opts.url {
                cc.push_str(&format!(" --url {u}"));
            }
            let mut codex_args = non_channel_args.clone();
            if !opts.channel {
                codex_args.extend(["--client".to_string(), "codex".to_string()]);
            }
            let generic = json!({
                "mcpServers": {
                    "hallway": {
                        "command": opts.command,
                        "args": non_channel_args,
                    }
                }
            });
            let vscode = json!({
                "servers": {
                    "hallway": {
                        "type": "stdio",
                        "command": opts.command,
                        "args": non_channel_args,
                    }
                }
            });
            format!(
                "# Claude Code (channel delivery requires host opt-in):\n{cc}\n\n\
                 # Cursor / Claude Desktop / generic MCP (mcp.json):\n{}\n\n\
                 # VS Code (.vscode/mcp.json):\n{}\n\n\
                 # Codex CLI (~/.codex/config.toml):\n[mcp_servers.hallway]\ncommand = {}\nargs = [{}]",
                serde_json::to_string_pretty(&generic).unwrap(),
                serde_json::to_string_pretty(&vscode).unwrap(),
                serde_json::to_string(opts.command).unwrap(),
                codex_args
                    .iter()
                    .map(|a| serde_json::to_string(a).unwrap())
                    .collect::<Vec<_>>()
                    .join(", ")
            )
        }
    }
}
