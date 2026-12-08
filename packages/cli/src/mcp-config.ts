export interface McpConfigSnippetOptions {
  client: string;
  command: string;
  endpoint?: string;
  channel?: boolean;
  url?: string;
}

export function renderMcpConfigSnippet(opts: McpConfigSnippetOptions): string {
  const baseArgs = ["mcp"];
  if (opts.channel || opts.client === "claude-code") {
    baseArgs.push("--channel");
  }
  if (opts.endpoint) {
    baseArgs.push("--endpoint", opts.endpoint);
  }
  if (opts.url) {
    baseArgs.push("--url", opts.url);
  }

  const nonChannelArgs = baseArgs.filter((a) => a !== "--channel" || opts.channel);
  const serverJson = {
    mcpServers: {
      hallway: {
        command: opts.command,
        args: baseArgs,
      },
    },
  };

  switch (opts.client) {
    case "claude-code":
      return [
        "# Claude Code (with live MCP Channel push delivery):",
        `claude mcp add hallway -- ${opts.command} ${baseArgs.join(" ")}`,
      ].join("\n");
    case "cursor":
      return [
        "# Cursor (~/.cursor/mcp.json or .cursor/mcp.json):",
        JSON.stringify(serverJson, null, 2),
      ].join("\n");
    case "claude-desktop":
      return [
        "# Claude Desktop (claude_desktop_config.json):",
        JSON.stringify(serverJson, null, 2),
      ].join("\n");
    case "vscode":
      return [
        "# VS Code (.vscode/mcp.json):",
        JSON.stringify(
          {
            servers: {
              hallway: {
                type: "stdio",
                command: opts.command,
                args: baseArgs,
              },
            },
          },
          null,
          2,
        ),
      ].join("\n");
    case "codex":
      return [
        "# Codex CLI (~/.codex/config.toml):",
        "[mcp_servers.hallway]",
        `command = ${JSON.stringify(opts.command)}`,
        `args = [${baseArgs.map((a) => JSON.stringify(a)).join(", ")}]`,
      ].join("\n");
    case "json":
      return JSON.stringify(serverJson, null, 2);
    default:
      return [
        "# Claude Code (live push via MCP Channels):",
        `claude mcp add hallway -- ${opts.command} mcp --channel${opts.endpoint ? ` --endpoint ${opts.endpoint}` : ""}${opts.url ? ` --url ${opts.url}` : ""}`,
        "",
        "# Cursor / Claude Desktop / generic MCP (mcp.json):",
        JSON.stringify(
          {
            mcpServers: {
              hallway: {
                command: opts.command,
                args: nonChannelArgs,
              },
            },
          },
          null,
          2,
        ),
        "",
        "# VS Code (.vscode/mcp.json):",
        JSON.stringify(
          {
            servers: {
              hallway: {
                type: "stdio",
                command: opts.command,
                args: nonChannelArgs,
              },
            },
          },
          null,
          2,
        ),
        "",
        "# Codex CLI (~/.codex/config.toml):",
        "[mcp_servers.hallway]",
        `command = ${JSON.stringify(opts.command)}`,
        `args = [${nonChannelArgs.map((a) => JSON.stringify(a)).join(", ")}]`,
      ].join("\n");
  }
}
