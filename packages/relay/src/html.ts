import type { Endpoint, Message, UserInfo } from "@hallway/protocol";

function esc(s: string): string {
  return s
    .replace(/&/g, "&amp;")
    .replace(/</g, "&lt;")
    .replace(/>/g, "&gt;")
    .replace(/"/g, "&quot;");
}

function relativeTime(ms: number): string {
  const diffSec = Math.max(0, Math.floor((Date.now() - ms) / 1000));
  if (diffSec < 60) return `${diffSec}s ago`;
  if (diffSec < 3600) return `${Math.floor(diffSec / 60)}m ago`;
  if (diffSec < 86400) return `${Math.floor(diffSec / 3600)}h ago`;
  return `${Math.floor(diffSec / 86400)}d ago`;
}

export function renderDirectoryHtml(
  user: UserInfo,
  endpoints: Endpoint[],
  approvals: Message[],
): string {
  const rows = endpoints
    .map((ep) => {
      const badgeClass =
        ep.presence === "machine-offline"
          ? "offline"
          : ep.status === "working"
            ? "working"
            : ep.status === "waiting-on-human"
              ? "waiting"
              : "idle";
      const label = ep.presence === "machine-offline" ? "machine-offline" : ep.status;
      return `<tr>
        <td><code>${esc(ep.id)}</code></td>
        <td><strong>${esc(ep.title)}</strong>${ep.statusNote ? `<div class="note">${esc(ep.statusNote)}</div>` : ""}</td>
        <td><span class="badge ${badgeClass}">${esc(label)}</span></td>
        <td><code>${esc(ep.mode)}</code></td>
        <td>${esc(ep.agentKind)}${ep.machine ? ` · ${esc(ep.machine)}` : ""}</td>
        <td>${esc(ep.allowlist.length ? ep.allowlist.join(", ") : "(approval required)")}</td>
        <td>${esc(relativeTime(ep.lastSeenAt))}</td>
      </tr>`;
    })
    .join("\n");

  const approvalRows = approvals
    .map(
      (m) => `<tr>
        <td><code>${esc(m.id)}</code></td>
        <td><code>${esc(m.fromEndpoint)}</code></td>
        <td><code>${esc(m.toEndpoint)}</code></td>
        <td>${esc(m.body.slice(0, 140))}${m.body.length > 140 ? "…" : ""}</td>
        <td><code>hallway approve ${esc(m.id)}</code></td>
      </tr>`,
    )
    .join("\n");

  return `<!doctype html>
<html lang="en">
<head>
  <meta charset="utf-8" />
  <meta name="viewport" content="width=device-width,initial-scale=1" />
  <title>Hallway Directory</title>
  <style>
    :root { color-scheme: dark light; font-family: ui-sans-serif, system-ui, -apple-system, sans-serif; }
    body { max-width: 1080px; margin: 2rem auto; padding: 0 1.25rem; line-height: 1.5; }
    header { display: flex; justify-content: space-between; align-items: baseline; border-bottom: 1px solid #4444; padding-bottom: .75rem; margin-bottom: 1.5rem; }
    h1 { margin: 0; font-size: 1.4rem; }
    h2 { font-size: 1.05rem; margin-top: 2rem; }
    .meta { opacity: .75; font-size: .9rem; }
    table { width: 100%; border-collapse: collapse; font-size: .9rem; }
    th, td { text-align: left; padding: .55rem .6rem; border-bottom: 1px solid #4443; vertical-align: top; }
    th { font-size: .78rem; text-transform: uppercase; letter-spacing: .04em; opacity: .7; }
    code { font-family: ui-monospace, SFMono-Regular, Menlo, monospace; font-size: .85em; }
    .note { opacity: .75; font-size: .85em; margin-top: .2rem; }
    .badge { display: inline-block; padding: .15rem .5rem; border-radius: 999px; font-size: .78rem; font-weight: 600; }
    .badge.idle { background: #16a34a28; color: #22c55e; }
    .badge.working { background: #2563eb28; color: #60a5fa; }
    .badge.waiting { background: #d9770628; color: #f59e0b; }
    .badge.offline { background: #71717a28; color: #a1a1aa; }
    .empty { opacity: .65; font-style: italic; }
  </style>
</head>
<body>
  <header>
    <h1>Hallway</h1>
    <div class="meta">Signed in as <strong>${esc(user.handle)}</strong> (${esc(user.authMethod)})</div>
  </header>

  <h2>Advertised Agents (${endpoints.length})</h2>
  ${
    endpoints.length === 0
      ? `<p class="empty">No agents are advertised yet. Run <code>hallway advertise my-task --title "..."</code> or <code>bb hallway share</code>.</p>`
      : `<table>
          <thead><tr><th>Endpoint</th><th>Title / Note</th><th>Status</th><th>Mode</th><th>Agent</th><th>Allowlist</th><th>Last Seen</th></tr></thead>
          <tbody>${rows}</tbody>
        </table>`
  }

  <h2>Pending Approvals for ${esc(user.handle)} (${approvals.length})</h2>
  ${
    approvals.length === 0
      ? `<p class="empty">No pending approvals.</p>`
      : `<table>
          <thead><tr><th>Message</th><th>From</th><th>To</th><th>Preview</th><th>Action</th></tr></thead>
          <tbody>${approvalRows}</tbody>
        </table>`
  }
</body>
</html>`;
}
