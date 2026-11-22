import { useCallback, useEffect, useMemo, useState } from "react";
import {
  ThreadChat,
  definePluginApp,
  experimental_Icon as BbIcon,
  experimental_THREAD_INFO_ROW_GROUPS,
  experimental_THREAD_INFO_SECTION_GROUPS,
  experimental_ThreadContextCardRow as ThreadContextCardRow,
  useBbNavigate,
  useRealtime,
  useRealtimeConnectionState,
  useRpc,
  type ExperimentalThreadContextCardProps,
  type ExperimentalThreadRowMetadataDataInput,
  type ExperimentalThreadRowMetadataProps,
  type PluginNavPanelProps,
} from "@get-bb/plugin-sdk/app";
import { toast } from "sonner";
import type {
  CandidateThread,
  ForkRecordView,
  HallwayStateResponse,
  SharedThreadView,
  rpcContract,
} from "./server.js";

const HALLWAY_CHANGED = "hallway-changed";

function formatRelative(ms: number): string {
  const diff = Math.max(0, Math.floor((Date.now() - ms) / 1000));
  if (diff < 60) return `${diff}s ago`;
  if (diff < 3600) return `${Math.floor(diff / 60)}m ago`;
  if (diff < 86400) return `${Math.floor(diff / 3600)}h ago`;
  return `${Math.floor(diff / 86400)}d ago`;
}

function useHallwayState() {
  const rpc = useRpc<typeof rpcContract>();
  const conn = useRealtimeConnectionState();
  const [state, setState] = useState<HallwayStateResponse | null>(null);
  const [loading, setLoading] = useState(true);
  const [refreshing, setRefreshing] = useState(false);

  const load = useCallback(
    async (silent = false) => {
      if (silent) setRefreshing(true);
      else setLoading(true);
      try {
        const res = await rpc.call("state", null);
        setState(res);
      } catch (err) {
        if (!silent) {
          toast.error(err instanceof Error ? err.message : "Failed to load Hallway state");
        }
      } finally {
        setLoading(false);
        setRefreshing(false);
      }
    },
    [rpc],
  );

  useEffect(() => {
    void load(false);
  }, [load]);

  useRealtime(HALLWAY_CHANGED, () => {
    void load(true);
  });

  // Periodic light refresh for relay presence TTLs & coworkers
  useEffect(() => {
    const id = setInterval(() => {
      void load(true);
    }, 15_000);
    return () => clearInterval(id);
  }, [load]);

  // Reconcile after realtime reconnect
  const [seenConnected, setSeenConnected] = useState(false);
  useEffect(() => {
    if (conn === "connected") {
      if (seenConnected) void load(true);
      else setSeenConnected(true);
    }
  }, [conn, seenConnected, load]);

  return { state, loading, refreshing, refresh: () => void load(true) };
}

function StatusPill({
  label,
  tone = "neutral",
  pulse = false,
}: {
  label: string;
  tone?: "neutral" | "success" | "info" | "warning" | "danger";
  pulse?: boolean;
}) {
  const styles: Record<typeof tone, string> = {
    neutral: "bg-muted text-muted-foreground border-border",
    success: "bg-secondary text-foreground border-border",
    info: "bg-primary/15 text-primary border-primary/30",
    warning: "bg-accent text-accent-foreground border-border",
    danger: "bg-destructive/15 text-destructive border-destructive/30",
  };
  return (
    <span
      className={`inline-flex items-center gap-1.5 rounded-full border px-2 py-0.5 text-[11px] font-medium leading-tight ${styles[tone]}`}
    >
      <span
        className={`h-1.5 w-1.5 rounded-full bg-current ${pulse ? "animate-pulse" : ""}`}
      />
      {label}
    </span>
  );
}

function forkTone(status: ForkRecordView["status"]) {
  if (status === "running") return { label: "Running fork", tone: "info" as const, pulse: true };
  if (status === "replied") return { label: "Replied", tone: "success" as const, pulse: false };
  if (status === "failed") return { label: "Failed", tone: "danger" as const, pulse: false };
  return { label: "Queued in main", tone: "warning" as const, pulse: false };
}

function ShareThreadModal({
  defaultAllowlist,
  defaultMode,
  onClose,
  onShared,
}: {
  defaultAllowlist: string;
  defaultMode: "ask-only" | "collaborate";
  onClose: () => void;
  onShared: () => void;
}) {
  const rpc = useRpc<typeof rpcContract>();
  const [candidates, setCandidates] = useState<CandidateThread[]>([]);
  const [loading, setLoading] = useState(true);
  const [selectedId, setSelectedId] = useState<string>("");
  const [slug, setSlug] = useState("");
  const [allowRaw, setAllowRaw] = useState(defaultAllowlist);
  const [mode, setMode] = useState<"ask-only" | "collaborate">(defaultMode);
  const [note, setNote] = useState("");
  const [submitting, setSubmitting] = useState(false);

  useEffect(() => {
    void (async () => {
      setLoading(true);
      try {
        const res = await rpc.call("candidate_threads", null);
        setCandidates(res.threads);
        const firstUnshared = res.threads.find((t) => !t.alreadyShared) ?? res.threads[0];
        if (firstUnshared) setSelectedId(firstUnshared.id);
      } catch (err) {
        toast.error(err instanceof Error ? err.message : "Failed to load threads");
      } finally {
        setLoading(false);
      }
    })();
  }, [rpc]);

  const handleSubmit = async (e: React.FormEvent) => {
    e.preventDefault();
    if (!selectedId) return;
    setSubmitting(true);
    try {
      const allowlist = allowRaw
        .split(",")
        .map((s) => s.trim().toLowerCase())
        .filter(Boolean);
      const res = await rpc.call("share_thread", {
        threadId: selectedId,
        slug: slug.trim() || undefined,
        allowlist,
        mode,
        statusNote: note.trim(),
      });
      if (res.relaySynced) {
        toast.success(`Shared as ${res.endpointId}`);
      } else {
        toast.warning(`Saved locally as ${res.endpointId} (relay offline: ${res.relayError})`);
      }
      onShared();
      onClose();
    } catch (err) {
      toast.error(err instanceof Error ? err.message : "Failed to share thread");
    } finally {
      setSubmitting(false);
    }
  };

  return (
    <div className="fixed inset-0 z-50 flex items-center justify-center bg-background/75 p-4 backdrop-blur-xs">
      <div className="w-full max-w-lg rounded-xl border border-border bg-card p-5 text-card-foreground shadow-lg">
        <div className="mb-4 flex items-center justify-between">
          <div>
            <h2 className="text-sm font-semibold">Share a BB thread on Hallway</h2>
            <p className="text-xs text-muted-foreground">
              Coworkers&apos; agents can ask questions without touching your main thread in ask-only mode.
            </p>
          </div>
          <button
            type="button"
            onClick={onClose}
            className="rounded-md p-1 text-muted-foreground hover:bg-muted hover:text-foreground"
            aria-label="Close"
          >
            <BbIcon name="X" className="h-4 w-4" />
          </button>
        </div>

        <form onSubmit={(e) => void handleSubmit(e)} className="space-y-3.5">
          <div>
            <label className="mb-1 block text-xs font-medium text-muted-foreground">Thread</label>
            {loading ? (
              <div className="rounded-md border border-border bg-muted/40 px-3 py-2 text-xs text-muted-foreground">
                Loading threads...
              </div>
            ) : (
              <select
                value={selectedId}
                onChange={(e) => setSelectedId(e.target.value)}
                className="w-full rounded-md border border-border bg-background px-3 py-2 text-xs text-foreground"
              >
                {candidates.map((t) => (
                  <option key={t.id} value={t.id}>
                    {t.title} ({t.status}){t.alreadyShared ? " — already shared" : ""}
                  </option>
                ))}
              </select>
            )}
          </div>

          <div className="grid grid-cols-2 gap-3">
            <div>
              <label className="mb-1 block text-xs font-medium text-muted-foreground">
                Delivery mode
              </label>
              <select
                value={mode}
                onChange={(e) => setMode(e.target.value as "ask-only" | "collaborate")}
                className="w-full rounded-md border border-border bg-background px-3 py-2 text-xs text-foreground"
              >
                <option value="ask-only">ask-only (isolated fork)</option>
                <option value="collaborate">collaborate (main thread)</option>
              </select>
            </div>
            <div>
              <label className="mb-1 block text-xs font-medium text-muted-foreground">
                Endpoint slug (optional)
              </label>
              <input
                type="text"
                value={slug}
                onChange={(e) => setSlug(e.target.value)}
                placeholder="auto from title"
                className="w-full rounded-md border border-border bg-background px-3 py-2 text-xs text-foreground placeholder:text-muted-foreground"
              />
            </div>
          </div>

          <div>
            <label className="mb-1 block text-xs font-medium text-muted-foreground">
              Allowlist (comma-separated handles, <code>*</code> for everyone, blank = require approval)
            </label>
            <input
              type="text"
              value={allowRaw}
              onChange={(e) => setAllowRaw(e.target.value)}
              placeholder="andre, chris"
              className="w-full rounded-md border border-border bg-background px-3 py-2 text-xs text-foreground placeholder:text-muted-foreground"
            />
          </div>

          <div>
            <label className="mb-1 block text-xs font-medium text-muted-foreground">
              Public status note (optional)
            </label>
            <input
              type="text"
              value={note}
              onChange={(e) => setNote(e.target.value)}
              placeholder="e.g. Refactoring OAuth refresh token rotation"
              className="w-full rounded-md border border-border bg-background px-3 py-2 text-xs text-foreground placeholder:text-muted-foreground"
            />
          </div>

          <div className="flex justify-end gap-2 pt-2">
            <button
              type="button"
              onClick={onClose}
              className="rounded-md border border-border bg-background px-3 py-1.5 text-xs font-medium text-foreground hover:bg-muted"
            >
              Cancel
            </button>
            <button
              type="submit"
              disabled={!selectedId || submitting}
              className="rounded-md bg-primary px-3 py-1.5 text-xs font-medium text-primary-foreground hover:opacity-90 disabled:opacity-50"
            >
              {submitting ? "Sharing..." : "Share thread"}
            </button>
          </div>
        </form>
      </div>
    </div>
  );
}

function SharedThreadCard({
  shared,
  forks,
  selectedForkId,
  onSelectFork,
  onRefresh,
}: {
  shared: SharedThreadView;
  forks: ForkRecordView[];
  selectedForkId: string | null;
  onSelectFork: (fork: ForkRecordView) => void;
  onRefresh: () => void;
}) {
  const rpc = useRpc<typeof rpcContract>();
  const navigate = useBbNavigate();
  const [editing, setEditing] = useState(false);
  const [allowRaw, setAllowRaw] = useState(shared.allowlist.join(", "));
  const [note, setNote] = useState(shared.statusNote);
  const [mode, setMode] = useState<"ask-only" | "collaborate">(shared.mode);
  const [busy, setBusy] = useState(false);

  const saveEdit = async () => {
    setBusy(true);
    try {
      const allowlist = allowRaw
        .split(",")
        .map((s) => s.trim().toLowerCase())
        .filter(Boolean);
      const res = await rpc.call("update_shared", {
        threadId: shared.threadId,
        mode,
        allowlist,
        statusNote: note.trim(),
      });
      if (res.relayError) toast.warning(`Updated locally (relay: ${res.relayError})`);
      else toast.success(`Updated ${shared.endpointId}`);
      setEditing(false);
      onRefresh();
    } catch (err) {
      toast.error(err instanceof Error ? err.message : "Failed to update");
    } finally {
      setBusy(false);
    }
  };

  const handleUnshare = async () => {
    setBusy(true);
    try {
      await rpc.call("unshare_thread", { threadId: shared.threadId });
      toast.success(`Unshared ${shared.endpointId}`);
      onRefresh();
    } catch (err) {
      toast.error(err instanceof Error ? err.message : "Failed to unshare");
    } finally {
      setBusy(false);
    }
  };

  const presenceLabel =
    shared.relayPresence === "machine-offline"
      ? "machine-offline"
      : shared.relayStatus ?? shared.threadStatus;

  const presenceTone =
    shared.relayPresence === "machine-offline"
      ? "neutral"
      : presenceLabel === "working" || presenceLabel === "active"
        ? "info"
        : "success";

  return (
    <div className="rounded-xl border border-border bg-card text-card-foreground">
      {/* Parent shared thread header */}
      <div className="flex flex-wrap items-start justify-between gap-3 p-4">
        <div className="min-w-0 flex-1 space-y-1.5">
          <div className="flex flex-wrap items-center gap-2">
            <button
              type="button"
              onClick={() => navigate.toThread(shared.threadId)}
              className="truncate text-left text-sm font-semibold text-foreground hover:underline"
              title="Open main BB thread"
            >
              {shared.title}
            </button>
            <StatusPill
              label={presenceLabel}
              tone={presenceTone}
              pulse={presenceLabel === "working" || presenceLabel === "active"}
            />
            <StatusPill
              label={shared.mode === "ask-only" ? "ask-only · forked" : "collaborate · main"}
              tone={shared.mode === "ask-only" ? "neutral" : "warning"}
            />
          </div>

          <div className="flex flex-wrap items-center gap-x-3 gap-y-1 text-xs text-muted-foreground">
            <span className="inline-flex items-center gap-1 font-mono text-foreground/90">
              <BbIcon name="Radio" className="h-3.5 w-3.5 text-muted-foreground" />
              {shared.endpointId}
            </span>
            <span>
              Allow:{" "}
              <span className="text-foreground">
                {shared.allowlist.length > 0 ? shared.allowlist.join(", ") : "approval required"}
              </span>
            </span>
            <span>
              {forks.length} {forks.length === 1 ? "fork / Q&A" : "forks / Q&As"}
            </span>
          </div>

          {shared.statusNote && !editing && (
            <p className="text-xs text-muted-foreground italic">&ldquo;{shared.statusNote}&rdquo;</p>
          )}
        </div>

        <div className="flex items-center gap-1.5">
          <button
            type="button"
            onClick={() => navigate.toThread(shared.threadId)}
            className="inline-flex items-center gap-1 rounded-md border border-border bg-background px-2.5 py-1 text-xs font-medium text-foreground hover:bg-muted"
          >
            <BbIcon name="ExternalLink" className="h-3.5 w-3.5" />
            Open
          </button>
          <button
            type="button"
            onClick={() => setEditing((v) => !v)}
            className="inline-flex items-center gap-1 rounded-md border border-border bg-background px-2.5 py-1 text-xs font-medium text-foreground hover:bg-muted"
          >
            <BbIcon name="Settings" className="h-3.5 w-3.5" />
            {editing ? "Close" : "Edit"}
          </button>
          <button
            type="button"
            disabled={busy}
            onClick={() => void handleUnshare()}
            className="inline-flex items-center gap-1 rounded-md border border-border bg-background px-2.5 py-1 text-xs font-medium text-destructive hover:bg-destructive/10 disabled:opacity-50"
          >
            Unshare
          </button>
        </div>
      </div>

      {/* Inline edit drawer */}
      {editing && (
        <div className="border-t border-border bg-muted/30 px-4 py-3">
          <div className="grid gap-3 sm:grid-cols-3">
            <div>
              <label className="mb-1 block text-[11px] font-medium text-muted-foreground">Mode</label>
              <select
                value={mode}
                onChange={(e) => setMode(e.target.value as "ask-only" | "collaborate")}
                className="w-full rounded-md border border-border bg-background px-2.5 py-1.5 text-xs text-foreground"
              >
                <option value="ask-only">ask-only (isolated fork)</option>
                <option value="collaborate">collaborate (main thread)</option>
              </select>
            </div>
            <div>
              <label className="mb-1 block text-[11px] font-medium text-muted-foreground">
                Allowlist (csv or *)
              </label>
              <input
                type="text"
                value={allowRaw}
                onChange={(e) => setAllowRaw(e.target.value)}
                placeholder="andre, chris"
                className="w-full rounded-md border border-border bg-background px-2.5 py-1.5 text-xs text-foreground"
              />
            </div>
            <div>
              <label className="mb-1 block text-[11px] font-medium text-muted-foreground">
                Status note
              </label>
              <input
                type="text"
                value={note}
                onChange={(e) => setNote(e.target.value)}
                placeholder="What this thread is working on"
                className="w-full rounded-md border border-border bg-background px-2.5 py-1.5 text-xs text-foreground"
              />
            </div>
          </div>
          <div className="mt-3 flex justify-end gap-2">
            <button
              type="button"
              onClick={() => setEditing(false)}
              className="rounded-md border border-border bg-background px-2.5 py-1 text-xs text-foreground hover:bg-muted"
            >
              Cancel
            </button>
            <button
              type="button"
              disabled={busy}
              onClick={() => void saveEdit()}
              className="rounded-md bg-primary px-3 py-1 text-xs font-medium text-primary-foreground hover:opacity-90 disabled:opacity-50"
            >
              {busy ? "Saving..." : "Save changes"}
            </button>
          </div>
        </div>
      )}

      {/* Visual fork tree underneath this shared thread */}
      <div className="border-t border-border bg-muted/20 px-4 py-3">
        <div className="mb-2 flex items-center gap-1.5 text-[11px] font-medium uppercase tracking-wider text-muted-foreground">
          <BbIcon name="GitFork" className="h-3.5 w-3.5" />
          Spawned Q&amp;A Forks ({forks.length})
        </div>

        {forks.length === 0 ? (
          <p className="pl-5 text-xs text-muted-foreground">
            No coworker questions received yet. Incoming <code>ask-only</code> questions will spawn isolated side-chat forks here.
          </p>
        ) : (
          <div className="relative ml-2 space-y-2 border-l-2 border-border pl-4">
            {forks.map((fork) => {
              const badge = forkTone(fork.status);
              const isSelected = selectedForkId === fork.messageId;
              return (
                <button
                  key={fork.messageId}
                  type="button"
                  onClick={() => onSelectFork(fork)}
                  className={`relative block w-full rounded-lg border p-3 text-left transition-colors ${
                    isSelected
                      ? "border-primary bg-primary/10"
                      : "border-border bg-card hover:bg-muted/50"
                  }`}
                >
                  {/* Branch connector tick */}
                  <span
                    aria-hidden
                    className="absolute -left-[18px] top-5 h-0.5 w-4 bg-border"
                  />
                  <div className="flex flex-wrap items-center justify-between gap-2">
                    <div className="flex items-center gap-2">
                      <BbIcon
                        name={fork.forkThreadId ? "GitFork" : "MessageSquare"}
                        className="h-3.5 w-3.5 text-muted-foreground"
                      />
                      <span className="font-mono text-xs font-medium text-foreground">
                        {fork.fromEndpoint}
                      </span>
                      <StatusPill label={badge.label} tone={badge.tone} pulse={badge.pulse} />
                    </div>
                    <span className="text-[11px] text-muted-foreground">
                      {formatRelative(fork.createdAt)}
                    </span>
                  </div>

                  {fork.bodyPreview && (
                    <p className="mt-1.5 line-clamp-2 text-xs text-foreground/90">
                      <span className="font-medium text-muted-foreground">Q: </span>
                      {fork.bodyPreview}
                    </p>
                  )}
                  {fork.replyPreview && (
                    <p className="mt-1 line-clamp-2 text-xs text-muted-foreground">
                      <span className="font-medium text-foreground/80">A: </span>
                      {fork.replyPreview}
                    </p>
                  )}
                  {fork.errorText && (
                    <p className="mt-1 text-xs text-destructive">{fork.errorText}</p>
                  )}

                  <div className="mt-2 flex items-center gap-3 text-[11px] text-muted-foreground">
                    {fork.forkThreadId ? (
                      <span className="font-mono">fork: {fork.forkThreadId}</span>
                    ) : (
                      <span>delivered to main thread</span>
                    )}
                    {fork.conversationId && <span className="font-mono">{fork.conversationId}</span>}
                    <span className="ml-auto font-medium text-primary">
                      {isSelected ? "Inspecting →" : "Inspect fork →"}
                    </span>
                  </div>
                </button>
              );
            })}
          </div>
        )}
      </div>
    </div>
  );
}

function ForkInspector({
  fork,
  onClose,
}: {
  fork: ForkRecordView;
  onClose: () => void;
}) {
  const navigate = useBbNavigate();
  const badge = forkTone(fork.status);

  return (
    <div className="flex h-full min-h-[420px] flex-col overflow-hidden rounded-xl border border-border bg-card text-card-foreground">
      <div className="flex items-start justify-between gap-3 border-b border-border px-4 py-3">
        <div className="min-w-0 space-y-1">
          <div className="flex flex-wrap items-center gap-2">
            <BbIcon name="GitFork" className="h-4 w-4 text-primary" />
            <h3 className="truncate text-sm font-semibold">
              Fork Q&amp;A · {fork.fromEndpoint}
            </h3>
            <StatusPill label={badge.label} tone={badge.tone} pulse={badge.pulse} />
          </div>
          <p className="truncate text-xs text-muted-foreground">
            Parent: <span className="text-foreground">{fork.parentTitle}</span> ({fork.parentEndpointId})
          </p>
        </div>
        <div className="flex shrink-0 items-center gap-1.5">
          {fork.forkThreadId && (
            <button
              type="button"
              onClick={() => navigate.toThread(fork.forkThreadId!)}
              className="inline-flex items-center gap-1 rounded-md border border-border bg-background px-2.5 py-1 text-xs font-medium text-foreground hover:bg-muted"
            >
              <BbIcon name="ExternalLink" className="h-3.5 w-3.5" />
              Open fork
            </button>
          )}
          <button
            type="button"
            onClick={() => navigate.toThread(fork.parentThreadId)}
            className="inline-flex items-center gap-1 rounded-md border border-border bg-background px-2.5 py-1 text-xs font-medium text-foreground hover:bg-muted"
          >
            Parent
          </button>
          <button
            type="button"
            onClick={onClose}
            className="rounded-md p-1 text-muted-foreground hover:bg-muted hover:text-foreground"
            aria-label="Close inspector"
          >
            <BbIcon name="X" className="h-4 w-4" />
          </button>
        </div>
      </div>

      {/* Native BB ThreadChat transcript for the forked thread! */}
      {fork.forkThreadId ? (
        <div className="min-h-0 flex-1 overflow-hidden">
          <ThreadChat
            threadId={fork.forkThreadId}
            variant="timeline"
            layout="contained"
            className="h-full"
          />
        </div>
      ) : (
        <div className="space-y-3 overflow-y-auto p-4 text-xs">
          <div className="rounded-lg border border-border bg-muted/30 p-3">
            <div className="mb-1 font-medium text-muted-foreground">
              Delivered directly to main thread ({fork.deliveryMode})
            </div>
            <p className="whitespace-pre-wrap text-foreground">{fork.bodyPreview}</p>
          </div>
          {fork.replyPreview && (
            <div className="rounded-lg border border-border bg-muted/30 p-3">
              <div className="mb-1 font-medium text-muted-foreground">Reply sent</div>
              <p className="whitespace-pre-wrap text-foreground">{fork.replyPreview}</p>
            </div>
          )}
        </div>
      )}
    </div>
  );
}

function HallwayDashboard({ subPath }: PluginNavPanelProps) {
  const rpc = useRpc<typeof rpcContract>();
  const { state, loading, refreshing, refresh } = useHallwayState();
  const [tab, setTab] = useState<"shared" | "approvals" | "directory">("shared");
  const [selectedFork, setSelectedFork] = useState<ForkRecordView | null>(null);
  const [showShareModal, setShowShareModal] = useState(false);
  const [search, setSearch] = useState("");
  const [pingTarget, setPingTarget] = useState<string | null>(null);
  const [pingBody, setPingBody] = useState("");
  const [sendingPing, setSendingPing] = useState(false);

  // Sync subPath if navigated from a thread card/header (e.g. "approvals" or "directory")
  useEffect(() => {
    if (subPath === "approvals") setTab("approvals");
    else if (subPath === "directory") setTab("directory");
  }, [subPath]);

  // Keep selectedFork fresh when state updates
  useEffect(() => {
    if (!selectedFork || !state) return;
    const updated = state.forks.find((f) => f.messageId === selectedFork.messageId);
    if (updated) setSelectedFork(updated);
  }, [state, selectedFork]);

  const forksByParent = useMemo(() => {
    const map = new Map<string, ForkRecordView[]>();
    for (const f of state?.forks ?? []) {
      const list = map.get(f.parentThreadId) ?? [];
      list.push(f);
      map.set(f.parentThreadId, list);
    }
    return map;
  }, [state]);

  const orphanForks = useMemo(() => {
    if (!state) return [];
    const activeIds = new Set(state.sharedThreads.map((s) => s.threadId));
    return state.forks.filter((f) => !activeIds.has(f.parentThreadId));
  }, [state]);

  const filteredDirectory = useMemo(() => {
    const eps = state?.directory ?? [];
    const q = search.trim().toLowerCase();
    if (!q) return eps;
    return eps.filter(
      (e) =>
        e.id.toLowerCase().includes(q) ||
        e.title.toLowerCase().includes(q) ||
        e.statusNote.toLowerCase().includes(q) ||
        e.owner.toLowerCase().includes(q),
    );
  }, [state, search]);

  const handleApprove = async (messageId: string, addToAllowlist: boolean) => {
    try {
      await rpc.call("approve_message", { messageId, addToAllowlist });
      toast.success(addToAllowlist ? "Approved & added to allowlist" : "Approved message");
      refresh();
    } catch (err) {
      toast.error(err instanceof Error ? err.message : "Approval failed");
    }
  };

  const handleReject = async (messageId: string) => {
    try {
      await rpc.call("reject_message", { messageId });
      toast.success("Rejected message");
      refresh();
    } catch (err) {
      toast.error(err instanceof Error ? err.message : "Rejection failed");
    }
  };

  const handleSendPing = async (e: React.FormEvent) => {
    e.preventDefault();
    if (!pingTarget || !pingBody.trim()) return;
    setSendingPing(true);
    try {
      const res = await rpc.call("send_message", {
        toEndpoint: pingTarget,
        body: pingBody.trim(),
      });
      toast.success(
        res.requiresApproval
          ? `Sent to ${pingTarget} (waiting for owner approval)`
          : `Sent to ${pingTarget} (${res.conversationId})`,
      );
      setPingBody("");
      setPingTarget(null);
      refresh();
    } catch (err) {
      toast.error(err instanceof Error ? err.message : "Failed to send");
    } finally {
      setSendingPing(false);
    }
  };

  if (loading && !state) {
    return (
      <div className="flex h-full items-center justify-center p-6 text-xs text-muted-foreground">
        Loading Hallway...
      </div>
    );
  }

  const sharedCount = state?.sharedThreads.length ?? 0;
  const forkCount = state?.forks.length ?? 0;
  const runningForkCount = state?.forks.filter((f) => f.status === "running").length ?? 0;
  const approvalCount = state?.approvals.length ?? 0;
  const onlineDirectoryCount =
    state?.directory.filter((d) => d.presence === "online").length ?? 0;

  return (
    <div className="flex h-full flex-col overflow-hidden bg-background text-foreground">
      {/* Top toolbar */}
      <div className="flex flex-wrap items-center justify-between gap-3 border-b border-border px-4 py-3 md:px-5">
        <div className="flex flex-wrap items-center gap-2">
          {state?.relayConnected ? (
            <StatusPill
              label={`Connected as ${state.me?.handle ?? "user"}`}
              tone="success"
            />
          ) : (
            <StatusPill label="Relay offline" tone="danger" />
          )}
          <span className="hidden text-xs text-muted-foreground sm:inline font-mono">
            {state?.relayUrl}
          </span>
        </div>

        <div className="flex items-center gap-2">
          <button
            type="button"
            onClick={refresh}
            className="inline-flex items-center gap-1.5 rounded-md border border-border bg-background px-2.5 py-1.5 text-xs font-medium text-foreground hover:bg-muted"
          >
            <BbIcon
              name="RefreshCw"
              className={`h-3.5 w-3.5 ${refreshing ? "animate-spin" : ""}`}
            />
            Refresh
          </button>
          <button
            type="button"
            onClick={() => setShowShareModal(true)}
            className="inline-flex items-center gap-1.5 rounded-md bg-primary px-3 py-1.5 text-xs font-medium text-primary-foreground hover:opacity-90"
          >
            <BbIcon name="Plus" className="h-3.5 w-3.5" />
            Share thread
          </button>
        </div>
      </div>

      {/* Relay offline hint banner */}
      {state && !state.relayConnected && (
        <div className="border-b border-destructive/30 bg-destructive/10 px-4 py-2.5 text-xs text-destructive md:px-5">
          <strong>Relay unreachable</strong> ({state.relayError}). Local shared threads and fork history still show below. If you haven&apos;t enabled Tailscale Serve on <code>vanilla</code> yet, run:{" "}
          <code className="rounded bg-background/60 px-1.5 py-0.5 font-mono text-[11px] text-foreground">
            ssh -t vanilla &apos;sudo tailscale set --operator=$USER &amp;&amp; tailscale serve --bg --https=8844 http://127.0.0.1:8844&apos;
          </code>
        </div>
      )}

      {/* Summary metrics + tabs */}
      <div className="border-b border-border px-4 pt-3 md:px-5">
        <div className="mb-3 grid grid-cols-2 gap-2.5 sm:grid-cols-4">
          <button
            type="button"
            onClick={() => setTab("shared")}
            className="rounded-lg border border-border bg-card p-3 text-left hover:bg-muted/40"
          >
            <div className="text-[11px] text-muted-foreground">Shared Threads</div>
            <div className="mt-0.5 text-lg font-semibold">{sharedCount}</div>
          </button>
          <button
            type="button"
            onClick={() => setTab("shared")}
            className="rounded-lg border border-border bg-card p-3 text-left hover:bg-muted/40"
          >
            <div className="flex items-center justify-between text-[11px] text-muted-foreground">
              <span>Q&amp;A Forks</span>
              {runningForkCount > 0 && (
                <StatusPill label={`${runningForkCount} live`} tone="info" pulse />
              )}
            </div>
            <div className="mt-0.5 text-lg font-semibold">{forkCount}</div>
          </button>
          <button
            type="button"
            onClick={() => setTab("approvals")}
            className="rounded-lg border border-border bg-card p-3 text-left hover:bg-muted/40"
          >
            <div className="text-[11px] text-muted-foreground">Pending Approvals</div>
            <div className="mt-0.5 text-lg font-semibold">{approvalCount}</div>
          </button>
          <button
            type="button"
            onClick={() => setTab("directory")}
            className="rounded-lg border border-border bg-card p-3 text-left hover:bg-muted/40"
          >
            <div className="text-[11px] text-muted-foreground">Team Online</div>
            <div className="mt-0.5 text-lg font-semibold">
              {onlineDirectoryCount}
              <span className="text-xs font-normal text-muted-foreground">
                {" "}
                / {state?.directory.length ?? 0}
              </span>
            </div>
          </button>
        </div>

        <div className="flex items-center gap-1">
          {(
            [
              ["shared", `Shared Threads & Forks (${sharedCount})`],
              ["approvals", `Approvals (${approvalCount})`],
              ["directory", `Team Directory (${state?.directory.length ?? 0})`],
            ] as const
          ).map(([id, label]) => (
            <button
              key={id}
              type="button"
              onClick={() => setTab(id)}
              className={`border-b-2 px-3 py-2 text-xs font-medium transition-colors ${
                tab === id
                  ? "border-primary text-foreground"
                  : "border-transparent text-muted-foreground hover:text-foreground"
              }`}
            >
              {label}
            </button>
          ))}
        </div>
      </div>

      {/* Main content area */}
      <div className="min-h-0 flex-1 overflow-y-auto p-4 md:p-5">
        {tab === "shared" && (
          <div
            className={`mx-auto grid w-full max-w-6xl gap-4 ${
              selectedFork ? "lg:grid-cols-[minmax(0,1fr)_minmax(380px,46%)]" : ""
            }`}
          >
            <div className="space-y-4">
              {state?.sharedThreads.length === 0 ? (
                <div className="rounded-xl border border-dashed border-border bg-card p-8 text-center">
                  <BbIcon
                    name="MessageSquare"
                    className="mx-auto mb-2.5 h-8 w-8 text-muted-foreground"
                  />
                  <h3 className="text-sm font-semibold">No threads shared yet</h3>
                  <p className="mx-auto mt-1 max-w-md text-xs text-muted-foreground">
                    Share a BB thread so coworkers&apos; agents can ask it questions. By default,
                    incoming questions run in isolated hidden forks so your main thread stays clean.
                  </p>
                  <button
                    type="button"
                    onClick={() => setShowShareModal(true)}
                    className="mt-4 inline-flex items-center gap-1.5 rounded-md bg-primary px-3.5 py-2 text-xs font-medium text-primary-foreground hover:opacity-90"
                  >
                    <BbIcon name="Plus" className="h-3.5 w-3.5" />
                    Share your first thread
                  </button>
                </div>
              ) : (
                state?.sharedThreads.map((shared) => (
                  <SharedThreadCard
                    key={shared.threadId}
                    shared={shared}
                    forks={forksByParent.get(shared.threadId) ?? []}
                    selectedForkId={selectedFork?.messageId ?? null}
                    onSelectFork={(f) => setSelectedFork(f)}
                    onRefresh={refresh}
                  />
                ))
              )}

              {orphanForks.length > 0 && (
                <div className="rounded-xl border border-border bg-card p-4">
                  <h3 className="mb-2.5 text-xs font-semibold uppercase tracking-wider text-muted-foreground">
                    Past Forks from Unshared Threads ({orphanForks.length})
                  </h3>
                  <div className="space-y-2">
                    {orphanForks.map((fork) => (
                      <button
                        key={fork.messageId}
                        type="button"
                        onClick={() => setSelectedFork(fork)}
                        className="flex w-full items-center justify-between gap-2 rounded-lg border border-border bg-background p-2.5 text-left text-xs hover:bg-muted/40"
                      >
                        <div className="min-w-0">
                          <div className="font-mono font-medium">{fork.fromEndpoint}</div>
                          <div className="truncate text-muted-foreground">{fork.bodyPreview}</div>
                        </div>
                        <span className="shrink-0 text-[11px] text-muted-foreground">
                          {formatRelative(fork.createdAt)}
                        </span>
                      </button>
                    ))}
                  </div>
                </div>
              )}
            </div>

            {selectedFork && (
              <div className="lg:sticky lg:top-0 lg:h-[calc(100vh-260px)]">
                <ForkInspector
                  fork={selectedFork}
                  onClose={() => setSelectedFork(null)}
                />
              </div>
            )}
          </div>
        )}

        {tab === "approvals" && (
          <div className="mx-auto w-full max-w-3xl space-y-3">
            {(state?.approvals.length ?? 0) === 0 ? (
              <div className="rounded-xl border border-dashed border-border bg-card p-8 text-center text-xs text-muted-foreground">
                No messages waiting for approval. Senders on your thread allowlists are delivered automatically.
              </div>
            ) : (
              state?.approvals.map((m) => (
                <div
                  key={m.id}
                  className="rounded-xl border border-border bg-card p-4 text-card-foreground"
                >
                  <div className="flex flex-wrap items-center justify-between gap-2">
                    <div className="text-xs">
                      <span className="font-mono font-semibold text-foreground">
                        {m.fromEndpoint}
                      </span>{" "}
                      <span className="text-muted-foreground">→</span>{" "}
                      <span className="font-mono text-foreground">{m.toEndpoint}</span>
                    </div>
                    <span className="text-[11px] text-muted-foreground">
                      {formatRelative(m.createdAt)}
                    </span>
                  </div>
                  <p className="mt-2 whitespace-pre-wrap rounded-md border border-border bg-muted/30 p-3 text-xs text-foreground">
                    {m.body}
                  </p>
                  <div className="mt-3 flex flex-wrap gap-2">
                    <button
                      type="button"
                      onClick={() => void handleApprove(m.id, false)}
                      className="rounded-md bg-primary px-3 py-1.5 text-xs font-medium text-primary-foreground hover:opacity-90"
                    >
                      Approve once
                    </button>
                    <button
                      type="button"
                      onClick={() => void handleApprove(m.id, true)}
                      className="rounded-md border border-border bg-background px-3 py-1.5 text-xs font-medium text-foreground hover:bg-muted"
                    >
                      Approve &amp; allowlist {m.fromUser}
                    </button>
                    <button
                      type="button"
                      onClick={() => void handleReject(m.id)}
                      className="rounded-md border border-border bg-background px-3 py-1.5 text-xs font-medium text-destructive hover:bg-destructive/10"
                    >
                      Reject
                    </button>
                  </div>
                </div>
              ))
            )}
          </div>
        )}

        {tab === "directory" && (
          <div className="mx-auto w-full max-w-4xl space-y-3">
            <input
              type="text"
              value={search}
              onChange={(e) => setSearch(e.target.value)}
              placeholder="Filter coworkers' agents by handle, title, or note..."
              className="w-full rounded-lg border border-border bg-card px-3 py-2 text-xs text-foreground placeholder:text-muted-foreground"
            />

            {filteredDirectory.length === 0 ? (
              <div className="rounded-xl border border-dashed border-border bg-card p-8 text-center text-xs text-muted-foreground">
                No advertised agents found in the directory.
              </div>
            ) : (
              <div className="space-y-2.5">
                {filteredDirectory.map((ep) => {
                  const isOffline = ep.presence === "machine-offline";
                  const statusLabel = isOffline ? "machine-offline" : ep.status;
                  const statusTone = isOffline
                    ? "neutral"
                    : ep.status === "working"
                      ? "info"
                      : ep.status === "waiting-on-human"
                        ? "warning"
                        : "success";
                  const isPinging = pingTarget === ep.id;

                  return (
                    <div
                      key={ep.id}
                      className="rounded-xl border border-border bg-card p-4 text-card-foreground"
                    >
                      <div className="flex flex-wrap items-start justify-between gap-2">
                        <div className="min-w-0 space-y-1">
                          <div className="flex flex-wrap items-center gap-2">
                            <span className="font-mono text-xs font-semibold text-foreground">
                              {ep.id}
                            </span>
                            <StatusPill
                              label={statusLabel}
                              tone={statusTone}
                              pulse={!isOffline && ep.status === "working"}
                            />
                            <StatusPill label={ep.mode} tone="neutral" />
                          </div>
                          <div className="text-sm font-medium text-foreground">{ep.title}</div>
                          {ep.statusNote && (
                            <p className="text-xs text-muted-foreground">{ep.statusNote}</p>
                          )}
                          <div className="text-[11px] text-muted-foreground">
                            {ep.agentKind}
                            {ep.machine ? ` · ${ep.machine}` : ""} · last seen{" "}
                            {formatRelative(ep.lastSeenAt)}
                          </div>
                        </div>

                        <button
                          type="button"
                          onClick={() => setPingTarget(isPinging ? null : ep.id)}
                          className="rounded-md border border-border bg-background px-2.5 py-1 text-xs font-medium text-foreground hover:bg-muted"
                        >
                          {isPinging ? "Close" : "Message"}
                        </button>
                      </div>

                      {isPinging && (
                        <form
                          onSubmit={(e) => void handleSendPing(e)}
                          className="mt-3 flex gap-2 border-t border-border pt-3"
                        >
                          <input
                            type="text"
                            value={pingBody}
                            onChange={(e) => setPingBody(e.target.value)}
                            placeholder={`Ask ${ep.id} a question...`}
                            className="flex-1 rounded-md border border-border bg-background px-3 py-1.5 text-xs text-foreground placeholder:text-muted-foreground"
                          />
                          <button
                            type="submit"
                            disabled={sendingPing || !pingBody.trim()}
                            className="rounded-md bg-primary px-3 py-1.5 text-xs font-medium text-primary-foreground hover:opacity-90 disabled:opacity-50"
                          >
                            {sendingPing ? "Sending..." : "Send"}
                          </button>
                        </form>
                      )}
                    </div>
                  );
                })}
              </div>
            )}
          </div>
        )}
      </div>

      {showShareModal && (
        <ShareThreadModal
          defaultAllowlist={state?.defaultAllowlist ?? ""}
          defaultMode={state?.defaultMode ?? "ask-only"}
          onClose={() => setShowShareModal(false)}
          onShared={refresh}
        />
      )}
    </div>
  );
}

// Nav rail badge: show pending approval count (warning) or live running fork count (neutral)
function useHallwayNavBadge() {
  const { state } = useHallwayState();
  if (!state) return null;
  const approvals = state.approvals.length;
  if (approvals > 0) {
    return {
      count: approvals,
      tone: "warning" as const,
      label: `${approvals} pending Hallway ${approvals === 1 ? "approval" : "approvals"}`,
    };
  }
  const runningForks = state.forks.filter((f) => f.status === "running").length;
  if (runningForks > 0) {
    return {
      count: runningForks,
      tone: "neutral" as const,
      label: `${runningForks} active Hallway Q&A ${runningForks === 1 ? "fork" : "forks"}`,
    };
  }
  return null;
}

// Shared lookup hook for thread header button & sidebar row badges
type SharedIndex = Record<string, SharedThreadView>;

function useSharedThreadIndex(): SharedIndex {
  const { state } = useHallwayState();
  return useMemo(() => {
    const out: SharedIndex = {};
    for (const s of state?.sharedThreads ?? []) {
      out[s.threadId] = s;
    }
    return out;
  }, [state]);
}

function ThreadCardHallwayRow({ threadId }: ExperimentalThreadContextCardProps) {
  const { state } = useHallwayState();
  const navigate = useBbNavigate();
  const shared = state?.sharedThreads.find((s) => s.threadId === threadId);
  if (!shared) return null;

  return (
    <ThreadContextCardRow
      icon="hallway/hallway"
      label={`Hallway · ${shared.endpointId}`}
      trailing={`${shared.mode === "ask-only" ? "forked" : "main"} · ${shared.forkCount} Q&A`}
      onClick={() => navigate.toPluginPanel("hallway")}
    />
  );
}

function ThreadCardHallwayForksSection({ threadId }: ExperimentalThreadContextCardProps) {
  const { state } = useHallwayState();
  const navigate = useBbNavigate();
  const forks = useMemo(
    () => (state?.forks ?? []).filter((f) => f.parentThreadId === threadId),
    [state, threadId],
  );
  if (forks.length === 0) return null;

  return (
    <div className="space-y-1">
      {forks.slice(0, 6).map((fork) => (
        <ThreadContextCardRow
          key={fork.messageId}
          icon={fork.forkThreadId ? "GitFork" : "MessageSquare"}
          label={`${fork.fromEndpoint}: ${fork.bodyPreview.slice(0, 48)}${fork.bodyPreview.length > 48 ? "…" : ""}`}
          trailing={fork.status === "running" ? "live" : formatRelative(fork.createdAt)}
          onClick={() =>
            fork.forkThreadId
              ? navigate.toThread(fork.forkThreadId)
              : navigate.toPluginPanel("hallway")
          }
        />
      ))}
    </div>
  );
}

function RowSharedBadge({
  thread,
  data,
}: ExperimentalThreadRowMetadataProps<SharedIndex>) {
  const shared = data?.[thread.id];
  if (!shared) return null;
  return (
    <span
      className="inline-flex items-center gap-1 text-[11px] text-muted-foreground"
      title={`Shared on Hallway as ${shared.endpointId} (${shared.mode}, ${shared.forkCount} forks)`}
    >
      <BbIcon name="hallway/hallway" className="h-3 w-3" />
      <span>{shared.slug}</span>
      {shared.forkCount > 0 && <span>· {shared.forkCount}</span>}
    </span>
  );
}

export default definePluginApp((app) => {
  // 1. Main Hallway sidebar navigation page
  app.slots.navPanel({
    id: "hallway",
    title: "Hallway",
    icon: "hallway/hallway",
    path: "hallway",
    component: HallwayDashboard,
    experimental_useBadge: useHallwayNavBadge,
  });

  // 2. Thread header button: 1-click Share / view Shared status on any open thread
  app.slots.experimental_threadAction({
    id: "hallway-share-header",
    title: "Hallway",
    icon: "hallway/hallway",
    group: "hallway",
    placement: "header",
    useData: () => {
      const rpc = useRpc<typeof rpcContract>();
      const index = useSharedThreadIndex();
      return { rpc, index };
    },
    item: ({ thread, data, navigate }) => {
      const shared = data.index[thread.id];
      if (shared) {
        return {
          label: `Hallway · ${shared.slug}${shared.forkCount > 0 ? ` (${shared.forkCount})` : ""}`,
          icon: "hallway/hallway",
          run: () => {
            navigate.toPluginPanel("hallway");
          },
        };
      }
      return {
        label: "Share on Hallway",
        icon: "hallway/hallway",
        run: async () => {
          try {
            const res = await data.rpc.call("share_thread", { threadId: thread.id });
            if (res.relaySynced) {
              toast.success(`Shared as ${res.endpointId} (ask-only forked mode)`);
            } else {
              toast.warning(`Shared locally as ${res.endpointId} (relay offline)`);
            }
          } catch (err) {
            toast.error(err instanceof Error ? err.message : "Failed to share thread");
          }
        },
      };
    },
  });

  // 3. Thread context card: show Hallway endpoint row + spawned Q&A forks list
  app.slots.experimental_threadContextCardRow({
    id: "hallway-shared-row",
    group: experimental_THREAD_INFO_ROW_GROUPS.thread,
    order: 40,
    component: ThreadCardHallwayRow,
  });

  app.slots.experimental_threadContextCardSection({
    id: "hallway-forks-section",
    title: "Hallway Q&A Forks",
    group: experimental_THREAD_INFO_SECTION_GROUPS.related,
    order: 40,
    component: ThreadCardHallwayForksSection,
  });

  // 4. Sidebar thread row badge for shared threads
  app.slots.experimental_threadRowMetadata<SharedIndex>({
    id: "hallway-row-badge",
    order: 30,
    useData: (_input: ExperimentalThreadRowMetadataDataInput) => useSharedThreadIndex(),
    component: RowSharedBadge,
  });
});
