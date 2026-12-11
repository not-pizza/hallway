import { useCallback, useEffect, useMemo, useRef, useState } from "react";
import {
  ThreadChat,
  definePluginApp,
  experimental_Icon as BbIcon,
  experimental_THREAD_INFO_ROW_GROUPS,
  experimental_THREAD_INFO_SECTION_GROUPS,
  experimental_ThreadContextCardRow as ThreadContextCardRow,
  experimental_copyToClipboard as copyToClipboard,
  experimental_useRpcQuery as useRpcQuery,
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
import "./shared-thread.css";
import type { ThreadSnapshot } from "./thread-view.js";
import { sharedWithMeContract } from "./shared-with-me.js";
import type {
  CandidateThread,
  ForkRecordView,
  HallwayStateResponse,
  PeerChat,
  SharedThreadView,
  rpcContract,
} from "./server.js";

const HALLWAY_CHANGED = "hallway-changed";

type ParsedRoute =
  | { kind: "overview" }
  | { kind: "approvals" }
  | { kind: "thread"; threadId: string; forkMessageId: string | null }
  | { kind: "peer"; endpointId: string };

function parseSubPath(raw: string): ParsedRoute {
  const parts = raw
    .split("/")
    .filter(Boolean)
    .map((p) => {
      try {
        return decodeURIComponent(p);
      } catch {
        return p;
      }
    });

  if (parts[0] === "approvals") return { kind: "approvals" };
  if (parts[0] === "thread" && parts[1]) {
    if (parts[2] === "fork" && parts[3]) {
      return { kind: "thread", threadId: parts[1], forkMessageId: parts[3] };
    }
    return { kind: "thread", threadId: parts[1], forkMessageId: null };
  }
  if (parts[0] === "peer" && parts[1] && parts[2]) {
    return { kind: "peer", endpointId: `${parts[1]}/${parts[2]}` };
  }
  return { kind: "overview" };
}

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
  const [candidates, setCandidates] = useState<CandidateThread[]>([]);
  const [loading, setLoading] = useState(true);
  const [refreshing, setRefreshing] = useState(false);

  const load = useCallback(
    async (silent = false) => {
      if (silent) setRefreshing(true);
      else setLoading(true);
      try {
        const [st, cand] = await Promise.all([
          rpc.call("state", null),
          rpc.call("candidate_threads", null).catch(() => ({ threads: [] as CandidateThread[] })),
        ]);
        setState(st);
        setCandidates(cand.threads);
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

  useEffect(() => {
    const id = setInterval(() => {
      void load(true);
    }, 15_000);
    return () => clearInterval(id);
  }, [load]);

  const [seenConnected, setSeenConnected] = useState(false);
  useEffect(() => {
    if (conn === "connected") {
      if (seenConnected) void load(true);
      else setSeenConnected(true);
    }
  }, [conn, seenConnected, load]);

  return { state, candidates, loading, refreshing, refresh: () => void load(true) };
}

function StatusDot({
  tone,
  pulse = false,
}: {
  tone: "online" | "working" | "waiting" | "offline" | "danger";
  pulse?: boolean;
}) {
  const cls =
    tone === "working"
      ? "bg-primary"
      : tone === "online"
        ? "bg-foreground/80"
        : tone === "waiting"
          ? "bg-accent-foreground"
          : tone === "danger"
            ? "bg-destructive"
            : "bg-muted-foreground/45";
  return (
    <span
      className={`inline-block h-2 w-2 shrink-0 rounded-full ${cls} ${pulse ? "animate-pulse" : ""}`}
    />
  );
}

function Pill({
  children,
  tone = "neutral",
}: {
  children: React.ReactNode;
  tone?: "neutral" | "primary" | "warning" | "danger";
}) {
  const styles: Record<typeof tone, string> = {
    neutral: "border-border bg-muted/60 text-muted-foreground",
    primary: "border-primary/30 bg-primary/15 text-primary",
    warning: "border-border bg-accent text-accent-foreground",
    danger: "border-destructive/30 bg-destructive/15 text-destructive",
  };
  return (
    <span
      className={`inline-flex items-center gap-1 rounded-full border px-2 py-0.5 text-[11px] font-medium leading-tight ${styles[tone]}`}
    >
      {children}
    </span>
  );
}

function forkTone(status: ForkRecordView["status"]) {
  if (status === "running") return { label: "Running", dot: "working" as const, pill: "primary" as const, pulse: true };
  if (status === "replied") return { label: "Replied", dot: "online" as const, pill: "neutral" as const, pulse: false };
  if (status === "failed") return { label: "Failed", dot: "danger" as const, pill: "danger" as const, pulse: false };
  return { label: "Queued", dot: "waiting" as const, pill: "warning" as const, pulse: false };
}

function threadStatusDot(shared: SharedThreadView) {
  if (shared.relayPresence === "machine-offline") return { tone: "offline" as const, pulse: false, label: "offline" };
  const s = shared.relayStatus ?? shared.threadStatus;
  if (s === "working" || s === "active") return { tone: "working" as const, pulse: true, label: "working" };
  if (s === "waiting-on-human") return { tone: "waiting" as const, pulse: false, label: "waiting" };
  return { tone: "online" as const, pulse: false, label: "idle" };
}

/* -------------------------------------------------------------------------- */
/*  Dedicated Hallway Section Sidebar (native BB section sidebar!)            */
/* -------------------------------------------------------------------------- */

function HallwaySidebar({ subPath }: PluginNavPanelProps) {
  const rpc = useRpc<typeof rpcContract>();
  const navigate = useBbNavigate();
  const { state, candidates, refresh } = useHallwayState();
  const route = useMemo(() => parseSubPath(subPath), [subPath]);
  const [query, setQuery] = useState("");
  const [showUnshared, setShowUnshared] = useState(true);
  const [sharingId, setSharingId] = useState<string | null>(null);

  const forksByParent = useMemo(() => {
    const map = new Map<string, ForkRecordView[]>();
    for (const f of state?.forks ?? []) {
      const list = map.get(f.parentThreadId) ?? [];
      list.push(f);
      map.set(f.parentThreadId, list);
    }
    return map;
  }, [state]);

  const q = query.trim().toLowerCase();

  const sharedThreads = useMemo(() => {
    const all = state?.sharedThreads ?? [];
    if (!q) return all;
    return all.filter(
      (s) =>
        s.title.toLowerCase().includes(q) ||
        s.endpointId.toLowerCase().includes(q) ||
        (s.projectName ?? "").toLowerCase().includes(q) ||
        (forksByParent.get(s.threadId) ?? []).some(
          (f) =>
            f.fromEndpoint.toLowerCase().includes(q) ||
            f.bodyPreview.toLowerCase().includes(q),
        ),
    );
  }, [state, forksByParent, q]);

  const coworkerEndpoints = useMemo(() => {
    const me = state?.me?.handle;
    const all = (state?.directory ?? []).filter((d) => !me || d.owner !== me);
    if (!q) return all;
    return all.filter(
      (d) =>
        d.id.toLowerCase().includes(q) ||
        d.title.toLowerCase().includes(q) ||
        d.statusNote.toLowerCase().includes(q),
    );
  }, [state, q]);

  const unsharedCandidates = useMemo(() => {
    const list = candidates.filter((c) => !c.alreadyShared);
    if (!q) return list.slice(0, 20);
    return list
      .filter(
        (c) =>
          c.title.toLowerCase().includes(q) ||
          c.id.toLowerCase().includes(q) ||
          (c.projectName ?? "").toLowerCase().includes(q),
      )
      .slice(0, 30);
  }, [candidates, q]);

  const quickShare = async (t: CandidateThread) => {
    setSharingId(t.id);
    try {
      const res = await rpc.call("share_thread", { threadId: t.id });
      if (res.relaySynced) toast.success(`Shared as ${res.endpointId}`);
      else toast.warning(`Saved locally as ${res.endpointId} (relay offline)`);
      refresh();
      navigate.toPluginPanel("hallway", { subPath: `thread/${t.id}` });
    } catch (err) {
      toast.error(err instanceof Error ? err.message : "Failed to share");
    } finally {
      setSharingId(null);
    }
  };

  const approvalsCount = state?.approvals.length ?? 0;

  return (
    <div className="flex h-full flex-col overflow-hidden text-foreground">
      {/* Search + connection header */}
      <div className="space-y-2 border-b border-border p-2.5">
        <div className="flex items-center justify-between px-1 text-[11px]">
          <span className="inline-flex items-center gap-1.5 font-medium text-muted-foreground">
            <StatusDot
              tone={state?.relayConnected ? "online" : "danger"}
              pulse={Boolean(state?.forks.some((f) => f.status === "running"))}
            />
            {state?.relayConnected ? `Connected · ${state.me?.handle}` : "Relay offline"}
          </span>
          <button
            type="button"
            onClick={refresh}
            className="rounded p-1 text-muted-foreground hover:bg-muted hover:text-foreground"
            title="Refresh Hallway"
          >
            <BbIcon name="RefreshCw" className="h-3 w-3" />
          </button>
        </div>
        <input
          type="text"
          value={query}
          onChange={(e) => setQuery(e.target.value)}
          placeholder="Filter threads, forks, peers..."
          className="w-full rounded-md border border-border bg-background px-2.5 py-1.5 text-xs text-foreground placeholder:text-muted-foreground"
        />
      </div>

      {/* Scrollable tree */}
      <div className="min-h-0 flex-1 space-y-4 overflow-y-auto p-2">
        {/* Top destinations */}
        <div className="space-y-0.5">
          <button
            type="button"
            onClick={() => navigate.toPluginPanel("hallway")}
            className={`flex w-full items-center justify-between rounded-md px-2.5 py-1.5 text-xs font-medium transition-colors ${
              route.kind === "overview"
                ? "bg-accent text-accent-foreground"
                : "text-muted-foreground hover:bg-muted/60 hover:text-foreground"
            }`}
          >
            <span className="inline-flex items-center gap-2">
              <BbIcon name="hallway/hallway" className="h-3.5 w-3.5" />
              Overview Board
            </span>
            <span className="text-[11px] opacity-70">{state?.sharedThreads.length ?? 0}</span>
          </button>

          <button
            type="button"
            onClick={() => navigate.toPluginPanel("hallway", { subPath: "approvals" })}
            className={`flex w-full items-center justify-between rounded-md px-2.5 py-1.5 text-xs font-medium transition-colors ${
              route.kind === "approvals"
                ? "bg-accent text-accent-foreground"
                : "text-muted-foreground hover:bg-muted/60 hover:text-foreground"
            }`}
          >
            <span className="inline-flex items-center gap-2">
              <BbIcon name="ShieldCheck" className="h-3.5 w-3.5" />
              Approvals
            </span>
            {approvalsCount > 0 && <Pill tone="warning">{approvalsCount}</Pill>}
          </button>
        </div>

        {/* Shared threads + nested fork tree */}
        <div>
          <div className="mb-1 flex items-center justify-between px-2 text-[10px] font-semibold uppercase tracking-wider text-muted-foreground">
            <span>Shared Threads</span>
            <span>{sharedThreads.length}</span>
          </div>

          {sharedThreads.length === 0 ? (
            <p className="px-2 py-1 text-[11px] text-muted-foreground">
              None shared yet. Pick a thread below.
            </p>
          ) : (
            <div className="space-y-1">
              {sharedThreads.map((shared) => {
                const dot = threadStatusDot(shared);
                const forks = forksByParent.get(shared.threadId) ?? [];
                const isThreadActive =
                  route.kind === "thread" &&
                  route.threadId === shared.threadId &&
                  !route.forkMessageId;

                return (
                  <div key={shared.threadId} className="space-y-0.5">
                    <button
                      type="button"
                      onClick={() =>
                        navigate.toPluginPanel("hallway", {
                          subPath: `thread/${shared.threadId}`,
                        })
                      }
                      className={`group flex w-full items-start gap-2 rounded-md px-2 py-1.5 text-left transition-colors ${
                        isThreadActive
                          ? "bg-accent text-accent-foreground"
                          : "hover:bg-muted/60 text-foreground"
                      }`}
                    >
                      <span className="mt-1.5">
                        <StatusDot tone={dot.tone} pulse={dot.pulse} />
                      </span>
                      <div className="min-w-0 flex-1">
                        <div className="truncate text-xs font-medium">{shared.title}</div>
                        <div className="flex items-center gap-1.5 text-[10px] text-muted-foreground">
                          <span className="truncate font-mono">{shared.slug}</span>
                          {shared.projectName && (
                            <span className="truncate opacity-75">· {shared.projectName}</span>
                          )}
                        </div>
                      </div>
                      {forks.length > 0 && (
                        <span className="mt-0.5 shrink-0 rounded bg-muted px-1.5 py-0.5 text-[10px] font-medium text-muted-foreground">
                          {forks.length}
                        </span>
                      )}
                    </button>

                    {/* Nested forks right underneath their parent thread */}
                    {forks.length > 0 && (
                      <div className="ml-3.5 space-y-0.5 border-l border-border pl-2">
                        {forks.slice(0, 8).map((fork) => {
                          const ft = forkTone(fork.status);
                          const isForkActive =
                            route.kind === "thread" &&
                            route.forkMessageId === fork.messageId;
                          return (
                            <button
                              key={fork.messageId}
                              type="button"
                              onClick={() =>
                                navigate.toPluginPanel("hallway", {
                                  subPath: `thread/${shared.threadId}/fork/${fork.messageId}`,
                                })
                              }
                              className={`flex w-full items-start gap-1.5 rounded-md px-2 py-1 text-left transition-colors ${
                                isForkActive
                                  ? "bg-primary/15 text-foreground"
                                  : "text-muted-foreground hover:bg-muted/50 hover:text-foreground"
                              }`}
                            >
                              <BbIcon
                                name={fork.forkThreadId ? "GitFork" : "MessageSquare"}
                                className="mt-0.5 h-3 w-3 shrink-0"
                              />
                              <div className="min-w-0 flex-1">
                                <div className="flex items-center justify-between gap-1 text-[11px]">
                                  <span className="truncate font-mono font-medium text-foreground">
                                    {fork.fromUser}
                                  </span>
                                  <StatusDot tone={ft.dot} pulse={ft.pulse} />
                                </div>
                                <div className="truncate text-[10px] opacity-80">
                                  {fork.bodyPreview || fork.conversationId}
                                </div>
                              </div>
                            </button>
                          );
                        })}
                      </div>
                    )}
                  </div>
                );
              })}
            </div>
          )}
        </div>

        {/* Coworkers online */}
        <div>
          <div className="mb-1 flex items-center justify-between px-2 text-[10px] font-semibold uppercase tracking-wider text-muted-foreground">
            <span>Coworkers</span>
            <span>{coworkerEndpoints.length}</span>
          </div>
          {coworkerEndpoints.length === 0 ? (
            <p className="px-2 py-1 text-[11px] text-muted-foreground">
              No coworkers advertising right now.
            </p>
          ) : (
            <div className="space-y-0.5">
              {coworkerEndpoints.map((ep) => {
                const isOffline = ep.presence === "machine-offline";
                const isPeerActive = route.kind === "peer" && route.endpointId === ep.id;
                return (
                  <button
                    key={ep.id}
                    type="button"
                    onClick={() =>
                      navigate.toPluginPanel("hallway", { subPath: `peer/${ep.id}` })
                    }
                    className={`flex w-full items-start gap-2 rounded-md px-2 py-1.5 text-left transition-colors ${
                      isPeerActive
                        ? "bg-accent text-accent-foreground"
                        : "hover:bg-muted/60 text-foreground"
                    }`}
                  >
                    <span className="mt-1.5">
                      <StatusDot
                        tone={isOffline ? "offline" : ep.status === "working" ? "working" : "online"}
                        pulse={!isOffline && ep.status === "working"}
                      />
                    </span>
                    <div className="min-w-0 flex-1">
                      <div className="truncate font-mono text-[11px] font-medium">{ep.id}</div>
                      <div className="truncate text-[10px] text-muted-foreground">{ep.title}</div>
                    </div>
                  </button>
                );
              })}
            </div>
          )}
        </div>

        {/* Quick-share unshared BB threads */}
        <div>
          <button
            type="button"
            onClick={() => setShowUnshared((v) => !v)}
            className="mb-1 flex w-full items-center justify-between px-2 text-[10px] font-semibold uppercase tracking-wider text-muted-foreground hover:text-foreground"
          >
            <span>Quick Share a Thread</span>
            <BbIcon
              name={showUnshared ? "ChevronDown" : "ChevronRight"}
              className="h-3 w-3"
            />
          </button>
          {showUnshared && (
            <div className="space-y-0.5">
              {unsharedCandidates.map((t) => (
                <div
                  key={t.id}
                  className="group flex items-center justify-between gap-1.5 rounded-md px-2 py-1.5 hover:bg-muted/50"
                >
                  <div className="min-w-0 flex-1">
                    <div className="truncate text-xs text-foreground/85">{t.title}</div>
                    {t.projectName && (
                      <div className="truncate text-[10px] text-muted-foreground">
                        {t.projectName}
                      </div>
                    )}
                  </div>
                  <button
                    type="button"
                    disabled={sharingId === t.id}
                    onClick={() => void quickShare(t)}
                    className="shrink-0 rounded border border-border bg-background px-1.5 py-0.5 text-[10px] font-medium text-foreground opacity-80 hover:bg-primary hover:text-primary-foreground group-hover:opacity-100 disabled:opacity-50"
                  >
                    {sharingId === t.id ? "..." : "Share"}
                  </button>
                </div>
              ))}
            </div>
          )}
        </div>
      </div>
    </div>
  );
}

/* -------------------------------------------------------------------------- */
/*  Route 1: Visual Overview Board (Shared Thread Cards + Fork Trees + Grid)  */
/* -------------------------------------------------------------------------- */

function OverviewBoard({
  state,
  candidates,
  onRefresh,
}: {
  state: HallwayStateResponse;
  candidates: CandidateThread[];
  onRefresh: () => void;
}) {
  const rpc = useRpc<typeof rpcContract>();
  const navigate = useBbNavigate();
  const [threadSearch, setThreadSearch] = useState("");
  const [togglingId, setTogglingId] = useState<string | null>(null);

  const forksByParent = useMemo(() => {
    const map = new Map<string, ForkRecordView[]>();
    for (const f of state.forks) {
      const list = map.get(f.parentThreadId) ?? [];
      list.push(f);
      map.set(f.parentThreadId, list);
    }
    return map;
  }, [state.forks]);

  const unsharedThreads = useMemo(() => {
    const q = threadSearch.trim().toLowerCase();
    return candidates
      .filter((c) => !c.alreadyShared)
      .filter(
        (c) =>
          !q ||
          c.title.toLowerCase().includes(q) ||
          c.id.toLowerCase().includes(q) ||
          (c.projectName ?? "").toLowerCase().includes(q),
      );
  }, [candidates, threadSearch]);

  const handleToggleShare = async (threadId: string, currentlyShared: boolean) => {
    setTogglingId(threadId);
    try {
      if (currentlyShared) {
        await rpc.call("unshare_thread", { threadId });
        toast.success("Unshared thread");
      } else {
        const res = await rpc.call("share_thread", { threadId });
        toast.success(
          res.relaySynced
            ? `Shared as ${res.endpointId}`
            : `Saved locally as ${res.endpointId} (relay offline)`,
        );
      }
      onRefresh();
    } catch (err) {
      toast.error(err instanceof Error ? err.message : "Failed to update share state");
    } finally {
      setTogglingId(null);
    }
  };

  const coworkerEndpoints = state.directory.filter(
    (d) => !state.me || d.owner !== state.me.handle,
  );

  return (
    <div className="mx-auto w-full max-w-6xl space-y-6 p-4 md:p-6">
      {/* Shared Threads & Visual Fork Tree Board */}
      <section className="space-y-3">
        <div className="flex flex-wrap items-center justify-between gap-2">
          <div>
            <h2 className="text-sm font-semibold text-foreground">
              Shared Threads &amp; Spawned Forks ({state.sharedThreads.length})
            </h2>
            <p className="text-xs text-muted-foreground">
              Click any shared thread or fork node to inspect main thread &amp; fork transcripts side-by-side.
            </p>
          </div>
          {state.approvals.length > 0 && (
            <button
              type="button"
              onClick={() => navigate.toPluginPanel("hallway", { subPath: "approvals" })}
              className="inline-flex items-center gap-1.5 rounded-md border border-border bg-accent px-3 py-1.5 text-xs font-medium text-accent-foreground hover:opacity-90"
            >
              <BbIcon name="ShieldCheck" className="h-3.5 w-3.5" />
              {state.approvals.length} waiting for approval →
            </button>
          )}
        </div>

        {state.sharedThreads.length === 0 ? (
          <div className="rounded-xl border border-dashed border-border bg-card p-7 text-center">
            <BbIcon
              name="hallway/hallway"
              className="mx-auto mb-2 h-8 w-8 text-muted-foreground"
            />
            <div className="text-sm font-semibold">No threads are currently shared</div>
            <p className="mx-auto mt-1 max-w-md text-xs text-muted-foreground">
              Flip on any of your BB threads below to advertise it on Hallway. Incoming questions run in isolated hidden forks by default.
            </p>
          </div>
        ) : (
          <div className="grid gap-4 xl:grid-cols-2">
            {state.sharedThreads.map((shared) => {
              const dot = threadStatusDot(shared);
              const forks = forksByParent.get(shared.threadId) ?? [];
              return (
                <div
                  key={shared.threadId}
                  className="flex flex-col overflow-hidden rounded-xl border border-border bg-card text-card-foreground shadow-xs transition-colors hover:border-primary/40"
                >
                  {/* Card header — click to open split workspace */}
                  <div className="flex items-start justify-between gap-3 p-4">
                    <button
                      type="button"
                      onClick={() =>
                        navigate.toPluginPanel("hallway", {
                          subPath: `thread/${shared.threadId}`,
                        })
                      }
                      className="min-w-0 flex-1 text-left"
                    >
                      <div className="flex flex-wrap items-center gap-2">
                        <StatusDot tone={dot.tone} pulse={dot.pulse} />
                        <span className="truncate text-sm font-semibold text-foreground hover:underline">
                          {shared.title}
                        </span>
                      </div>
                      <div className="mt-1.5 flex flex-wrap items-center gap-1.5">
                        <Pill tone="primary">
                          <span className="font-mono">{shared.endpointId}</span>
                        </Pill>
                        <Pill tone={shared.mode === "ask-only" ? "neutral" : "warning"}>
                          {shared.mode === "ask-only" ? "forked ask-only" : "collaborate"}
                        </Pill>
                        {shared.projectName && <Pill>{shared.projectName}</Pill>}
                      </div>
                      <div className="mt-2 flex flex-wrap items-center gap-x-3 gap-y-1 text-[11px] text-muted-foreground">
                        <span>
                          Allow:{" "}
                          <strong className="font-medium text-foreground">
                            {shared.allowlist.length > 0
                              ? shared.allowlist.join(", ")
                              : "approval only"}
                          </strong>
                        </span>
                        {shared.statusNote && (
                          <span className="truncate italic">&ldquo;{shared.statusNote}&rdquo;</span>
                        )}
                      </div>
                    </button>

                    <div className="flex shrink-0 items-center gap-1">
                      <button
                        type="button"
                        onClick={() =>
                          navigate.toPluginPanel("hallway", {
                            subPath: `thread/${shared.threadId}`,
                          })
                        }
                        className="rounded-md bg-primary px-2.5 py-1 text-[11px] font-medium text-primary-foreground hover:opacity-90"
                      >
                        Inspect
                      </button>
                      <button
                        type="button"
                        disabled={togglingId === shared.threadId}
                        onClick={() => void handleToggleShare(shared.threadId, true)}
                        className="rounded-md border border-border bg-background px-2 py-1 text-[11px] text-muted-foreground hover:bg-destructive/10 hover:text-destructive"
                        title="Unshare thread"
                      >
                        Unshare
                      </button>
                    </div>
                  </div>

                  {/* Fork branch visualization strip */}
                  <div className="flex-1 border-t border-border bg-muted/20 px-4 py-3">
                    <div className="mb-2 flex items-center justify-between text-[11px] font-medium text-muted-foreground">
                      <span className="inline-flex items-center gap-1.5">
                        <BbIcon name="GitFork" className="h-3.5 w-3.5" />
                        Forks ({forks.length})
                      </span>
                      {shared.runningForkCount > 0 && (
                        <Pill tone="primary">{shared.runningForkCount} answering now</Pill>
                      )}
                    </div>

                    {forks.length === 0 ? (
                      <div className="rounded-lg border border-dashed border-border/80 bg-background/50 px-3 py-2 text-[11px] text-muted-foreground">
                        Waiting for questions — forks will branch here automatically.
                      </div>
                    ) : (
                      <div className="relative ml-2 space-y-2 border-l-2 border-border pl-4">
                        {forks.slice(0, 4).map((fork) => {
                          const ft = forkTone(fork.status);
                          return (
                            <button
                              key={fork.messageId}
                              type="button"
                              onClick={() =>
                                navigate.toPluginPanel("hallway", {
                                  subPath: `thread/${shared.threadId}/fork/${fork.messageId}`,
                                })
                              }
                              className="relative block w-full rounded-lg border border-border bg-background p-2.5 text-left transition-colors hover:border-primary/50 hover:bg-muted/30"
                            >
                              <span
                                aria-hidden
                                className="absolute -left-[18px] top-4 h-0.5 w-4 bg-border"
                              />
                              <div className="flex items-center justify-between gap-2 text-[11px]">
                                <span className="inline-flex items-center gap-1.5 font-mono font-medium text-foreground">
                                  <StatusDot tone={ft.dot} pulse={ft.pulse} />
                                  {fork.fromEndpoint}
                                </span>
                                <span className="text-muted-foreground">
                                  {formatRelative(fork.createdAt)}
                                </span>
                              </div>
                              {fork.bodyPreview && (
                                <p className="mt-1 line-clamp-1 text-xs text-foreground/90">
                                  Q: {fork.bodyPreview}
                                </p>
                              )}
                              {fork.replyPreview && (
                                <p className="mt-0.5 line-clamp-1 text-[11px] text-muted-foreground">
                                  A: {fork.replyPreview}
                                </p>
                              )}
                            </button>
                          );
                        })}
                        {forks.length > 4 && (
                          <button
                            type="button"
                            onClick={() =>
                              navigate.toPluginPanel("hallway", {
                                subPath: `thread/${shared.threadId}`,
                              })
                            }
                            className="text-[11px] font-medium text-primary hover:underline"
                          >
                            View all {forks.length} forks →
                          </button>
                        )}
                      </div>
                    )}
                  </div>
                </div>
              );
            })}
          </div>
        )}
      </section>

      {/* Coworkers currently advertised */}
      {coworkerEndpoints.length > 0 && (
        <section className="space-y-3">
          <h2 className="text-sm font-semibold text-foreground">
            Coworkers on Hallway ({coworkerEndpoints.length})
          </h2>
          <div className="grid gap-3 sm:grid-cols-2 lg:grid-cols-3">
            {coworkerEndpoints.map((ep) => {
              const isOffline = ep.presence === "machine-offline";
              return (
                <button
                  key={ep.id}
                  type="button"
                  onClick={() =>
                    navigate.toPluginPanel("hallway", { subPath: `peer/${ep.id}` })
                  }
                  className="rounded-xl border border-border bg-card p-3.5 text-left transition-colors hover:border-primary/50"
                >
                  <div className="flex items-center justify-between gap-2">
                    <span className="inline-flex items-center gap-1.5 font-mono text-xs font-semibold text-foreground">
                      <StatusDot
                        tone={isOffline ? "offline" : ep.status === "working" ? "working" : "online"}
                        pulse={!isOffline && ep.status === "working"}
                      />
                      {ep.id}
                    </span>
                    <Pill>{isOffline ? "offline" : ep.status}</Pill>
                  </div>
                  <div className="mt-1.5 truncate text-xs font-medium text-foreground">
                    {ep.title}
                  </div>
                  {ep.statusNote && (
                    <p className="mt-1 line-clamp-2 text-[11px] text-muted-foreground">
                      {ep.statusNote}
                    </p>
                  )}
                </button>
              );
            })}
          </div>
        </section>
      )}

      {/* Visual Thread Picker Grid (browse all recent BB threads & toggle share in 1 click) */}
      <section className="space-y-3">
        <div className="flex flex-wrap items-center justify-between gap-2">
          <div>
            <h2 className="text-sm font-semibold text-foreground">
              Your Recent BB Threads ({unsharedThreads.length} unshared)
            </h2>
            <p className="text-xs text-muted-foreground">
              One click shares a thread in isolated <code>ask-only</code> mode.
            </p>
          </div>
          <input
            type="text"
            value={threadSearch}
            onChange={(e) => setThreadSearch(e.target.value)}
            placeholder="Search your BB threads..."
            className="w-60 rounded-md border border-border bg-card px-2.5 py-1.5 text-xs text-foreground placeholder:text-muted-foreground"
          />
        </div>

        <div className="grid gap-2.5 sm:grid-cols-2 lg:grid-cols-3">
          {unsharedThreads.slice(0, threadSearch.trim() ? 60 : 24).map((t) => (
            <div
              key={t.id}
              className="flex items-center justify-between gap-2 rounded-lg border border-border bg-card p-3"
            >
              <button
                type="button"
                onClick={() => navigate.toThread(t.id)}
                className="min-w-0 flex-1 text-left"
              >
                <div className="flex items-center gap-1.5">
                  <StatusDot
                    tone={t.status === "active" ? "working" : "online"}
                    pulse={t.status === "active"}
                  />
                  <span className="truncate text-xs font-medium text-foreground hover:underline">
                    {t.title}
                  </span>
                </div>
                <div className="mt-0.5 flex items-center gap-1.5 text-[11px] text-muted-foreground">
                  {t.updatedAt && <span>{formatRelative(t.updatedAt)}</span>}
                  {t.projectName && <span className="truncate">· {t.projectName}</span>}
                  <span>· {t.status}</span>
                </div>
              </button>
              <button
                type="button"
                disabled={togglingId === t.id}
                onClick={() => void handleToggleShare(t.id, false)}
                className="shrink-0 rounded-md border border-border bg-background px-2.5 py-1 text-[11px] font-medium text-foreground hover:bg-primary hover:text-primary-foreground disabled:opacity-50"
              >
                {togglingId === t.id ? "..." : "Share"}
              </button>
            </div>
          ))}
        </div>
      </section>
    </div>
  );
}

/* -------------------------------------------------------------------------- */
/*  Route 2: Shared Thread Split Workspace (Main ThreadChat <-> Fork Chat!)   */
/* -------------------------------------------------------------------------- */

function SharedThreadWorkspace({
  shared,
  forks,
  selectedForkId,
  onRefresh,
}: {
  shared: SharedThreadView;
  forks: ForkRecordView[];
  selectedForkId: string | null;
  onRefresh: () => void;
}) {
  const rpc = useRpc<typeof rpcContract>();
  const navigate = useBbNavigate();
  const [newHandle, setNewHandle] = useState("");
  const [noteDraft, setNoteDraft] = useState(shared.statusNote);
  const [saving, setSaving] = useState(false);

  useEffect(() => {
    setNoteDraft(shared.statusNote);
  }, [shared.threadId, shared.statusNote]);

  const activeFork = useMemo(
    () =>
      selectedForkId
        ? forks.find((f) => f.messageId === selectedForkId) ?? null
        : forks[0] ?? null,
    [forks, selectedForkId],
  );

  const updateShared = async (patch: {
    mode?: "ask-only" | "collaborate";
    allowlist?: string[];
    statusNote?: string;
  }) => {
    setSaving(true);
    try {
      const res = await rpc.call("update_shared", {
        threadId: shared.threadId,
        ...patch,
      });
      if (res.relayError) toast.warning(`Updated locally (relay: ${res.relayError})`);
      else toast.success("Updated Hallway settings");
      onRefresh();
    } catch (err) {
      toast.error(err instanceof Error ? err.message : "Failed to update");
    } finally {
      setSaving(false);
    }
  };

  const addHandle = (raw: string) => {
    const h = raw.trim().toLowerCase();
    if (!h || shared.allowlist.includes(h)) return;
    setNewHandle("");
    void updateShared({ allowlist: [...shared.allowlist, h] });
  };

  const removeHandle = (h: string) => {
    void updateShared({ allowlist: shared.allowlist.filter((x) => x !== h) });
  };

  const handleUnshare = async () => {
    setSaving(true);
    try {
      await rpc.call("unshare_thread", { threadId: shared.threadId });
      toast.success(`Unshared ${shared.endpointId}`);
      onRefresh();
      navigate.toPluginPanel("hallway");
    } catch (err) {
      toast.error(err instanceof Error ? err.message : "Failed to unshare");
    } finally {
      setSaving(false);
    }
  };

  const dot = threadStatusDot(shared);

  return (
    <div className="flex h-full flex-col overflow-hidden">
      {/* Compact control bar */}
      <div className="space-y-2.5 border-b border-border bg-card px-4 py-3">
        <div className="flex flex-wrap items-center justify-between gap-2">
          <div className="flex min-w-0 flex-wrap items-center gap-2">
            <StatusDot tone={dot.tone} pulse={dot.pulse} />
            <h2 className="truncate text-sm font-semibold text-foreground">{shared.title}</h2>
            <button
              type="button"
              onClick={async () => {
                const ok = await copyToClipboard({ text: shared.endpointId });
                if (ok) toast.success(`Copied ${shared.endpointId}`);
              }}
              className="inline-flex items-center gap-1 rounded-full border border-primary/30 bg-primary/10 px-2 py-0.5 font-mono text-[11px] font-medium text-primary hover:bg-primary/20"
              title="Click to copy endpoint ID"
            >
              {shared.endpointId}
              <BbIcon name="Copy" className="h-3 w-3" />
            </button>
            {shared.projectName && <Pill>{shared.projectName}</Pill>}
          </div>

          <div className="flex flex-wrap items-center gap-1.5">
            {/* Segmented mode switch */}
            <div className="inline-flex rounded-md border border-border bg-background p-0.5 text-[11px]">
              <button
                type="button"
                disabled={saving}
                onClick={() => void updateShared({ mode: "ask-only" })}
                className={`rounded px-2 py-1 font-medium transition-colors ${
                  shared.mode === "ask-only"
                    ? "bg-primary text-primary-foreground"
                    : "text-muted-foreground hover:text-foreground"
                }`}
              >
                Ask-only (Forked)
              </button>
              <button
                type="button"
                disabled={saving}
                onClick={() => void updateShared({ mode: "collaborate" })}
                className={`rounded px-2 py-1 font-medium transition-colors ${
                  shared.mode === "collaborate"
                    ? "bg-primary text-primary-foreground"
                    : "text-muted-foreground hover:text-foreground"
                }`}
              >
                Collaborate
              </button>
            </div>

            <button
              type="button"
              onClick={() => navigate.toThread(shared.threadId)}
              className="inline-flex items-center gap-1 rounded-md border border-border bg-background px-2.5 py-1 text-xs font-medium text-foreground hover:bg-muted"
            >
              <BbIcon name="ExternalLink" className="h-3.5 w-3.5" />
              Full thread
            </button>
            <button
              type="button"
              disabled={saving}
              onClick={() => void handleUnshare()}
              className="rounded-md border border-border bg-background px-2.5 py-1 text-xs font-medium text-destructive hover:bg-destructive/10"
            >
              Unshare
            </button>
          </div>
        </div>

        {shared.mode === "collaborate" && shared.collaborators?.length > 0 && (
          <div className="flex flex-wrap items-center gap-2 text-xs">
            <span className="text-muted-foreground">Collaborator threads</span>
            {shared.collaborators.map(({ handle, threadId }) => (
              <button key={handle} type="button" onClick={() => navigate.toThread(threadId)}
                className="inline-flex items-center gap-1 rounded border border-border px-2 py-1 hover:bg-muted">
                {handle} <BbIcon name="ExternalLink" className="h-3 w-3" />
              </button>
            ))}
          </div>
        )}

        {/* Allowlist chips + status note */}
        <div className="flex flex-wrap items-center gap-2 text-xs">
          <span className="text-[11px] font-medium text-muted-foreground">Allowlist:</span>
          {shared.allowlist.length === 0 ? (
            <span className="text-[11px] text-muted-foreground italic">
              Manual approval for all senders
            </span>
          ) : (
            shared.allowlist.map((handle) => (
              <span
                key={handle}
                className="inline-flex items-center gap-1 rounded-full border border-border bg-muted px-2 py-0.5 font-mono text-[11px] text-foreground"
              >
                {handle}
                <button
                  type="button"
                  onClick={() => removeHandle(handle)}
                  className="text-muted-foreground hover:text-destructive"
                  aria-label={`Remove ${handle}`}
                >
                  ×
                </button>
              </span>
            ))
          )}

          {/* Quick-add buttons for common pilot teammates if not already added */}
          {(["carl", "james"] as const)
            .filter((h) => !shared.allowlist.includes(h) && !shared.allowlist.includes("*"))
            .map((h) => (
              <button
                key={h}
                type="button"
                onClick={() => addHandle(h)}
                className="rounded-full border border-dashed border-border px-2 py-0.5 font-mono text-[11px] text-muted-foreground hover:border-primary hover:text-foreground"
              >
                + {h}
              </button>
            ))}

          <form
            onSubmit={(e) => {
              e.preventDefault();
              addHandle(newHandle);
            }}
            className="inline-flex items-center"
          >
            <input
              type="text"
              value={newHandle}
              onChange={(e) => setNewHandle(e.target.value)}
              placeholder="+ handle or *"
              className="w-28 rounded-md border border-border bg-background px-2 py-0.5 text-[11px] text-foreground placeholder:text-muted-foreground"
            />
          </form>

          <form
            onSubmit={(e) => {
              e.preventDefault();
              void updateShared({ statusNote: noteDraft.trim() });
            }}
            className="ml-auto flex min-w-[200px] flex-1 items-center gap-1.5 sm:max-w-xs"
          >
            <input
              type="text"
              value={noteDraft}
              onChange={(e) => setNoteDraft(e.target.value)}
              placeholder="Public status note..."
              className="w-full rounded-md border border-border bg-background px-2 py-0.5 text-[11px] text-foreground placeholder:text-muted-foreground"
            />
            {noteDraft.trim() !== shared.statusNote && (
              <button
                type="submit"
                disabled={saving}
                className="rounded bg-primary px-2 py-0.5 text-[11px] font-medium text-primary-foreground"
              >
                Save
              </button>
            )}
          </form>
        </div>
      </div>

      {/* Side-by-side Split View: Main Thread (left) + Fork Q&A Transcript (right) */}
      <div className="grid min-h-0 flex-1 divide-y divide-border lg:grid-cols-[minmax(0,1.15fr)_minmax(340px,0.85fr)] lg:divide-x lg:divide-y-0">
        {/* Left pane: Live Main Thread */}
        <div className="flex min-h-0 flex-col overflow-hidden">
          <div className="flex items-center justify-between border-b border-border bg-muted/20 px-3 py-1.5 text-[11px] font-medium text-muted-foreground">
            <span className="inline-flex items-center gap-1.5">
              <BbIcon name="hallway/hallway" className="h-3.5 w-3.5" />
              Main Shared Thread
            </span>
            <span className="font-mono opacity-70">{shared.threadId}</span>
          </div>
          <div className="min-h-0 flex-1 overflow-hidden">
            <ThreadChat
              threadId={shared.threadId}
              variant="compact"
              layout="contained"
              className="h-full"
            />
          </div>
        </div>

        {/* Right pane: Fork selector + Live Fork Transcript */}
        <div className="flex min-h-0 flex-col overflow-hidden bg-muted/10">
          <div className="border-b border-border bg-muted/20 px-3 py-1.5">
            <div className="flex items-center justify-between text-[11px] font-medium text-muted-foreground">
              <span className="inline-flex items-center gap-1.5">
                <BbIcon name="GitFork" className="h-3.5 w-3.5" />
                Spawned Q&amp;A Forks ({forks.length})
              </span>
              {activeFork?.forkThreadId && (
                <button
                  type="button"
                  onClick={() => navigate.toThread(activeFork.forkThreadId!)}
                  className="inline-flex items-center gap-1 text-[11px] font-medium text-primary hover:underline"
                >
                  Open fork
                  <BbIcon name="ExternalLink" className="h-3 w-3" />
                </button>
              )}
            </div>

            {forks.length > 0 && (
              <div className="mt-1.5 flex gap-1.5 overflow-x-auto pb-0.5">
                {forks.map((f) => {
                  const ft = forkTone(f.status);
                  const isSel = activeFork?.messageId === f.messageId;
                  return (
                    <button
                      key={f.messageId}
                      type="button"
                      onClick={() =>
                        navigate.toPluginPanel("hallway", {
                          subPath: `thread/${shared.threadId}/fork/${f.messageId}`,
                        })
                      }
                      className={`inline-flex shrink-0 items-center gap-1.5 rounded-md border px-2 py-1 text-[11px] transition-colors ${
                        isSel
                          ? "border-primary bg-primary/15 font-medium text-foreground"
                          : "border-border bg-background text-muted-foreground hover:text-foreground"
                      }`}
                    >
                      <StatusDot tone={ft.dot} pulse={ft.pulse} />
                      <span className="font-mono">{f.fromUser}</span>
                      <span className="opacity-70">{formatRelative(f.createdAt)}</span>
                    </button>
                  );
                })}
              </div>
            )}
          </div>

          {!activeFork ? (
            <div className="flex flex-1 flex-col items-center justify-center p-6 text-center text-xs text-muted-foreground">
              <BbIcon name="GitFork" className="mb-2 h-7 w-7 opacity-40" />
              <div className="font-medium text-foreground">No forks yet for this thread</div>
              <p className="mt-1 max-w-xs">
                When Carl or James&apos;s agent asks <code className="font-mono">{shared.endpointId}</code> a question, its isolated fork transcript will appear right here beside your main thread.
              </p>
            </div>
          ) : activeFork.forkThreadId ? (
            <div className="flex min-h-0 flex-1 flex-col overflow-hidden">
              <div className="flex flex-wrap items-center justify-between gap-2 border-b border-border bg-card/70 px-3 py-2 text-[11px]">
                <span className="font-mono font-medium text-foreground">
                  From {activeFork.fromEndpoint}
                </span>
                <div className="flex items-center gap-1.5">
                  <Pill tone={forkTone(activeFork.status).pill}>
                    {forkTone(activeFork.status).label}
                  </Pill>
                  {activeFork.conversationId && (
                    <span className="font-mono text-muted-foreground">
                      {activeFork.conversationId}
                    </span>
                  )}
                </div>
              </div>
              <div className="min-h-0 flex-1 overflow-hidden">
                <ThreadChat
                  threadId={activeFork.forkThreadId}
                  variant="timeline"
                  layout="contained"
                  className="h-full"
                />
              </div>
            </div>
          ) : (
            <div className="space-y-3 overflow-y-auto p-4 text-xs">
              <div className="rounded-lg border border-border bg-card p-3">
                <div className="mb-1 text-[11px] font-medium text-muted-foreground">
                  From {activeFork.fromEndpoint} · delivered directly to main thread (collaborate mode)
                </div>
                <p className="whitespace-pre-wrap text-foreground">{activeFork.bodyPreview}</p>
              </div>
              {activeFork.replyPreview && (
                <div className="rounded-lg border border-border bg-card p-3">
                  <div className="mb-1 text-[11px] font-medium text-muted-foreground">Reply</div>
                  <p className="whitespace-pre-wrap text-foreground">{activeFork.replyPreview}</p>
                </div>
              )}
            </div>
          )}
        </div>
      </div>
    </div>
  );
}

/* -------------------------------------------------------------------------- */
/*  Route 3 & 4: Coworker Endpoint Detail & Approvals                         */
/* -------------------------------------------------------------------------- */

function PeerTimeline({ endpointId }: { endpointId: string }) {
  const rpc = useRpc<typeof rpcContract>();
  const rpcRef = useRef(rpc);
  rpcRef.current = rpc;
  const [snapshot, setSnapshot] = useState<ThreadSnapshot | null>(null);
  const [state, setState] = useState("loading");

  useEffect(() => {
    let stopped = false;
    let timer: ReturnType<typeof setTimeout>;
    let revision: string | undefined;
    async function poll() {
      try {
        const view = await rpcRef.current.call("thread_view", { endpointId, ...(revision && { after: revision }) });
        if (stopped) return;
        if (view.state === "snapshot") {
          revision = view.snapshot.revision;
          setSnapshot(view.snapshot);
        } else if (view.state === "unavailable") {
          revision = undefined;
          setSnapshot(null);
        }
        setState(view.state);
      } catch {
        if (!stopped) setState("offline");
      } finally {
        if (!stopped) timer = setTimeout(() => void poll(), 2_000);
      }
    }
    void poll();
    return () => {
      stopped = true;
      clearTimeout(timer);
    };
  }, [endpointId]);

  if (state === "unavailable") return null;
  return (
    <section className="mt-4 space-y-3 border-t border-border pt-4" aria-label="Shared thread timeline">
      <div className="flex flex-wrap items-center justify-between gap-2">
        <h3 className="text-sm font-semibold">{snapshot?.title ?? "Thread timeline"}</h3>
        <span className="text-xs text-muted-foreground" role="status">
          {state === "offline" ? "Offline · reconnecting" : snapshot ? snapshot.status : "Loading…"}
          {snapshot?.planMode ? " · Plan mode" : ""}
        </span>
      </div>
      {snapshot?.tasks.length ? (
        <ul className="list-disc space-y-1 pl-5 text-xs">
          {snapshot.tasks.map((task, index) => (
            <li key={index}>{task.text} <span className="text-muted-foreground">· {task.status.replaceAll("_", " ")}</span></li>
          ))}
        </ul>
      ) : null}
      {snapshot?.truncated && <p className="text-xs text-muted-foreground">Showing recent activity.</p>}
      {snapshot && (
        <ol className="max-h-[50vh] space-y-2 overflow-y-auto text-xs">
          {snapshot.rows.map((row) => (
            <li key={row.id} className="break-words rounded-md border border-border p-2">
              {row.kind === "message" ? (
                <>
                  <div className="font-medium capitalize">{row.role}</div>
                  <div className="whitespace-pre-wrap">{row.text}</div>
                </>
              ) : <span className="text-muted-foreground">{row.label} · {row.status}</span>}
            </li>
          ))}
          {!snapshot.rows.length && <li className="text-muted-foreground">No activity yet.</li>}
        </ol>
      )}
    </section>
  );
}

// Drafts stay in this window and never leave the client before Send.
const peerDrafts = new Map<string, string>();

function PeerConversation({ endpointId, scope }: { endpointId: string; scope: string }) {
  const rpc = useRpc<typeof rpcContract>();
  const rpcRef = useRef(rpc);
  rpcRef.current = rpc;
  const [chat, setChat] = useState<PeerChat | null>(null);
  const [disconnected, setDisconnected] = useState(false);
  const [sending, setSending] = useState(false);
  const [resume, setResume] = useState("");
  const [draft, setDraft] = useState("");
  const list = useRef<HTMLOListElement>(null);
  const follow = useRef(true);
  const wake = useRef(() => {});
  const conversationId = chat?.conversationId ?? undefined;
  const draftKey = scope + "/" + (conversationId ?? "new");

  useEffect(() => {
    setDraft(peerDrafts.get(draftKey) ?? "");
    follow.current = true;
  }, [draftKey]);

  useEffect(() => {
    let stopped = false;
    let reading = false;
    let again = false;
    let timer: ReturnType<typeof setTimeout>;
    async function poll() {
      if (stopped) return;
      if (reading) {
        again = true;
        return;
      }
      clearTimeout(timer);
      reading = true;
      let delay = 2000;
      try {
        const result = await rpcRef.current.call("peer_chat", { endpointId, ...(conversationId && { conversationId }) });
        if (stopped) return;
        setChat(result);
        setDisconnected(false);
        // There is no conversation to poll until the first send.
        if (!result.conversationId) delay = 0;
      } catch {
        if (!stopped) setDisconnected(true);
        delay = 5000;
      } finally {
        reading = false;
        if (!stopped && (again || delay)) timer = setTimeout(poll, again ? 0 : delay);
        again = false;
      }
    }
    wake.current = () => void poll();
    void poll();
    return () => {
      stopped = true;
      clearTimeout(timer);
    };
  }, [endpointId, conversationId]);

  useRealtime("hallway-chat-changed", () => wake.current());
  useEffect(() => {
    if (list.current && follow.current) list.current.scrollTop = list.current.scrollHeight;
  }, [chat]);

  const send = async () => {
    if (sending || !chat || !draft.trim()) return;
    setSending(true);
    try {
      const result = await rpc.call("send_message", {
        toEndpoint: endpointId, ...(conversationId && { conversationId }), body: draft.trim(),
      });
      peerDrafts.delete(draftKey);
      setDraft("");
      follow.current = true;
      if (conversationId === result.conversationId) wake.current();
      else setChat({ conversationId: result.conversationId, messages: [] });
    } catch (err) {
      toast.error(err instanceof Error ? err.message : "Failed to send");
    } finally {
      setSending(false);
    }
  };

  const open = async () => {
    if (sending || !resume.trim()) return;
    setSending(true);
    try {
      const result = await rpc.call("peer_chat", { endpointId, conversationId: resume.trim() });
      setChat(result);
      setResume("");
      setDisconnected(false);
    } catch (err) {
      toast.error(err instanceof Error ? err.message : "Failed to open conversation");
    } finally {
      setSending(false);
    }
  };

  return (
    <section className="mt-4 space-y-3 border-t border-border pt-4" aria-label="Hallway conversation">
      <div className="flex items-center justify-between gap-2">
        <h3 className="text-sm font-semibold">Messages</h3>
        <span role="status" className="text-xs text-muted-foreground">
          {disconnected ? "Reconnecting…" : !chat ? "Loading…" : conversationId}
        </span>
      </div>
      <ol ref={list} aria-live="polite" className="max-h-80 space-y-3 overflow-y-auto"
        onScroll={(e) => {
          const el = e.currentTarget;
          follow.current = el.scrollHeight - el.clientHeight - el.scrollTop < 24;
        }}>
        {chat?.messages.map((message) => {
          const mine = message.toEndpoint === endpointId;
          const status = {
            queued: "Queued", delivered: "Delivered", acked: "Acknowledged",
            "pending-approval": "Awaiting approval", rejected: "Rejected",
          }[message.state];
          return (
            <li key={message.id} className="text-xs">
              <div className="mb-1 text-muted-foreground">{mine ? `You · ${status}` : message.fromEndpoint}</div>
              <div className="whitespace-pre-wrap break-words">{message.body}</div>
            </li>
          );
        })}
      </ol>
      <form onSubmit={(e) => { e.preventDefault(); void send(); }} className="space-y-2">
        <textarea
          aria-label={`Message ${endpointId}`}
          rows={3}
          value={draft}
          disabled={sending || !chat}
          onChange={(e) => {
            const value = e.target.value;
            if (value) peerDrafts.set(draftKey, value);
            else peerDrafts.delete(draftKey);
            setDraft(value);
          }}
          placeholder={`Message ${endpointId}…`}
          className="w-full rounded-md border border-border bg-background p-2.5 text-xs text-foreground placeholder:text-muted-foreground"
        />
        <div className="flex justify-end">
          <button type="submit" disabled={sending || !chat || !draft.trim()}
            className="rounded-md bg-primary px-3.5 py-1.5 text-xs font-medium text-primary-foreground hover:opacity-90 disabled:opacity-50">
            Send message
          </button>
        </div>
      </form>
      <details className="text-xs text-muted-foreground">
        <summary className="cursor-pointer">Open an earlier conversation</summary>
        <form className="mt-2 flex gap-2" onSubmit={(e) => { e.preventDefault(); void open(); }}>
          <input aria-label="Conversation ID" placeholder="conv_…" value={resume}
            onChange={(e) => setResume(e.target.value)} className="min-w-0 flex-1 rounded border border-border bg-background p-2" />
          <button type="submit" disabled={sending || !resume.trim()}>Open</button>
        </form>
      </details>
    </section>
  );
}

function PeerView({ endpointId, state }: { endpointId: string; state: HallwayStateResponse }) {
  const ep = state.directory.find((d) => d.id === endpointId);
  if (!state.relayConnected) {
    return <div className="p-6 text-xs text-muted-foreground">Reconnecting to Hallway…</div>;
  }
  if (!ep) {
    return (
      <div className="p-6 text-xs text-muted-foreground">
        Endpoint <code className="font-mono">{endpointId}</code> is no longer advertised.
      </div>
    );
  }

  const isOffline = ep.presence === "machine-offline";

  const scope = JSON.stringify([state.relayUrl, state.me?.handle, ep.id]);

  return (
    <div className="mx-auto w-full max-w-2xl space-y-4 p-5">
      <div className="rounded-xl border border-border bg-card p-5 text-card-foreground">
        <div className="flex flex-wrap items-center justify-between gap-2">
          <div className="flex items-center gap-2">
            <StatusDot
              tone={isOffline ? "offline" : ep.status === "working" ? "working" : "online"}
              pulse={!isOffline && ep.status === "working"}
            />
            <span className="font-mono text-sm font-semibold">{ep.id}</span>
          </div>
          <div className="flex items-center gap-1.5">
            <Pill>{isOffline ? "machine-offline" : ep.status}</Pill>
            <Pill>{ep.mode}</Pill>
          </div>
        </div>
        <h2 className="mt-2 text-base font-semibold">{ep.title}</h2>
        {ep.statusNote && <p className="mt-1 text-xs text-muted-foreground">{ep.statusNote}</p>}
        <div className="mt-3 text-[11px] text-muted-foreground">
          {ep.agentKind}
          {ep.machine ? ` · ${ep.machine}` : ""} · last seen {formatRelative(ep.lastSeenAt)}
        </div>

        {ep.mode === "collaborate" && <PeerTimeline key={ep.id} endpointId={ep.id} />}

        <PeerConversation key={scope} scope={scope} endpointId={ep.id} />
      </div>
    </div>
  );
}

function ApprovalsView({
  state,
  onRefresh,
}: {
  state: HallwayStateResponse;
  onRefresh: () => void;
}) {
  const rpc = useRpc<typeof rpcContract>();

  const approve = async (messageId: string, addToAllowlist: boolean) => {
    try {
      await rpc.call("approve_message", { messageId, addToAllowlist });
      toast.success(addToAllowlist ? "Approved & allowlisted" : "Approved");
      onRefresh();
    } catch (err) {
      toast.error(err instanceof Error ? err.message : "Failed to approve");
    }
  };

  const reject = async (messageId: string) => {
    try {
      await rpc.call("reject_message", { messageId });
      toast.success("Rejected");
      onRefresh();
    } catch (err) {
      toast.error(err instanceof Error ? err.message : "Failed to reject");
    }
  };

  return (
    <div className="mx-auto w-full max-w-3xl space-y-3 p-5">
      <div>
        <h2 className="text-sm font-semibold">Pending Approvals ({state.approvals.length})</h2>
        <p className="text-xs text-muted-foreground">
          Messages from coworkers not on a thread&apos;s allowlist wait here until you approve them.
        </p>
      </div>

      {state.approvals.length === 0 ? (
        <div className="rounded-xl border border-dashed border-border bg-card p-8 text-center text-xs text-muted-foreground">
          All clear — no messages waiting for approval.
        </div>
      ) : (
        state.approvals.map((m) => (
          <div key={m.id} className="rounded-xl border border-border bg-card p-4">
            <div className="flex items-center justify-between text-xs">
              <span>
                <strong className="font-mono">{m.fromEndpoint}</strong> →{" "}
                <span className="font-mono">{m.toEndpoint}</span>
              </span>
              <span className="text-[11px] text-muted-foreground">
                {formatRelative(m.createdAt)}
              </span>
            </div>
            <p className="mt-2 whitespace-pre-wrap rounded-md border border-border bg-muted/30 p-3 text-xs">
              {m.body}
            </p>
            <div className="mt-3 flex flex-wrap gap-2">
              <button
                type="button"
                onClick={() => void approve(m.id, false)}
                className="rounded-md bg-primary px-3 py-1.5 text-xs font-medium text-primary-foreground"
              >
                Approve once
              </button>
              <button
                type="button"
                onClick={() => void approve(m.id, true)}
                className="rounded-md border border-border bg-background px-3 py-1.5 text-xs font-medium hover:bg-muted"
              >
                Approve &amp; allowlist {m.fromUser}
              </button>
              <button
                type="button"
                onClick={() => void reject(m.id)}
                className="rounded-md border border-border bg-background px-3 py-1.5 text-xs font-medium text-destructive hover:bg-destructive/10"
              >
                Reject
              </button>
            </div>
          </div>
        ))
      )}
    </div>
  );
}

/* -------------------------------------------------------------------------- */
/*  Main Hallway Page Router                                                  */
/* -------------------------------------------------------------------------- */

function HallwayDashboard({ subPath }: PluginNavPanelProps) {
  const { state, candidates, loading, refresh } = useHallwayState();
  const route = useMemo(() => parseSubPath(subPath), [subPath]);

  if (loading && !state) {
    return (
      <div className="flex h-full items-center justify-center p-6 text-xs text-muted-foreground">
        Loading Hallway...
      </div>
    );
  }
  if (!state) return null;

  const selectedShared =
    route.kind === "thread"
      ? state.sharedThreads.find((s) => s.threadId === route.threadId) ?? null
      : null;

  return (
    <div className="flex h-full flex-col overflow-hidden bg-background text-foreground">
      {!state.relayConnected && (
        <div className="border-b border-destructive/30 bg-destructive/10 px-4 py-2 text-xs text-destructive">
          <strong>Relay offline</strong> ({state.relayError}). Local shared threads and fork history remain visible below.
        </div>
      )}

      {route.kind === "thread" && selectedShared ? (
        <SharedThreadWorkspace
          shared={selectedShared}
          forks={state.forks.filter((f) => f.parentThreadId === selectedShared.threadId)}
          selectedForkId={route.forkMessageId}
          onRefresh={refresh}
        />
      ) : route.kind === "approvals" ? (
        <div className="min-h-0 flex-1 overflow-y-auto">
          <ApprovalsView state={state} onRefresh={refresh} />
        </div>
      ) : route.kind === "peer" ? (
        <div className="min-h-0 flex-1 overflow-y-auto">
          <PeerView key={route.endpointId} endpointId={route.endpointId} state={state} />
        </div>
      ) : (
        <div className="min-h-0 flex-1 overflow-y-auto">
          <OverviewBoard state={state} candidates={candidates} onRefresh={refresh} />
        </div>
      )}
    </div>
  );
}

/* -------------------------------------------------------------------------- */
/*  Nav badge, Thread header action, Context card, & Sidebar row metadata     */
/* -------------------------------------------------------------------------- */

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
      onClick={() => navigate.toPluginPanel("hallway", { subPath: `thread/${threadId}` })}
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
            navigate.toPluginPanel("hallway", {
              subPath: `thread/${threadId}/fork/${fork.messageId}`,
            })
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
      className="inline-flex min-w-0 max-w-full items-center gap-1.5 text-[11px] text-muted-foreground"
      title={`Shared on Hallway as ${shared.endpointId} (${shared.mode}, ${shared.forkCount} forks)`}
    >
      <span className="hallway-shared-badge">
        <BbIcon name="hallway/hallway" className="h-3 w-3" />
        Shared
      </span>
      <span className="truncate">{shared.slug}</span>
      {shared.forkCount > 0 && <span className="shrink-0">· {shared.forkCount}</span>}
    </span>
  );
}

function useRecipientThreads() {
  return useRpcQuery({ contract: sharedWithMeContract, method: "shared_with_me", input: null });
}

function WatchRecipientThreads({ open }: { open: () => void }) {
  const { data, error, refetch } = useRecipientThreads();
  const previous = useRef(new Set<string>());
  useRealtime(HALLWAY_CHANGED, () => { void refetch(); });
  useEffect(() => {
    const timer = setInterval(() => { void refetch(); }, 30_000);
    return () => clearInterval(timer);
  }, [refetch]);
  useEffect(() => {
    if (!data || error) return;
    const current = new Set(data.threads.map((thread) => JSON.stringify([data.recipient, thread.id])));
    if ([...current].some((id) => !previous.current.has(id))) open();
    previous.current = current;
  }, [data, error, open]);
  return null;
}

function SharedWithMe({ dismiss }: { dismiss: () => void }) {
  const navigate = useBbNavigate();
  const { data, error } = useRecipientThreads();
  return (
    <section aria-label="Shared with me" className="px-2 py-1.5 text-xs">
      <h2 className="mb-1 px-2 font-semibold text-muted-foreground">Shared with me</h2>
      {error ? (
        <p className="px-2 text-muted-foreground">Couldn’t reach Hallway.</p>
      ) : !data ? (
        <p className="px-2 text-muted-foreground">Loading shared threads…</p>
      ) : data.threads.length === 0 ? (
        <p className="px-2 text-muted-foreground">No threads shared with you.</p>
      ) : (
        <ul className="max-h-56 space-y-0.5 overflow-y-auto">
          {data.threads.map((thread) => (
            <li key={thread.id}>
              <button
                type="button"
                title={thread.id}
                className="w-full rounded-md px-2 py-1.5 text-left hover:bg-accent focus-visible:bg-accent"
                onClick={() => {
                  navigate.toPluginPanel("hallway", { subPath: `peer/${thread.id}` });
                  dismiss();
                }}
              >
                <span className="block truncate font-medium">{thread.title}</span>
                <span className="flex items-center gap-1.5 text-muted-foreground">
                  <span className="hallway-shared-badge">Shared</span>
                  <span className="truncate">{thread.id}</span>
                  {thread.presence === "machine-offline" && <span>Offline</span>}
                </span>
              </button>
            </li>
          ))}
        </ul>
      )}
    </section>
  );
}

export default definePluginApp((app) => {
  const sharedWithMe = app.experimental_sidebarFooter.register({
    id: "shared-with-me",
    label: "Shared with me",
    icon: "hallway/hallway",
    kind: "disclosure",
    component: SharedWithMe,
  });
  app.slots.experimental_appOverlay({
    id: "watch-recipient-threads",
    component: () => <WatchRecipientThreads open={sharedWithMe.open} />,
  });
  app.slots.navPanel({
    id: "hallway",
    title: "Hallway",
    icon: "hallway/hallway",
    path: "hallway",
    component: HallwayDashboard,
    experimental_sidebar: HallwaySidebar,
    experimental_useBadge: useHallwayNavBadge,
  });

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
            navigate.toPluginPanel("hallway", { subPath: `thread/${thread.id}` });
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

  app.slots.experimental_threadRowMetadata<SharedIndex>({
    id: "hallway-row-badge",
    order: 30,
    useData: (_input: ExperimentalThreadRowMetadataDataInput) => useSharedThreadIndex(),
    component: RowSharedBadge,
  });
});
