import type { WakeupEvent } from "@hallway/protocol";

export interface Subscriber {
  user: string;
  endpointId?: string;
  send: (event: WakeupEvent) => void;
}

export class EventHub {
  private readonly subscribers = new Set<Subscriber>();
  private readonly inboxWaiters = new Map<string, Set<() => void>>();
  private readonly convWaiters = new Map<string, Set<() => void>>();

  subscribe(sub: Subscriber): () => void {
    this.subscribers.add(sub);
    return () => {
      this.subscribers.delete(sub);
    };
  }

  emit(event: WakeupEvent, targetUser?: string): void {
    for (const sub of this.subscribers) {
      if (targetUser && sub.user !== targetUser) continue;
      if (sub.endpointId && event.endpointId && sub.endpointId !== event.endpointId) continue;
      try {
        sub.send(event);
      } catch {
        // subscriber cleanup handled on stream close
      }
    }

    if (event.endpointId && (event.type === "message.queued" || event.type === "message.approved")) {
      const waiters = this.inboxWaiters.get(event.endpointId);
      if (waiters) {
        for (const wake of waiters) wake();
      }
    }

    if (event.conversationId && (event.type === "message.queued" || event.type === "message.approved")) {
      const waiters = this.convWaiters.get(event.conversationId);
      if (waiters) {
        for (const wake of waiters) wake();
      }
    }
  }

  waitForInbox(endpointId: string, timeoutMs: number, signal?: AbortSignal): Promise<void> {
    return this.waitOnMap(this.inboxWaiters, endpointId, timeoutMs, signal);
  }

  waitForConversation(conversationId: string, timeoutMs: number, signal?: AbortSignal): Promise<void> {
    return this.waitOnMap(this.convWaiters, conversationId, timeoutMs, signal);
  }

  private waitOnMap(
    map: Map<string, Set<() => void>>,
    key: string,
    timeoutMs: number,
    signal?: AbortSignal,
  ): Promise<void> {
    if (timeoutMs <= 0 || signal?.aborted) return Promise.resolve();

    return new Promise<void>((resolve) => {
      let set = map.get(key);
      if (!set) {
        set = new Set();
        map.set(key, set);
      }

      let done = false;
      const cleanup = () => {
        if (done) return;
        done = true;
        clearTimeout(timer);
        set?.delete(wake);
        if (set && set.size === 0) map.delete(key);
        signal?.removeEventListener("abort", cleanup);
        resolve();
      };

      const wake = () => cleanup();
      set.add(wake);
      const timer = setTimeout(cleanup, timeoutMs);
      signal?.addEventListener("abort", cleanup, { once: true });
    });
  }
}

export class SlidingWindowRateLimiter {
  private readonly hits = new Map<string, number[]>();
  private readonly maxPerWindow: number;
  private readonly windowMs: number;
  private readonly nowFn: () => number;

  constructor(maxPerWindow = 60, windowMs = 60_000, nowFn: () => number = () => Date.now()) {
    this.maxPerWindow = maxPerWindow;
    this.windowMs = windowMs;
    this.nowFn = nowFn;
  }

  check(key: string): boolean {
    const now = this.nowFn();
    const cutoff = now - this.windowMs;
    const list = (this.hits.get(key) ?? []).filter((ts) => ts > cutoff);
    if (list.length >= this.maxPerWindow) {
      this.hits.set(key, list);
      return false;
    }
    list.push(now);
    this.hits.set(key, list);
    return true;
  }
}
