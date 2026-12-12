// Keep the relay's unacknowledged inbox as the durable source. Only a small
// window of work is needed locally. Never wait for a fork in the SSE reader.
export class DeliveryQueue {
  private readonly lanes = new Map<string, Map<string, () => Promise<void>>>();
  private readonly active = new Set<string>();
  private readonly pending = new Set<string>();
  private forks = 0;
  private closed = false;

  constructor(private readonly failed: (id: string, error: unknown) => void) {}

  enqueue(destination: string, id: string, run: () => Promise<void>) {
    if (this.closed || this.pending.has(id)) return;
    const lane = this.lanes.get(destination) ?? new Map();
    this.lanes.set(destination, lane);
    this.pending.add(id);
    lane.set(id, run);
    this.pump();
  }

  close() {
    this.closed = true;
    this.lanes.clear();
    this.pending.clear();
  }

  private pump() {
    for (const [destination, lane] of this.lanes) {
      if (this.closed || this.active.size >= 6) return;
      const fork = destination.startsWith("fork/");
      if (this.active.has(destination) || (fork && this.forks >= 2)) continue;
      const [id, run] = lane.entries().next().value!;
      this.active.add(destination);
      if (fork) this.forks++;
      void run().catch((error) => {
        // A failed handoff may already be queued in BB. Reconcile that item
        // before later messages to the same child on the next inbox scan.
        for (const key of lane.keys()) this.pending.delete(key);
        lane.clear();
        if (!this.closed) this.failed(id, error);
      }).finally(() => {
        this.pending.delete(id);
        this.active.delete(destination);
        if (fork) this.forks--;
        lane.delete(id);
        this.lanes.delete(destination);
        if (lane.size && !this.closed) this.lanes.set(destination, lane);
        this.pump();
      });
    }
  }
}
