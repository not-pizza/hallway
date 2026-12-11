const pane = "hallway-shared-chats";

async function hallway($, args) {
  const result = await $.process.run(["hallway", "--json", ...args]);
  if (result.exitCode !== 0) throw new Error(result.stderr.trim() || "Hallway command failed.");
  return JSON.parse(result.stdout);
}

function terminalText(value) {
  return String(value).replace(/[\x00-\x08\x0b-\x1f\x7f-\x9f]/g, "");
}

let threads = [];
let selected = null;
let messages = [];
let status = "";
let busy = false;
const drafts = new Map();
let chatRevision = 0;
let chatTimer;
let chatOffline = false;
let timeline = null;
let timelineState = "";
let timelineTimer;
let timelineRequest;

const conversations = new Map();

async function update($, action) {
  if (busy) return;
  busy = true;
  status = "";
  $.ui.invalidate("ui.render");
  try {
    await action();
  } catch (error) {
    status = terminalText(error.message);
  } finally {
    busy = false;
    $.ui.invalidate("ui.render");
  }
}

async function readChat($) {
  const target = selected;
  const id = target && conversations.get(target.id);
  if (!id) return;
  const revision = ++chatRevision;
  try {
    const detail = await hallway($, ["conv", id]);
    if (revision !== chatRevision || target !== selected) return;
    if (detail.conversation.id !== id ||
        ![detail.conversation.targetEndpoint, detail.conversation.initiatorEndpoint].includes(target.id)) {
      throw new Error("Conversation does not belong to this thread.");
    }
    messages = detail.messages;
    chatOffline = false;
  } catch {
    if (revision === chatRevision && target === selected) chatOffline = true;
  }
}

function scheduleChat($) {
  if (chatTimer || !selected || !conversations.has(selected.id)) return;
  const target = selected;
  chatTimer = $.clock.after(chatOffline ? 5_000 : 2_000, async () => {
    if (selected !== target) return;
    await readChat($);
    if (selected === target) {
      chatTimer = undefined;
      $.ui.invalidate("ui.render");
    }
  });
}

function resetView() {
  ++chatRevision;
  chatTimer?.cancel();
  chatTimer = undefined;
  chatOffline = false;
  messages = [];
  timelineTimer?.cancel();
  timelineTimer = undefined;
  timeline = null;
  timelineState = "";
  timelineRequest = undefined;
}

async function readTimeline($) {
  const target = selected;
  if (!target || target.mode !== "collaborate" || timelineRequest === target) return;
  timelineRequest = target;
  try {
    const after = timeline ? ["--after", timeline.revision] : [];
    const view = await hallway($, ["thread-view", ...after, target.id]);
    if (selected !== target) return;
    timelineState = view.state;
    if (view.state === "snapshot") timeline = view.snapshot;
    if (view.state === "unavailable") timeline = null;
  } catch {
    if (selected === target) timelineState = "offline";
  } finally {
    if (timelineRequest === target) timelineRequest = undefined;
  }
}

function scheduleTimeline($) {
  if (timelineTimer || !selected || selected.mode !== "collaborate") return;
  const target = selected;
  timelineTimer = $.clock.after(timelineState === "unavailable" ? 5_000 : 2_000, async () => {
    timelineTimer = undefined;
    if (selected !== target) return;
    await readTimeline($);
    if (selected === target) $.ui.invalidate("ui.render");
  });
}

export function register(on) {
  on("session.start", async ($, event, next) => {
    await $.command.register({
      name: "hallway",
      description: "Open your shared Hallway chats",
      immediate: true,
    });
    return next(event);
  });

  on("command.run", { command: "hallway" }, async ($) => {
    await $.ui.open({ id: pane, title: "Hallway", focus: true, closeOnEscape: true });
    await update($, async () => {
      selected = null;
      resetView();
      threads = await hallway($, ["agents", "--shared-with-me"]);
    });
    return {};
  });

  on("ui.render", { component: "Pane" }, async ($, event, next) => {
    if (event.requestId !== pane) return next(event);
    const { Box, Text, Button, Input } = $.ui.resolve(event);
    const text = (value) => Text({ children: [value] });
    const button = (key, label, action) => Button({
      key, label, onPress: () => update($, action),
    });
    const refresh = button("refresh", "Refresh", async () => {
      if (selected) await Promise.all([readChat($), readTimeline($)]);
      else threads = await hallway($, ["agents", "--shared-with-me"]);
    });
    const heading = Text({ bold: true, children: [selected
      ? terminalText(timeline?.title || selected.title || selected.id)
      : "Shared with me"] });
    const children = [heading, refresh];
    if (busy) children.push(text("Working…"));
    if (status) children.push(text(status));

    if (!selected) {
      if (!threads.length && !busy && !status) children.push(text("No threads shared with you."));
      for (const thread of threads) {
        children.push(button(thread.id, terminalText(
          `${thread.title || thread.id} · ${thread.id}${thread.presence === "machine-offline" ? " · Offline" : ""}`,
        ), async () => {
          resetView();
          selected = { ...thread };
          await Promise.all([readChat($), readTimeline($)]);
        }));
      }
    } else {
      scheduleTimeline($);
      scheduleChat($);
      const endpoint = selected.id;
      const conversation = conversations.get(endpoint);
      const draftKey = conversation || endpoint;
      children.push(button("back", "All chats", async () => {
        selected = null;
        resetView();
        threads = await hallway($, ["agents", "--shared-with-me"]);
      }));
      if (conversation) children.push(text(terminalText(conversation)));
      if (chatOffline) children.push(text("Reconnecting to conversation…"));
      for (const message of messages.slice(-8)) {
        const label = message.toEndpoint !== endpoint ? "" : ({
          queued: " · Queued", delivered: " · Delivered", acked: " · Acknowledged",
          "pending-approval": " · Awaiting approval", rejected: " · Rejected",
        }[message.state] || "");
        children.push(Text({
          key: message.id,
          children: [terminalText(`${message.fromEndpoint}${label}: ${message.body}`)],
        }));
      }
      children.push(Input({
        key: `message-${draftKey}`,
        label: "Message",
        value: drafts.get(draftKey) || "",
        onInput: (value) => { drafts.set(draftKey, value); },
        submitLabel: "Send",
        onSubmit: (value) => update($, async () => {
          const body = value.trim();
          if (!body) return;
          const args = conversation ? ["--conv", conversation] : [];
          const sent = await hallway($, ["send", ...args, endpoint, "--", body]);
          ++chatRevision;
          conversations.set(endpoint, sent.conversation.id);
          drafts.delete(draftKey);
          if (!messages.some((message) => message.id === sent.message.id)) {
            messages = [...messages, sent.message];
          }
        }),
      }));
      children.push(Input({
        key: `resume-${endpoint}`,
        label: "Conversation ID",
        value: "",
        placeholder: "conv_…",
        submitLabel: "Open",
        onSubmit: (value) => update($, async () => {
          const id = value.trim();
          if (!/^conv_[a-zA-Z0-9_-]+$/.test(id)) throw new Error("Enter a Hallway conversation ID.");
          const detail = await hallway($, ["conv", id]);
          if (![detail.conversation.targetEndpoint, detail.conversation.initiatorEndpoint].includes(endpoint)) {
            throw new Error("That conversation belongs to a different Hallway thread.");
          }
          ++chatRevision;
          conversations.set(endpoint, id);
          chatOffline = false;
          messages = detail.messages;
        }),
      }));
      if (timelineState === "offline") children.push(text("Thread offline · reconnecting"));
      if (timeline) {
        children.push(text(terminalText(timeline.status)
          + (timeline.planMode ? " · Plan mode" : "")
          + (timeline.truncated ? " · Showing recent activity" : "")));
        for (const task of timeline.tasks) {
          children.push(text(terminalText(`${task.text} · ${task.status.replaceAll("_", " ")}`)));
        }
        for (const row of timeline.rows) {
          const line = row.kind === "message" ? `${row.role}: ${row.text}` : `${row.label} · ${row.status}`;
          children.push(Text({ key: row.id, children: [terminalText(line)] }));
        }
      }

    }
    return Box({ flexDirection: "column", children });
  });
}
