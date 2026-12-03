type Attempt = { at: string; code: number; error?: string };
type Delivery = { id: string; key: string; topic: string; status: string; next: string; attempts: Attempt[] };
type Receipt = { at: string; eventId: string; signature: string; body: unknown; code: number };
type Snapshot = { events: Delivery[]; inbox: Receipt[] };

function element<T extends HTMLElement>(id: string): T {
  const node = document.getElementById(id);
  if (!node) throw new Error("Missing element " + id);
  return node as T;
}
function make(tag: string, text: string, className?: string): HTMLElement {
  const node = document.createElement(tag);
  node.textContent = text;
  if (className) node.className = className;
  return node;
}
const form = element<HTMLFormElement>("publish");
const key = form.elements.namedItem("key") as HTMLInputElement;
key.value = crypto.randomUUID();
const feedback = element<HTMLOutputElement>("feedback");
const connection = element<HTMLOutputElement>("connection");
const submit = element<HTMLButtonElement>("submit");
const setup = element("setup");
const backend = location.hostname === "127.0.0.1" || location.hostname === "localhost"
  ? location.origin
  : "http://127.0.0.1:4310";
element("command").textContent = 'DASHBOARD_ORIGIN=' + location.origin + ' go run .';
let connected = false;
let refreshing = false;
let rendered = "";

async function request<T>(path: string, options?: RequestInit): Promise<T> {
  const response = await fetch(backend + path, options);
  const data = await response.json();
  if (!response.ok) throw new Error(data.error || "Request failed");
  return data;
}

function render(state: Snapshot) {
  const encoded = JSON.stringify(state);
  if (encoded === rendered) return;
  rendered = encoded;
  const history = element("events");
  const inbox = element("inbox");
  const open = new Set(Array.from(document.querySelectorAll<HTMLDetailsElement>("details[open]"), detail => detail.id));
  history.replaceChildren();
  inbox.replaceChildren();
  if (!state.events.length) history.append(make("p", "No deliveries yet.", "muted"));
  if (!state.inbox.length) inbox.append(make("p", "No signed requests received yet.", "muted"));

  for (const event of [...state.events].reverse()) {
    const section = document.createElement("details");
    section.id = "event-" + event.id;
    section.open = open.has(section.id);
    const title = make("summary", event.topic);
    const status = make("span", event.status, "badge");
    status.dataset.state = event.status;
    title.append(status);
    section.append(title, make("p", event.id, "entry"));
    const attempts = make("ol", "", "attempts");
    for (const attempt of event.attempts) {
      attempts.append(make("li", new Date(attempt.at).toLocaleTimeString() + " · " + (attempt.code ? "HTTP " + attempt.code : attempt.error ?? "Connection error"), "entry"));
    }
    section.append(attempts);
    if (event.status === "queued") section.append(make("p", "Next attempt at " + new Date(event.next).toLocaleTimeString(), "entry"));
    if (event.status === "failed") {
      const replay = make("button", "Replay", "secondary") as HTMLButtonElement;
      replay.onclick = async () => {
        replay.disabled = true;
        try { await request("/api/events/" + event.id + "/replay", { method: "POST" }); await refresh(); }
        catch (error) { feedback.value = String(error); }
        finally { replay.disabled = false; }
      };
      section.append(replay);
    }
    history.append(section);
  }
  for (const [index, receipt] of [...state.inbox].entries()) {
    const section = document.createElement("details");
    section.id = "receipt-" + index;
    section.open = open.has(section.id);
    section.append(
      make("summary", "HTTP " + receipt.code + " · " + new Date(receipt.at).toLocaleTimeString()),
      make("p", "HMAC-SHA256 " + receipt.signature, "entry"),
      make("pre", JSON.stringify(receipt.body, null, 2)),
    );
    inbox.prepend(section);
  }
}
async function refresh() {
  if (refreshing) return;
  refreshing = true;
  try {
    render(await request<Snapshot>("/api/state"));
    connection.value = "Worker connected";
    setup.hidden = true;
    connected = true;
  } catch {
    connection.value = "Worker offline";
    setup.hidden = false;
    connected = false;
  } finally {
    refreshing = false;
    submit.disabled = !connected;
  }
}
form.onsubmit = async event => {
  event.preventDefault();
  if (!connected || submit.disabled) return;
  const data = new FormData(form);
  submit.disabled = true;
  try {
    const response = await request<Delivery>("/api/events", {
      method: "POST",
      headers: { "Content-Type": "application/json", "Idempotency-Key": String(data.get("key")) },
      body: JSON.stringify({ topic: data.get("topic"), payload: JSON.parse(String(data.get("payload"))), failures: Number(data.get("failures")) }),
    });
    feedback.value = "Event " + response.id.slice(0, 8) + " · " + response.status;
    await refresh();
  } catch (error) {
    feedback.value = error instanceof Error ? error.message : String(error);
  } finally {
    submit.disabled = !connected;
  }
};
element("refresh").onclick = refresh;
element("reconnect").onclick = refresh;
void refresh();
setInterval(() => { if (connected) void refresh(); }, 800);
