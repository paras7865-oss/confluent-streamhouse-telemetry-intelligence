// Telemetry Intelligence dashboard: draws whatever snapshot the server last pushed over /ws.
// The server holds the state; this file only renders. Text from the feed is always set with
// textContent, never as HTML.

const $ = (id) => document.getElementById(id);
const BAR_SCALE = 1.25; // a strip is scaled to at least 125% of the component's limit
const LATENCY_LIMIT_MS = 500; // the "slow requests" rule in pipeline/01
const LABELS = { IGNORE: "Ignored", NOTIFY_APP_TEAM: "Notify app team", PAGE_PLATFORM: "Page platform" };
const TYPE_LABELS = { CONSUMER: "Consumer", PRODUCER: "Producer", BROKER: "Broker" };
const SIGNAL_LABELS = {
  SPIKE: "Spike",
  LAG_HIGH: "Lag high",
  LAG_SLO_BREACH: "Lag SLO breach",
  THROTTLED: "Throttled",
  LATENCY_HIGH: "Slow requests",
  REBALANCING: "Rebalancing",
  UNDER_REPLICATED: "Under-replicated",
  OFFLINE_PARTITIONS: "Offline partitions",
};

function el(tag, className, text) {
  const node = document.createElement(tag);
  if (className) node.className = className;
  if (text !== undefined && text !== null) node.textContent = text;
  return node;
}

const missing = (value) => value === null || value === undefined;
const count = (value) => (missing(value) ? "–" : Math.round(value).toLocaleString("en-US"));

function badge(decision) {
  const node = el("span", "badge", LABELS[decision] || decision || "No decision");
  if (decision) node.dataset.decision = decision;
  return node;
}

// What each component type is watched by: the big number, its limit, and one supporting fact.
function view(component) {
  const reading = component.reading || {};
  const profile = component.profile || {};
  if (component.component_type === "CONSUMER") {
    const slo = profile.lag_slo > 0 ? profile.lag_slo : null;
    return {
      value: reading.consumer_lag,
      unit: "behind",
      limit: slo,
      limitLabel: slo ? `SLO ${count(slo)}` : "",
      fact: slo ? `SLO ${count(slo)}, ${count(reading.records_per_sec)} rec/s` : `${count(reading.records_per_sec)} rec/s`,
      factBad: false,
    };
  }
  if (component.component_type === "BROKER") {
    const urp = reading.under_replicated_partitions || 0;
    const offline = reading.offline_partitions || 0;
    return {
      value: reading.request_latency_ms,
      unit: "ms p99",
      limit: LATENCY_LIMIT_MS,
      limitLabel: `slow above ${LATENCY_LIMIT_MS} ms`,
      fact: urp || offline ? `${count(urp)} under-replicated, ${count(offline)} offline` : "all partitions in sync",
      factBad: urp > 0 || offline > 0,
    };
  }
  const throttle = reading.throttle_time_ms || 0;
  return {
    value: reading.request_latency_ms,
    unit: "ms p99",
    limit: LATENCY_LIMIT_MS,
    limitLabel: `slow above ${LATENCY_LIMIT_MS} ms`,
    fact: throttle > 0 ? `throttled ${count(throttle)} ms` : "not throttled",
    factBad: throttle > 100,
  };
}

// ---- component tracks ----------------------------------------------------------
// One row per component, in a lane per type. The strip is its recent headline metric, oldest on
// the left, with a dashed line at its limit.

const tracks = new Map();

function buildTrack() {
  const track = el("div", "track");
  track.innerHTML = `
    <div class="track-id"><span class="track-name"></span><span class="track-owner"></span></div>
    <svg class="spark" viewBox="0 0 100 40" preserveAspectRatio="none" aria-hidden="true">
      <line class="spark-limit" x1="0" x2="100" y1="0" y2="0"></line><polyline class="spark-line" points=""></polyline>
    </svg>
    <div class="track-value"><span class="track-number">–</span><span class="track-unit"></span></div>
    <div class="track-fact"></div>
    <div class="track-decision"></div>`;
  const refs = {};
  for (const name of ["track-name", "track-owner", "spark-limit", "spark-line", "track-number", "track-unit", "track-fact", "track-decision"]) {
    refs[name] = track.querySelector(`.${name}`);
  }
  track.refs = refs;
  return track;
}

function renderTrack(track, component) {
  const r = track.refs;
  const profile = component.profile || {};
  const v = view(component);

  r["track-name"].textContent = component.component_id;
  track.title = profile.expected_behaviour || "";
  r["track-owner"].textContent = [profile.owner_team, profile.criticality].filter(Boolean).join(", ");
  r["track-number"].textContent = count(v.value);
  r["track-unit"].textContent = v.unit;
  track.classList.toggle("over", Boolean(v.limit) && !missing(v.value) && v.value >= v.limit);

  // The scale grows with the data: a batch load dwarfs any limit.
  const history = component.history || [];
  const top = Math.max(v.limit ? v.limit * BAR_SCALE : 0, ...history, 1);
  const y = (value) => (40 - (Math.min(value, top) / top) * 36 - 2).toFixed(1);
  if (history.length > 1) {
    const step = 100 / (history.length - 1);
    r["spark-line"].setAttribute("points", history.map((value, i) => `${(i * step).toFixed(1)},${y(value)}`).join(" "));
  }
  if (v.limit) {
    r["spark-limit"].setAttribute("y1", y(v.limit));
    r["spark-limit"].setAttribute("y2", y(v.limit));
    r["spark-limit"].style.display = "";
  } else {
    r["spark-limit"].style.display = "none";
  }

  r["track-fact"].textContent = v.fact;
  r["track-fact"].classList.toggle("bad", v.factBad);

  const action = component.latest_action;
  const decision = action ? action.decision : "";
  const key = `${decision}|${action ? action.cluster_clock : ""}`;
  if (track.dataset.decisionKey !== key) {
    track.dataset.decisionKey = key;
    if (decision) track.dataset.decision = decision; else delete track.dataset.decision;
    r["track-decision"].replaceChildren();
    if (action) {
      r["track-decision"].append(el("span", "when", action.cluster_clock), badge(decision));
    } else {
      const none = badge("");
      none.classList.add("none");
      none.textContent = "No signal";
      r["track-decision"].append(none);
    }
  }
}

function renderComponents(components) {
  $("board-empty").hidden = components.length > 0;
  for (const component of components) {
    let track = tracks.get(component.component_id);
    if (!track) {
      const lane = $(`lane-${component.component_type}`);
      if (!lane) continue; // type not known yet: wait for the profile or the first reading
      track = buildTrack();
      tracks.set(component.component_id, track);
      lane.hidden = false;
      lane.querySelector(".tracks").append(track);
    }
    renderTrack(track, component);
  }
}

// ---- anomaly detection -----------------------------------------------------

let signalsKey = "";

function renderSignals(snapshot) {
  const unlocked = snapshot.reveal.detection;
  $("detect-locked").hidden = unlocked;
  const signals = snapshot.signals;
  $("signals").hidden = !unlocked || signals.length === 0;
  $("signals-quiet").hidden = !unlocked || signals.length > 0;
  const key = signals.length ? `${signals.length}|${signals[0].component_id}|${signals[0].window_start}` : "";
  if (key === signalsKey) return;
  signalsKey = key;
  const rows = signals.map((signal) => {
    const row = el("tr");
    row.append(el("td", "", signal.cluster_clock), el("td", "", signal.component_id));
    const chips = el("td");
    for (const name of String(signal.signals || "").split(",").map((s) => s.trim()).filter(Boolean)) {
      chips.append(el("span", `chip ${name}`, SIGNAL_LABELS[name] || name));
    }
    const isConsumer = signal.component_type === "CONSUMER";
    row.append(chips, el("td", "num", isConsumer ? count(signal.avg_consumer_lag) : "–"));
    row.append(el("td", "num", missing(signal.avg_request_latency_ms) ? "–" : `${count(signal.avg_request_latency_ms)} ms`));
    return row;
  });
  $("signals-rows").replaceChildren(...rows);
}

// ---- agent -------------------------------------------------------------------

let actionsKey = "";

function renderTally(tally) {
  const ignored = tally.IGNORE || 0;
  const notified = tally.NOTIFY_APP_TEAM || 0;
  const paged = tally.PAGE_PLATFORM || 0;
  const total = ignored + notified + paged;
  $("n-ignore").textContent = ignored;
  $("n-notify").textContent = notified;
  $("n-flag").textContent = paged;
  const bar = $("tally-bar");
  if (!bar.firstChild) {
    for (const name of ["ignore", "notify", "flag"]) bar.append(el("span", `seg-${name}`));
  }
  [ignored, notified, paged].forEach((n, i) => { bar.children[i].style.flexGrow = n; });
  $("tally-note").textContent = total
    ? `${total} signals triaged. Each one that needed action went to the team that owns the fix, with a diagnosis and a first step.`
    : "";
}

function renderActions(snapshot) {
  const unlocked = snapshot.reveal.actions;
  $("agent-locked").hidden = unlocked;
  $("decisions").hidden = !unlocked;
  $("tally").hidden = !unlocked;
  renderTally(snapshot.tally);
  const actions = snapshot.actions;
  const total = Object.values(snapshot.tally).reduce((a, b) => a + b, 0);
  const key = actions.length ? `${total}|${actions[0].component_id}|${actions[0].cluster_clock}|${actions[0].decision}` : "";
  if (key === actionsKey) return;
  actionsKey = key;
  const items = actions.map((action) => {
    const item = el("li", "decision");
    if (action.decision) item.dataset.decision = action.decision;
    const head = el("div", "decision-head");
    head.append(badge(action.decision), el("span", "decision-who", action.component_id));
    head.append(el("span", "decision-when", [action.cluster_clock, action.owner_team, action.criticality].filter(Boolean).join(", ")));
    item.append(head);
    item.append(el("p", "decision-reason", action.diagnosis || action.raw_response || "The agent gave no diagnosis."));
    if (action.recommended_action) {
      const step = el("p", "decision-action");
      step.append(el("b", "", "First step: "), document.createTextNode(action.recommended_action));
      item.append(step);
    }
    if (action.team_message) {
      const message = el("div", "sms");
      message.append(el("span", "sms-label", `Message to ${action.slack_channel || "the team"}`), document.createTextNode(action.team_message));
      item.append(message);
    }
    return item;
  });
  $("decisions").replaceChildren(...items);
}

// ---- header and connection ----------------------------------------------------

function renderHeader(snapshot) {
  $("clock").textContent = snapshot.cluster_clock || "--:--";
  const feed = $("feed");
  if (snapshot.live) {
    feed.dataset.state = "live";
    $("feed-text").textContent = snapshot.mock ? "Live (mock feed)" : "Live";
  } else {
    feed.dataset.state = snapshot.connection_error ? "offline" : "waiting";
    $("feed-text").textContent = snapshot.connection_error ? "Not connected" : "Waiting for metrics";
  }
  const alert = $("alert");
  if (snapshot.connection_error && !snapshot.live) {
    alert.hidden = false;
    alert.textContent = snapshot.connection_error.detail;
  } else {
    alert.hidden = true;
  }
}

function render(snapshot) {
  renderHeader(snapshot);
  renderComponents(snapshot.components);
  renderSignals(snapshot);
  renderActions(snapshot);
}

function connect() {
  const socket = new WebSocket(`${location.protocol === "https:" ? "wss" : "ws"}://${location.host}/ws`);
  socket.onmessage = (event) => render(JSON.parse(event.data));
  socket.onclose = () => {
    $("feed").dataset.state = "offline";
    $("feed-text").textContent = "Dashboard stopped. Reconnecting";
    setTimeout(connect, 1500);
  };
}

connect();
