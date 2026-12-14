'use strict';

const $ = (id) => document.getElementById(id);
const SVG_NS = 'http://www.w3.org/2000/svg';
const strategyNames = {adaptive: 'ADAPTIVE', every_step: 'EVERY STEP', 'every_k:4': 'EVERY 4 STEPS', restart: 'RESTART'};
let state = null;
let currentTab = 'demo';
let autoPrepared = false;
let polling = null;
let toastTimer = null;

function text(id, value) {
  const node = $(id);
  if (node) node.textContent = value == null || value === '' ? '—' : String(value);
}
function make(tag, className, value) {
  const node = document.createElement(tag);
  if (className) node.className = className;
  if (value != null) node.textContent = value;
  return node;
}
function svg(tag, attrs = {}, value) {
  const node = document.createElementNS(SVG_NS, tag);
  Object.entries(attrs).forEach(([key, val]) => node.setAttribute(key, val));
  if (value != null) node.textContent = value;
  return node;
}
function seconds(value) {
  if (value == null || !Number.isFinite(Number(value))) return '—';
  const n = Number(value);
  return `${n < 10 ? n.toFixed(2) : n.toFixed(1)} s`;
}
function milliseconds(value) {
  if (value == null || !Number.isFinite(Number(value))) return '—';
  const n = Number(value);
  return `${n < 10 ? n.toFixed(2) : n.toFixed(1)} ms`;
}
function shortWorker(id, workers = []) {
  if (!id) return '—';
  const found = workers.find((worker) => worker.id === id || id.startsWith(worker.hostname));
  return found ? found.label.toUpperCase() : `${String(id).slice(0, 12)}…`;
}
function showToast(message) {
  clearTimeout(toastTimer);
  text('toast', message);
  $('toast').hidden = false;
  toastTimer = setTimeout(() => { $('toast').hidden = true; }, 6000);
}

async function post(path, body = {}) {
  try {
    const response = await fetch(path, {method: 'POST', headers: {'Content-Type': 'application/json'}, body: JSON.stringify(body)});
    const data = await response.json();
    if (data.state) receiveState(data.state);
    if (!response.ok) throw new Error(data.error || `Controller returned ${response.status}`);
    return data;
  } catch (error) {
    showToast(error.message || String(error));
    throw error;
  }
}
function receiveState(next) {
  state = next;
  render();
  if (next.phase === 'offline' && !next.busy && !autoPrepared) {
    autoPrepared = true;
    post('/api/prepare').catch(() => {});
  }
}
async function fetchState() {
  try {
    const response = await fetch('/api/state', {cache: 'no-store'});
    if (response.ok) receiveState(await response.json());
  } catch (_) { /* EventSource will reconnect; retain the last good screen. */ }
}
function connectEvents() {
  const source = new EventSource('/api/events');
  source.onmessage = (event) => {
    try { receiveState(JSON.parse(event.data)); } catch (_) { /* Ignore a partial frame. */ }
  };
  source.onerror = () => {
    if (!polling) polling = setInterval(fetchState, 1200);
  };
  source.onopen = () => {
    if (polling) { clearInterval(polling); polling = null; }
  };
}

function selectTab(tab) {
  currentTab = tab;
  const demo = tab === 'demo';
  $('tab-demo').classList.toggle('active', demo);
  $('tab-lab').classList.toggle('active', !demo);
  $('tab-demo').setAttribute('aria-selected', String(demo));
  $('tab-lab').setAttribute('aria-selected', String(!demo));
  $('demo-controls').hidden = !demo;
  $('lab-controls').hidden = demo;
  $('comparison-panel').hidden = demo;
  text('view-name', demo ? 'GUIDED FAILURE' : 'CONTROLLED EXPERIMENT');
  if (state) renderComparison(state.comparison || []);
}

function render() {
  if (!state) return;
  const run = state.run || null;
  const replay = state.mode === 'replay';
  const badge = $('mode-badge');
  badge.className = `mode-badge ${replay ? 'replay' : state.docker?.available ? 'live' : 'offline'}`;
  text('mode-text', replay ? 'REPLAY' : state.docker?.available ? 'LIVE' : 'OFFLINE');
  text('phase-code', String(state.phase || 'unknown').toUpperCase());
  text('status-message', state.message || 'No controller status');
  $('replay-note').hidden = !replay;
  text('topology-mode', replay ? 'RECORDED CONTAINER STATE' : 'REAL CONTAINER STATE');
  const failure = state.phase === 'error' ? (run?.error || state.message) : run?.error;
  $('error-banner').hidden = !failure;
  text('error-banner', failure ? `RUNTIME FAULT // ${failure}` : '');
  $('run-demo-button').disabled = !state.can_run;
  $('run-lab-button').disabled = !state.can_run;
  $('compare-button').disabled = !state.can_run;
  $('replay-button').disabled = !state.replay_available || state.busy;
  ['strategy-select', 'failure-select', 'step-select', 'delay-select'].forEach((id) => { $(id).disabled = !!state.busy; });
  text('recording-stamp', state.recorded_at ? `VERIFIED REAL RUN / ${state.recorded_at}` : 'NO VERIFIED RECORDING');
  renderTopology(run);
  renderOwnership(run);
  renderPolicy(run);
  renderEvents(run);
  renderWorkflow(run);
  renderComparison(state.comparison || []);
}

function workerPath(x, y, w = 160, h = 82) {
  return `M${x + 7},${y} H${x + w - 7} L${x + w},${y + 7} V${y + h - 7} L${x + w - 7},${y + h} H${x + 7} L${x},${y + h - 7} V${y + 7} Z`;
}
function renderTopology(run) {
  const root = $('topology');
  root.replaceChildren();
  root.append(svg('path', {d: 'M15 15H28M15 15V28M905 15H892M905 15V28M15 395H28M15 395V382M905 395H892M905 395V382', stroke: '#272d32', fill: 'none'}));
  const positions = [[30, 125], [220, 125], [410, 125], [30, 254], [220, 254], [410, 254]];
  const workers = Array.from({length: 6}, (_, index) => run?.workers?.[index] || {
    id: `placeholder-${index}`, label: `worker-${String(index + 1).padStart(2, '0')}`,
    hostname: '', status: 'unknown', activity: 'waiting', step: null,
  });
  const referenceTime = run?.server_time ? Date.parse(run.server_time) / 1000 : Date.now() / 1000;
  const recentSaves = new Set((run?.events || []).filter((event) => event.event === 'save' && referenceTime - event.t < 0.6).map((event) => event.worker));

  // Controller bus and client channel.
  root.append(svg('path', {d: 'M240 51H405', class: 'svg-fault'}));
  root.append(svg('path', {d: 'M510 80V101H110V116M300 101V116M490 101V116M110 101H490M110 254V245M300 254V245M490 254V245', class: 'svg-fault'}));

  workers.forEach((worker, index) => {
    const [x, y] = positions[index];
    const active = recentSaves.has(worker.id) || (run?.owner === worker.id && run?.active_steps?.length);
    const path = `M${x + 160} ${y + 41}H620V222H660`;
    root.append(svg('path', {d: path, class: `svg-link ${active ? 'svg-link-active' : ''}`}));
  });

  // Browser client.
  root.append(svg('path', {d: workerPath(30, 22, 210, 58), class: 'svg-node'}));
  root.append(svg('text', {x: 45, y: 45, class: 'svg-label'}, 'BROWSER / CLIENT'));
  root.append(svg('text', {x: 45, y: 63, class: 'svg-sub'}, 'SUBMIT + OBSERVE / HTTP-SSE'));
  root.append(svg('rect', {x: 219, y: 32, width: 5, height: 5, class: 'svg-tick'}));

  // Fault controller.
  const injected = (run?.injected_events || []).some((event) => event.event === 'injected');
  root.append(svg('path', {d: workerPath(405, 22, 210, 58), class: `svg-node ${injected ? 'svg-node-dead' : 'svg-node-owned'}`}));
  root.append(svg('text', {x: 420, y: 45, class: 'svg-label'}, 'FAULT INJECTOR'));
  root.append(svg('text', {x: 420, y: 63, class: injected ? 'svg-sub svg-red' : 'svg-sub'}, injected ? `${String(run?.failure || '').toUpperCase()} INJECTED / REAL DOCKER` : `ARMED / STEP ${String(run?.fail_step || 9).padStart(2, '0')}`));

  workers.forEach((worker, index) => {
    const [x, y] = positions[index];
    const owner = run?.owner && (run.owner === worker.id || run.owner.startsWith(worker.hostname));
    const dead = worker.status && worker.status !== 'running' && worker.status !== 'unknown';
    const group = svg('g', {'data-worker': worker.label});
    group.append(svg('path', {d: workerPath(x, y), class: `svg-node ${dead ? 'svg-node-dead' : owner ? 'svg-node-owned' : ''}`}));
    group.append(svg('rect', {x: x + 12, y: y + 12, width: 5, height: 5, fill: dead ? '#f03545' : owner ? '#f03545' : worker.status === 'running' ? '#59d98c' : '#52585e'}));
    group.append(svg('text', {x: x + 25, y: y + 18, class: 'svg-label'}, String(worker.label).toUpperCase()));
    group.append(svg('text', {x: x + 12, y: y + 39, class: `svg-sub ${dead ? 'svg-red' : ''}`}, dead ? `${String(worker.status).toUpperCase()} / OFFLINE` : owner ? `OWNER / EPOCH ${run?.epoch || 0}` : String(worker.activity || 'idle').toUpperCase()));
    const activity = dead ? 'HEARTBEAT STOPPED' : worker.step ? `EXECUTING STEP ${String(worker.step).padStart(2, '0')}` : worker.status === 'unknown' ? 'AWAITING DOCKER STATE' : 'POLLING FOR CLAIMABLE WORK';
    group.append(svg('text', {x: x + 12, y: y + 58, class: 'svg-micro'}, activity));
    group.append(svg('text', {x: x + 12, y: y + 72, class: 'svg-micro'}, worker.hostname ? `CONTAINER ${worker.hostname.slice(0, 12)}` : 'STANDBY'));
    if (dead) {
      group.append(svg('path', {d: `M${x + 132} ${y + 12}l14 14m0-14l-14 14`, class: 'svg-cross'}));
    }
    root.append(group);
  });

  // PostgreSQL is intentionally shown as the sole coordination point.
  root.append(svg('path', {d: workerPath(660, 116, 220, 226), class: 'svg-node svg-node-db'}));
  root.append(svg('text', {x: 678, y: 143, class: 'svg-label'}, 'POSTGRESQL 16'));
  root.append(svg('text', {x: 678, y: 159, class: 'svg-sub'}, run?.db_delay_ms ? `DELAY RELAY / +${run.db_delay_ms * 2} MS ROUND TRIP` : 'DURABLE SOURCE OF TRUTH'));
  const rows = [
    ['WORKFLOWS', run ? String(run.status || 'pending').toUpperCase() : 'IDLE'],
    ['JOURNAL', `${run?.journal_steps?.length || 0} STEP ROWS`],
    ['TAKEOVERS', `${Math.max((run?.epoch || 1) - 1, 0)} RECORDED`],
  ];
  rows.forEach(([label, value], index) => {
    const y = 174 + index * 45;
    root.append(svg('rect', {x: 677, y, width: 186, height: 35, class: 'svg-db-row'}));
    root.append(svg('text', {x: 687, y: y + 14, class: 'svg-micro'}, label));
    root.append(svg('text', {x: 687, y: y + 27, class: index === 1 ? 'svg-green' : 'svg-sub'}, value));
  });
  root.append(svg('text', {x: 678, y: 326, class: 'svg-micro'}, `EPOCH ${String(run?.epoch || 0).padStart(2, '0')} / SYNC_COMMIT ON`));
}

function renderOwnership(run) {
  text('owner-value', run?.owner ? shortWorker(run.owner, run.workers) : 'NO OWNER');
  $('owner-value').title = run?.owner || '';
  text('epoch-value', String(run?.epoch || 0).padStart(2, '0'));
  let lease = '—';
  if (run?.lease_expires_at && run.status === 'running') {
    const reference = run.server_time ? Date.parse(run.server_time) : Date.now();
    lease = `${Math.max(0, (Date.parse(run.lease_expires_at) - reference) / 1000).toFixed(1)} s`;
  }
  text('lease-value', lease);
  text('journal-value', String(run?.journal_steps?.length || 0).padStart(2, '0'));
  text('takeover-value', String(Math.max((run?.epoch || 1) - 1, 0)).padStart(2, '0'));
  const status = run?.status || 'idle';
  text('workflow-status', status.toUpperCase());
  $('workflow-status').className = `status-tag ${status === 'running' ? 'running' : status === 'completed' ? 'completed' : status === 'failed' ? 'error' : ''}`;
}

function renderPolicy(run) {
  const policy = run?.policy;
  text('save-cost-value', policy ? milliseconds(policy.save_cost_ms) : '—');
  text('mtbf-value', policy ? seconds(policy.mtbf_seconds) : '—');
  text('target-value', policy ? seconds(policy.target_interval_seconds) : '—');
  text('unsaved-value', policy ? seconds(policy.unsaved_seconds) : '—');
  document.querySelector('.policy-panel').style.opacity = run && run.strategy !== 'adaptive' ? '.5' : '1';
}

function eventPresentation(event, workers) {
  const worker = shortWorker(event.worker, workers);
  switch (event.event) {
    case 'injected': return ['FAULT INJECTED', event.message || `${event.kind} / ${event.target}`, 'hot'];
    case 'unfrozen': return ['WORKER RESUMED', event.message || event.target, 'hot'];
    case 'takeover': return ['LEASE TAKEOVER', event.message, 'hot'];
    case 'attempt_start': return ['CLAIM ACCEPTED', `${worker} / epoch ${event.epoch} / ${event.strategy || ''}`, 'hot'];
    case 'attempt_end': return ['ATTEMPT END', `${worker} / ${event.outcome || ''}`, event.outcome === 'completed' ? 'save' : ''];
    case 'save': return ['JOURNAL COMMIT', `${event.count} step rows / ${milliseconds((event.seconds || 0) * 1000)} / ${worker}`, 'save'];
    case 'replayed': return ['JOURNAL REPLAY', `step ${String(event.step).padStart(2, '0')} / ${event.name} / ${worker}`, 'replay'];
    case 'step_start': return ['STEP START', `${String(event.step).padStart(2, '0')} / ${event.name} / ${worker}`, ''];
    case 'step_end': return ['STEP END', `${String(event.step).padStart(2, '0')} / ${seconds(event.seconds)} / ${worker}`, ''];
    case 'step_failed': return ['STEP FAILED', `${event.step} / ${event.name} / ${worker}`, 'hot'];
    default: return [String(event.event || 'EVENT').toUpperCase(), worker, ''];
  }
}
function renderEvents(run) {
  const list = $('event-list');
  list.replaceChildren();
  const events = [...(run?.events || []), ...(run?.injected_events || [])].sort((a, b) => a.t - b.t).slice(-5).reverse();
  if (!events.length) {
    list.append(make('div', 'empty-event', 'Awaiting runtime events…'));
    return;
  }
  events.forEach((event) => {
    const [type, detail, className] = eventPresentation(event, run?.workers || []);
    const row = make('div', `event-row ${className}`);
    const date = new Date(event.t * 1000);
    row.append(make('time', '', Number.isNaN(date.getTime()) ? '--:--:--' : date.toLocaleTimeString('en-GB', {hour12: false})));
    row.append(make('span', 'event-type', type));
    const detailNode = make('span', 'event-detail', detail || '—');
    detailNode.title = detail || '';
    row.append(detailNode);
    list.append(row);
  });
}

function renderWorkflow(run) {
  text('workflow-id', run ? `${String(run.id).toUpperCase()} / ${run.status}` : 'NO ACTIVE RUN');
  text('track-strategy', `STRATEGY / ${strategyNames[run?.strategy] || run?.strategy || '—'}${run?.db_delay_ms ? ` / DB +${run.db_delay_ms * 2} MS` : ''}`);
  text('track-progress', `${String(run?.completed_steps?.length || 0).padStart(2, '0')} / ${String(run?.total_steps || 0).padStart(2, '0')} STEPS EXECUTED`);
  text('track-mid', run ? `${run.name || 'COMPUTE CHAIN'} / ${run.failure?.toUpperCase()} @ ${String(run.fail_step).padStart(2, '0')}` : 'COMPUTE CHAIN');
  text('track-end', `${run?.total_steps || 30} / COMMIT`);
  const track = $('step-track');
  track.replaceChildren();
  const total = run?.total_steps || 30;
  const journal = new Set(run?.journal_steps || []);
  const completed = new Set(run?.completed_steps || []);
  const replayed = new Set(run?.replayed_steps || []);
  const active = new Set((run?.active_steps || []).map((item) => item.step));
  const interrupted = new Set(run?.interrupted_steps || []);
  for (let step = 1; step <= total; step++) {
    let status = 'pending';
    if (active.has(step)) status = 'active';
    else if (replayed.has(step)) status = 'replayed';
    else if (journal.has(step)) status = 'durable';
    else if (completed.has(step)) status = 'unsaved';
    else if (interrupted.has(step)) status = 'interrupted';
    const node = make('div', `workflow-step ${status}`);
    node.dataset.step = String(step).padStart(2, '0');
    node.title = `Step ${step}: ${status}`;
    track.append(node);
  }
  const metrics = run?.metrics || {};
  text('metric-completion', seconds(metrics.completion_seconds?.mean));
  text('metric-recovery', seconds(metrics.recovery_seconds?.mean));
  text('metric-saves', metrics.saves == null ? '—' : String(metrics.saves).padStart(2, '0'));
  text('metric-replayed', run ? String(run.replayed_steps?.length || 0).padStart(2, '0') : '—');
  text('metric-repeated', metrics.repeated_steps == null ? '—' : String(metrics.repeated_steps).padStart(2, '0'));
  text('metric-saved-reexec', run ? String(run.saved_steps_reexecuted || 0).padStart(2, '0') : '—');
}

function renderComparison(comparison) {
  if (currentTab !== 'lab') return;
  const body = $('comparison-body');
  body.replaceChildren();
  const rows = comparison.length ? comparison : Object.keys(strategyNames).map((strategy) => ({strategy, status: 'queued', metrics: {}}));
  rows.forEach((item) => {
    const row = make('tr', item.status || 'queued');
    const metrics = item.metrics || {};
    const values = [
      strategyNames[item.strategy] || item.strategy,
      String(item.status || 'queued').toUpperCase(),
      seconds(metrics.completion_seconds?.mean),
      seconds(metrics.recovery_seconds?.mean),
      metrics.saves ?? '—',
      metrics.save_seconds_mean == null ? '—' : milliseconds(metrics.save_seconds_mean * 1000),
      metrics.replayed_steps_count ?? '—',
      metrics.repeated_steps ?? '—',
      seconds(metrics.wasted_step_seconds),
    ];
    values.forEach((value) => row.append(make('td', '', value)));
    if (item.error) row.title = item.error;
    body.append(row);
  });
}

$('tab-demo').addEventListener('click', () => selectTab('demo'));
$('tab-lab').addEventListener('click', () => selectTab('lab'));
$('run-demo-button').addEventListener('click', () => post('/api/run', {scenario: 'demo'}).catch(() => {}));
$('run-lab-button').addEventListener('click', () => post('/api/run', {
  scenario: 'lab', strategy: $('strategy-select').value, failure: $('failure-select').value, fail_step: Number($('step-select').value), db_delay_ms: Number($('delay-select').value),
}).catch(() => {}));
$('compare-button').addEventListener('click', () => post('/api/compare', {
  failure: $('failure-select').value, fail_step: Number($('step-select').value), db_delay_ms: Number($('delay-select').value),
}).catch(() => {}));
$('reset-button').addEventListener('click', () => post('/api/reset').catch(() => {}));
$('lab-reset-button').addEventListener('click', () => post('/api/reset').catch(() => {}));
$('replay-button').addEventListener('click', () => post('/api/replay').catch(() => {}));
$('fullscreen-button').addEventListener('click', () => {
  if (document.fullscreenElement) document.exitFullscreen();
  else document.documentElement.requestFullscreen().catch(() => showToast('Fullscreen is unavailable in this browser'));
});

fetchState();
connectEvents();
