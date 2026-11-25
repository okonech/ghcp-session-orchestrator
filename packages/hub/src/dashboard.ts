export function renderDashboardHtml(): string {
  return `<!doctype html>
<html lang="en">
<head>
  <meta charset="utf-8" />
  <meta name="viewport" content="width=device-width,initial-scale=1" />
  <title>GHCP Session Mesh Hub</title>
  <style>
    :root { color-scheme: dark; --bg:#0d1117; --card:#161b22; --border:#30363d; --text:#e6edf3; --muted:#8b949e; --ok:#3fb950; --busy:#d29922; --off:#6e7681; --accent:#58a6ff; }
    * { box-sizing: border-box; }
    body { margin: 0; font-family: ui-sans-serif, system-ui, -apple-system, sans-serif; background: var(--bg); color: var(--text); padding: 24px; max-width: 1120px; margin-inline: auto; }
    h1 { margin: 0 0 8px; font-size: 20px; }
    h2 { margin: 24px 0 10px; font-size: 15px; color: var(--muted); text-transform: uppercase; letter-spacing: 0.05em; }
    .bar { display: flex; gap: 8px; align-items: center; margin-bottom: 20px; flex-wrap: wrap; }
    input, select { background: var(--card); border: 1px solid var(--border); color: var(--text); padding: 8px 10px; border-radius: 6px; font-family: ui-monospace, monospace; font-size: 12px; }
    input { min-width: 300px; }
    select { min-width: 180px; }
    .topic { display: inline-block; padding: 2px 7px; border-radius: 6px; font-size: 11px; background: rgba(88,166,255,.15); color: var(--accent); margin-right: 4px; margin-bottom: 2px; font-family: ui-monospace, monospace; }
    button { background: #238636; border: 1px solid #2ea043; color: #fff; padding: 8px 14px; border-radius: 6px; cursor: pointer; font-weight: 600; }
    button.secondary { background: var(--card); border-color: var(--border); color: var(--text); }
    .grid { display: grid; grid-template-columns: repeat(auto-fit, minmax(220px, 1fr)); gap: 12px; }
    .card { background: var(--card); border: 1px solid var(--border); border-radius: 8px; padding: 14px; }
    .badge { display: inline-block; padding: 2px 8px; border-radius: 999px; font-size: 11px; font-weight: 600; }
    .idle { background: rgba(63,185,80,.18); color: var(--ok); }
    .busy { background: rgba(210,153,34,.18); color: var(--busy); }
    .offline { background: rgba(110,118,129,.2); color: var(--off); }
    table { width: 100%; border-collapse: collapse; background: var(--card); border: 1px solid var(--border); border-radius: 8px; overflow: hidden; font-size: 13px; }
    th, td { text-align: left; padding: 10px 12px; border-bottom: 1px solid var(--border); vertical-align: top; }
    th { color: var(--muted); font-weight: 600; font-size: 12px; }
    code { font-family: ui-monospace, monospace; font-size: 12px; color: var(--accent); }
    .muted { color: var(--muted); font-size: 12px; }
    .err { color: #f85149; margin-top: 8px; font-size: 13px; }
  </style>
</head>
<body>
  <h1>GHCP Session Mesh Hub</h1>
  <div class="muted" style="margin-bottom:14px">Authenticated live overview of connected Copilot sessions, task board, advisory locks, and recent messages.</div>
  <div class="bar">
    <input id="tok" type="password" placeholder="Paste Hub Bearer access token (stored in sessionStorage only)" />
    <select id="channelSelect" title="Filter by Topic / Channel"><option value="">All topics</option></select>
    <button id="connectBtn">Connect</button>
    <button id="refreshBtn" class="secondary">Refresh</button>
    <span id="meta" class="muted"></span>
  </div>
  <div id="err" class="err"></div>
  <div id="content" style="display:none">
    <div id="stats" class="grid"></div>
    <h2>Peers</h2>
    <table id="peersTable"><thead><tr><th>Name</th><th>Status</th><th>Topics</th><th>Host</th><th>Repo / Branch</th><th>Role</th><th>Last Heartbeat</th></tr></thead><tbody></tbody></table>
    <h2>Tasks</h2>
    <table id="tasksTable"><thead><tr><th>ID</th><th>Topic</th><th>Title</th><th>Status</th><th>Priority</th><th>Owner</th><th>Depends On</th></tr></thead><tbody></tbody></table>
    <h2>Advisory Locks</h2>
    <table id="locksTable"><thead><tr><th>Topic</th><th>Resource</th><th>Owner</th><th>Reason</th><th>Expires</th></tr></thead><tbody></tbody></table>
    <h2>Recent Messages</h2>
    <table id="msgsTable"><thead><tr><th>Time</th><th>Topic</th><th>From &rarr; To</th><th>Mode</th><th>Status</th><th>Preview</th></tr></thead><tbody></tbody></table>
  </div>
  <script>
    const tokInput = document.getElementById('tok');
    const channelSelect = document.getElementById('channelSelect');
    const errEl = document.getElementById('err');
    const metaEl = document.getElementById('meta');
    const contentEl = document.getElementById('content');
    let timer = null;

    const saved = sessionStorage.getItem('ghcp_mesh_token');
    if (saved) { tokInput.value = saved; }

    function esc(s) {
      return String(s ?? '').replace(/[&<>"']/g, c => ({'&':'&amp;','<':'&lt;','>':'&gt;','"':'&quot;',"'":'&#39;'}[c]));
    }

    async function load() {
      const token = tokInput.value.trim();
      if (!token) return;
      errEl.textContent = '';
      try {
        const selectedChannel = channelSelect.value;
        const qs = selectedChannel ? ('?channel=' + encodeURIComponent(selectedChannel)) : '';
        const res = await fetch('/api/v1/status' + qs, { headers: { Authorization: 'Bearer ' + token } });
        if (!res.ok) {
          const body = await res.json().catch(() => ({}));
          throw new Error(body?.error?.message || ('HTTP ' + res.status));
        }
        const data = await res.json();
        contentEl.style.display = 'block';
        const channels = data.channels || [];
        const currentOpts = ['<option value="">All topics (' + channels.length + ')</option>'].concat(
          channels.map(c => '<option value="' + esc(c.channel) + '"' + (c.channel === selectedChannel ? ' selected' : '') + '>' + esc(c.channel) + ' (' + c.peersOnline + ' online)</option>')
        );
        channelSelect.innerHTML = currentOpts.join('');
        metaEl.textContent = 'Updated ' + new Date().toLocaleTimeString() + ' • SSE streams: ' + data.connectedStreams + (selectedChannel ? ' • topic: ' + selectedChannel : '');
        const s = data.stats;
        document.getElementById('stats').innerHTML = [
          ['Topics', s.channelsTotal ?? channels.length],
          ['Online Peers', s.peersOnline + ' / ' + s.peersTotal],
          ['Busy Peers', s.peersBusy],
          ['Queued Messages', s.messagesQueued + ' (total ' + s.messagesTotal + ')'],
          ['Tasks', s.tasksOpen + ' open • ' + s.tasksActive + ' active • ' + s.tasksCompleted + ' done'],
          ['Active Locks', s.locksActive]
        ].map(([k,v]) => '<div class="card"><div class="muted">' + esc(k) + '</div><div style="font-size:20px;font-weight:700;margin-top:4px">' + esc(v) + '</div></div>').join('');

        document.querySelector('#peersTable tbody').innerHTML = data.peers.map(p =>
          '<tr><td><strong>' + esc(p.name) + '</strong><div class="muted"><code>' + esc(p.sessionId.slice(0,12)) + '</code></div></td>' +
          '<td><span class="badge ' + esc(p.status) + '">' + esc(p.status) + '</span></td>' +
          '<td>' + (p.channels || [p.primaryChannel]).map(c => '<span class="topic">' + esc(c) + (c === p.primaryChannel ? '*' : '') + '</span>').join('') + '</td>' +
          '<td>' + esc(p.host) + '</td>' +
          '<td>' + esc(p.repo || '-') + (p.branch ? ' <code>' + esc(p.branch) + '</code>' : '') + '</td>' +
          '<td>' + esc(p.role || '-') + '</td>' +
          '<td class="muted">' + esc(p.lastHeartbeatAt) + '</td></tr>'
        ).join('') || '<tr><td colspan="7" class="muted">No peers registered yet.</td></tr>';

        document.querySelector('#tasksTable tbody').innerHTML = data.tasks.map(t =>
          '<tr><td><code>' + esc(t.id) + '</code></td><td><span class="topic">' + esc(t.channel) + '</span></td><td>' + esc(t.title) + '</td><td>' + esc(t.status) + '</td><td>' + esc(t.priority) + '</td><td>' + esc(t.ownerName || '-') + '</td><td>' + esc((t.dependsOn || []).join(', ') || '-') + '</td></tr>'
        ).join('') || '<tr><td colspan="7" class="muted">No tasks yet.</td></tr>';

        document.querySelector('#locksTable tbody').innerHTML = data.locks.map(l =>
          '<tr><td><span class="topic">' + esc(l.channel) + '</span></td><td><code>' + esc(l.resource) + '</code></td><td>' + esc(l.ownerName) + '</td><td>' + esc(l.reason || '-') + '</td><td class="muted">' + esc(l.leaseExpiresAt) + '</td></tr>'
        ).join('') || '<tr><td colspan="5" class="muted">No active locks.</td></tr>';

        document.querySelector('#msgsTable tbody').innerHTML = data.recentMessages.map(m =>
          '<tr><td class="muted">' + esc(m.createdAt) + '</td><td><span class="topic">' + esc(m.channel) + '</span></td><td>' + esc(m.fromName) + ' &rarr; ' + esc(m.toName) + '</td><td><code>' + esc(m.mode) + '</code></td><td>' + esc(m.status) + '</td><td>' + esc(m.body.slice(0,120)) + '</td></tr>'
        ).join('') || '<tr><td colspan="6" class="muted">No messages yet.</td></tr>';
      } catch (e) {
        errEl.textContent = 'Error: ' + e.message;
      }
    }

    document.getElementById('connectBtn').onclick = () => {
      sessionStorage.setItem('ghcp_mesh_token', tokInput.value.trim());
      load();
      if (timer) clearInterval(timer);
      timer = setInterval(load, 5000);
    };
    channelSelect.onchange = load;
    document.getElementById('refreshBtn').onclick = load;
    if (saved) { load(); timer = setInterval(load, 5000); }
  </script>
</body>
</html>`;
}
