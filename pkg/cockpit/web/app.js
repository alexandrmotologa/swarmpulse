(() => {
  "use strict";

  const state = {
    snapshot: { nodes: [], edges: [], wait_edges: [], root_query: "" },
    metrics: {},
    incidents: [],
    activeBreaks: {},
    traces: [],
    breakerMode: "arbitrate",
    selectedTrace: "",
    selectedNodeId: null,
    activeTab: "topology",
    replayStep: null, // null = live tail; integer = time-travel index
    simNodes: {}, // id -> { x, y, vx, vy, pinned }
    pulses: [],   // animated message pulses along edges
    dragNode: null
  };

  const PRESETS = {
    langgraph: {
      thread_id: "lg-prod-402",
      node: "Planner",
      next_node: "Coder",
      root_query: "Build JWT refresh rotation endpoint in Go",
      content: "Implement HMAC-SHA256 refresh token rotation with Postgres revocation table.",
      model: "gpt-4o",
      input_tokens: 410,
      output_tokens: 210
    },
    crewai: {
      crew_id: "crew-audit-19",
      delegated_by: "SecurityAuditor",
      coworker: "TerraformAgent",
      task: "Verify IAM policy least-privilege permissions for S3 audit bucket",
      state: "WAITING_FOR_PEER",
      waiting_for: "TerraformAgent",
      model: "claude-3-7-sonnet",
      input_tokens: 540,
      output_tokens: 180
    },
    autogen: {
      chat_id: "ag-chat-88",
      sender: "Reviewer",
      recipient: "Coder",
      content: "Please clarify line 10 in the revised mutex implementation and confirm.",
      model: "gpt-4o",
      input_tokens: 680,
      output_tokens: 140
    },
    otel: {
      resourceSpans: [{
        resource: { attributes: [{ key: "service.name", value: { stringValue: "Researcher" } }] },
        scopeSpans: [{
          spans: [{
            traceId: "otel-swarm-77",
            spanId: "sp-101",
            name: "agent.handoff",
            attributes: [
              { key: "swarm.source_agent", value: { stringValue: "Researcher" } },
              { key: "swarm.target_agent", value: { stringValue: "Synthesizer" } },
              { key: "swarm.message", value: { stringValue: "Collected 12 peer-reviewed benchmarks on vector quantization recall." } },
              { key: "gen_ai.request.model", value: { stringValue: "gemini-2.5-pro" } },
              { key: "gen_ai.usage.input_tokens", value: { intValue: "820" } },
              { key: "gen_ai.usage.output_tokens", value: { intValue: "310" } }
            ]
          }]
        }]
      }]
    }
  };

  const els = {
    wsBadge: document.getElementById("ws-badge"),
    wsStatusText: document.getElementById("ws-status-text"),
    ramPill: document.getElementById("ram-pill"),
    kpiMessages: document.getElementById("kpi-messages"),
    kpiMsgSub: document.getElementById("kpi-msg-sub"),
    kpiLoops: document.getElementById("kpi-loops"),
    kpiNoveltySub: document.getElementById("kpi-novelty-sub"),
    kpiDeadlocks: document.getElementById("kpi-deadlocks"),
    kpiWaitSub: document.getElementById("kpi-wait-sub"),
    kpiChpi: document.getElementById("kpi-chpi"),
    kpiChpiSub: document.getElementById("kpi-chpi-sub"),
    kpiSaved: document.getElementById("kpi-saved"),
    kpiFinopsSub: document.getElementById("kpi-finops-sub"),
    traceSelect: document.getElementById("trace-select"),
    rootQueryLine: document.getElementById("root-query-line"),
    topoCanvas: document.getElementById("topology-canvas"),
    canvasEmpty: document.getElementById("canvas-empty"),
    inspectorBadge: document.getElementById("inspector-badge"),
    inspectorBody: document.getElementById("inspector-body"),
    incidentCount: document.getElementById("incident-count"),
    incidentsList: document.getElementById("incidents-list"),
    waterfallCount: document.getElementById("waterfall-count"),
    waterfallTbody: document.getElementById("waterfall-tbody"),
    messageDetail: document.getElementById("message-detail"),
    noveltyChart: document.getElementById("novelty-chart"),
    chpiChart: document.getElementById("chpi-chart"),
    ingestPayload: document.getElementById("ingest-payload"),
    ingestResponse: document.getElementById("ingest-response"),
    activeBreaksList: document.getElementById("active-breaks-list"),
    timeScrubber: document.getElementById("time-scrubber"),
    scrubberReadout: document.getElementById("scrubber-readout"),
    btnScrubberLive: document.getElementById("btn-scrubber-live"),
    btnExportTrace: document.getElementById("btn-export-trace")
  };

  // Initialize payload box
  els.ingestPayload.value = JSON.stringify(PRESETS.langgraph, null, 2);

  // Tab navigation
  document.querySelectorAll(".tab-btn").forEach((btn) => {
    btn.addEventListener("click", () => {
      const target = btn.dataset.tab;
      state.activeTab = target;
      document.querySelectorAll(".tab-btn").forEach((b) => {
        const active = b.dataset.tab === target;
        b.classList.toggle("active", active);
        b.setAttribute("aria-selected", String(active));
      });
      document.querySelectorAll(".tab-panel").forEach((p) => {
        p.classList.toggle("active", p.id === "tab-" + target);
      });
      if (target === "charts") {
        drawTimeSeriesCharts();
      }
    });
  });

  // Mode toggle buttons
  document.querySelectorAll(".mode-btn").forEach((btn) => {
    btn.addEventListener("click", async () => {
      const mode = btn.dataset.mode;
      const res = await postJSON("/api/breaker/mode", { mode });
      if (res && res.breaker_mode) {
        state.breakerMode = res.breaker_mode;
        syncModeButtons();
      }
    });
  });

  function syncModeButtons() {
    document.querySelectorAll(".mode-btn").forEach((btn) => {
      btn.classList.toggle("active", btn.dataset.mode === state.breakerMode);
    });
  }

  // Scenario simulation triggers (execute real Go sentinel scenarios)
  document.getElementById("btn-sim-pingpong").addEventListener("click", () => runScenario("pingpong"));
  document.getElementById("btn-sim-deadlock").addEventListener("click", () => runScenario("deadlock"));
  document.getElementById("btn-sim-chpi").addEventListener("click", () => runScenario("hallucination"));
  document.getElementById("btn-sim-healthy").addEventListener("click", () => runScenario("healthy"));

  async function runScenario(scenario) {
    state.replayStep = null;
    await postJSON("/api/scenarios/run", { scenario, stream: true, interval_ms: 320 });
    await fetchSnapshot();
  }

  document.getElementById("btn-reset-all").addEventListener("click", async () => {
    await postJSON("/api/breaker/reset", { all: true });
    state.simNodes = {};
    state.selectedNodeId = null;
    state.selectedTrace = "";
    state.replayStep = null;
    els.messageDetail.classList.add("hidden");
    await fetchSnapshot();
  });

  els.traceSelect.addEventListener("change", async () => {
    state.selectedTrace = els.traceSelect.value;
    state.simNodes = {};
    state.selectedNodeId = null;
    state.replayStep = null;
    els.btnExportTrace.href = state.selectedTrace
      ? "/api/export/trace?trace_id=" + encodeURIComponent(state.selectedTrace)
      : "/api/export/trace";
    await fetchSnapshot();
  });

  els.timeScrubber.addEventListener("input", () => {
    const val = Number(els.timeScrubber.value);
    const total = (state.snapshot.edges || []).length;
    if (val >= total) {
      state.replayStep = null;
    } else {
      state.replayStep = val;
    }
    renderAll();
  });

  els.btnScrubberLive.addEventListener("click", () => {
    state.replayStep = null;
    renderAll();
  });

  // Preset buttons
  document.querySelectorAll(".preset-btn").forEach((btn) => {
    btn.addEventListener("click", () => {
      const p = PRESETS[btn.dataset.preset];
      if (p) {
        els.ingestPayload.value = JSON.stringify(p, null, 2);
      }
    });
  });

  document.getElementById("btn-send-ingest").addEventListener("click", async () => {
    try {
      const parsed = JSON.parse(els.ingestPayload.value);
      const res = await fetch("/api/v1/ingest", {
        method: "POST",
        headers: { "Content-Type": "application/json" },
        body: JSON.stringify(parsed)
      });
      const json = await res.json();
      els.ingestResponse.textContent = JSON.stringify(json, null, 2);
      await fetchSnapshot();
    } catch (err) {
      els.ingestResponse.textContent = "Error: " + err.message;
    }
  });

  document.getElementById("btn-force-trip").addEventListener("click", async () => {
    const traceID = document.getElementById("trip-trace").value.trim();
    const source = document.getElementById("trip-source").value.trim();
    const target = document.getElementById("trip-target").value.trim();
    const reason = document.getElementById("trip-reason").value.trim();
    await postJSON("/api/breaker/trip", { trace_id: traceID, source, target, reason });
    await fetchSnapshot();
  });

  document.getElementById("btn-reset-edge").addEventListener("click", async () => {
    const traceID = document.getElementById("trip-trace").value.trim();
    const source = document.getElementById("trip-source").value.trim();
    const target = document.getElementById("trip-target").value.trim();
    await postJSON("/api/breaker/reset", { trace_id: traceID, source, target });
    await fetchSnapshot();
  });

  async function postJSON(url, payload) {
    const res = await fetch(url, {
      method: "POST",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify(payload)
    });
    return res.json();
  }

  async function fetchSnapshot() {
    const q = state.selectedTrace ? "?trace_id=" + encodeURIComponent(state.selectedTrace) : "";
    const res = await fetch("/api/snapshot" + q);
    const data = await res.json();
    applyFullState(data);
  }

  function applyFullState(data) {
    if (data.snapshot) state.snapshot = data.snapshot;
    if (data.metrics) state.metrics = data.metrics;
    if (data.incidents) state.incidents = data.incidents;
    if (data.active_breaks) state.activeBreaks = data.active_breaks;
    if (data.traces) state.traces = data.traces;
    if (data.breaker_mode) {
      state.breakerMode = data.breaker_mode;
      syncModeButtons();
    }
    renderAll();
  }

  function activeEdgesView() {
    const all = state.snapshot.edges || [];
    if (state.replayStep === null || state.replayStep >= all.length) {
      return all;
    }
    return all.slice(0, Math.max(0, state.replayStep));
  }

  function activeNodesView(edges) {
    if (state.replayStep === null) {
      return state.snapshot.nodes || [];
    }
    const map = new Map();
    edges.forEach((e) => {
      if (!map.has(e.source)) {
        map.set(e.source, { id: e.source, status: "ACTIVE", messages_sent: 0, messages_received: 0, avg_novelty: 1, max_chpi: 0, tokens_used: 0, estimated_cost_usd: 0 });
      }
      if (!map.has(e.target)) {
        map.set(e.target, { id: e.target, status: "ACTIVE", messages_sent: 0, messages_received: 0, avg_novelty: 1, max_chpi: 0, tokens_used: 0, estimated_cost_usd: 0 });
      }
      const s = map.get(e.source);
      const t = map.get(e.target);
      s.messages_sent++;
      t.messages_received++;
      s.tokens_used += e.tokens || 0;
      s.estimated_cost_usd += e.cost_usd || 0;
      if (e.chpi > s.max_chpi) s.max_chpi = e.chpi;
      if (e.action === "kill") s.status = "HALTED";
      else if (e.state === "WAITING_FOR_PEER") s.status = "WAITING";
      else if (e.action === "arbitrate") s.status = "LOOPING";
    });
    return Array.from(map.values());
  }

  function renderScrubber() {
    const total = (state.snapshot.edges || []).length;
    els.timeScrubber.max = String(total);
    if (state.replayStep === null || state.replayStep >= total) {
      els.timeScrubber.value = String(total);
      els.scrubberReadout.textContent = total > 0 ? `Live (${total}/${total})` : "Live";
      els.btnScrubberLive.classList.add("hidden");
    } else {
      els.timeScrubber.value = String(state.replayStep);
      els.scrubberReadout.textContent = `Step ${state.replayStep}/${total}`;
      els.btnScrubberLive.classList.remove("hidden");
    }
  }

  function renderAll() {
    renderScrubber();
    renderKPIs();
    renderTraceOptions();
    renderIncidents();
    renderInspector();
    renderWaterfall();
    renderActiveBreaks();
    if (state.activeTab === "charts") {
      drawTimeSeriesCharts();
    }
    const hasNodes = (state.snapshot.nodes || []).length > 0;
    els.canvasEmpty.classList.toggle("hidden", hasNodes);
    els.rootQueryLine.textContent = state.snapshot.root_query
      ? "Root query: " + state.snapshot.root_query
      : "Root query: awaiting swarm traffic...";
  }

  function renderKPIs() {
    const m = state.metrics || {};
    const total = m.total_messages || 0;
    const allowed = m.allowed_messages || 0;
    const blocked = m.blocked_messages || 0;
    const rssMB = ((m.memory_rss_bytes || 0) / (1024 * 1024)).toFixed(1);

    els.ramPill.textContent = `RAM: ${rssMB} MB`;
    els.kpiMessages.textContent = String(total);
    els.kpiMsgSub.textContent = `${allowed} allowed | ${blocked} blocked`;
    els.kpiLoops.textContent = String(m.loops_detected || 0);
    els.kpiNoveltySub.textContent = `Latest novelty: ${(m.latest_novelty_delta ?? 1).toFixed(3)}`;
    els.kpiDeadlocks.textContent = String(m.deadlocks_detected || 0);
    els.kpiWaitSub.textContent = `${(state.snapshot.wait_edges || []).length} active wait edges`;
    els.kpiChpi.textContent = String(m.hallucinations_detected || 0);
    els.kpiChpiSub.textContent = `Latest CHPI: ${(m.latest_chpi ?? 0).toFixed(2)}`;
    els.kpiSaved.textContent = "$" + (m.total_saved_usd || 0).toFixed(4);
    els.kpiFinopsSub.textContent = `${(m.burn_tokens_per_sec || 0).toFixed(1)} tok/s | ${Math.round(m.avg_eval_latency_us || 0)} us eval`;
  }

  function renderTraceOptions() {
    const current = state.selectedTrace;
    const opts = ['<option value="">All Traces</option>'];
    (state.traces || []).forEach((t) => {
      const sel = t === current ? " selected" : "";
      opts.push(`<option value="${escapeHtml(t)}"${sel}>${escapeHtml(t)}</option>`);
    });
    els.traceSelect.innerHTML = opts.join("");
  }

  function renderIncidents() {
    const list = state.incidents || [];
    els.incidentCount.textContent = String(list.length);
    if (list.length === 0) {
      els.incidentsList.innerHTML = '<p class="muted">No anomalies detected.</p>';
      return;
    }
    els.incidentsList.innerHTML = list.slice(0, 25).map((inc) => {
      const cls = inc.severity === "CRITICAL" ? "incident-card critical" : "incident-card";
      const badgeCls = "badge-" + (inc.action_taken === "kill" ? "kill" : inc.action_taken === "arbitrate" ? "arbitrate" : "monitor");
      return `
        <div class="${cls}">
          <div class="incident-top">
            <strong class="tabular">${escapeHtml(inc.type)}</strong>
            <span class="badge ${badgeCls}">${escapeHtml(inc.action_taken.toUpperCase())}</span>
          </div>
          <div>${escapeHtml(inc.summary)}</div>
          <div class="muted tabular" style="margin-top:4px;">${escapeHtml((inc.agents || []).join(", "))} | ${escapeHtml(inc.trace_id)}</div>
        </div>`;
    }).join("");
  }

  function renderInspector() {
    const nodes = state.snapshot.nodes || [];
    const node = nodes.find((n) => n.id === state.selectedNodeId);
    if (!node) {
      els.inspectorBadge.textContent = "Select node";
      els.inspectorBody.innerHTML = '<p class="muted">Click any agent node on the topology canvas to inspect Lamport counters, novelty score, CHPI drift, and breaker controls.</p>';
      return;
    }
    els.inspectorBadge.textContent = node.status;
    els.inspectorBody.innerHTML = `
      <div class="kv-grid">
        <div class="kv-box"><span class="kv-k">Agent</span><span class="kv-v">${escapeHtml(node.id)}</span></div>
        <div class="kv-box"><span class="kv-k">Status</span><span class="kv-v">${escapeHtml(node.status)}</span></div>
        <div class="kv-box"><span class="kv-k">Sent / Recv</span><span class="kv-v tabular">${node.messages_sent} / ${node.messages_received}</span></div>
        <div class="kv-box"><span class="kv-k">Avg Novelty</span><span class="kv-v tabular">${node.avg_novelty.toFixed(3)}</span></div>
        <div class="kv-box"><span class="kv-k">Max CHPI</span><span class="kv-v tabular">${node.max_chpi.toFixed(2)}</span></div>
        <div class="kv-box"><span class="kv-k">Tokens / Spend</span><span class="kv-v tabular">${node.tokens_used} / $${node.estimated_cost_usd.toFixed(4)}</span></div>
      </div>
      ${node.waiting_for ? `<p class="muted">Waiting for peer: <strong>${escapeHtml(node.waiting_for)}</strong></p>` : ""}
      <div class="console-actions">
        <button type="button" id="btn-node-kill" class="btn btn-danger">Halt Agent</button>
        <button type="button" id="btn-node-reset" class="btn btn-secondary">Reset Node</button>
      </div>`;

    document.getElementById("btn-node-kill").addEventListener("click", async () => {
      await postJSON("/api/breaker/trip", {
        trace_id: state.selectedTrace || (state.traces[0] || "default-swarm"),
        source: node.id,
        target: node.waiting_for || "*",
        reason: "Halted from Cockpit node inspector"
      });
      await fetchSnapshot();
    });
    document.getElementById("btn-node-reset").addEventListener("click", async () => {
      await postJSON("/api/breaker/reset", {
        trace_id: state.selectedTrace || (state.traces[0] || "default-swarm"),
        source: node.id,
        target: node.waiting_for || "*"
      });
      await fetchSnapshot();
    });
  }

  function renderWaterfall() {
    const edges = activeEdgesView();
    els.waterfallCount.textContent = `${edges.length} events`;
    if (edges.length === 0) {
      els.waterfallTbody.innerHTML = '<tr><td colspan="9" class="muted center-cell">No events yet.</td></tr>';
      return;
    }

    const rows = edges.slice(-150).reverse();
    els.waterfallTbody.innerHTML = rows.map((e) => {
      const vcStr = Object.entries(e.vector_clock || {})
        .sort((a, b) => a[0].localeCompare(b[0]))
        .map(([k, v]) => `${k}:${v}`)
        .join(" ");
      const actCls = e.action === "kill" ? "badge-kill" : e.action === "arbitrate" ? "badge-arbitrate" : e.action === "monitor_alert" ? "badge-monitor" : "badge-allow";
      return `
        <tr data-seq="${e.seq}">
          <td data-label="Seq" class="tabular">#${e.seq}</td>
          <td data-label="Route"><strong>${escapeHtml(e.source)}</strong> &rarr; <strong>${escapeHtml(e.target)}</strong></td>
          <td data-label="Depth" class="tabular">${e.depth}</td>
          <td data-label="Clock" class="tabular">[${escapeHtml(vcStr)}]</td>
          <td data-label="Novelty" class="tabular">${e.novelty_delta.toFixed(3)}</td>
          <td data-label="CHPI" class="tabular">${e.chpi.toFixed(2)}</td>
          <td data-label="State" class="tabular">${escapeHtml(e.state || "IN_PROGRESS")}</td>
          <td data-label="Action"><span class="badge ${actCls}">${escapeHtml(e.action)}</span></td>
          <td data-label="Message">${escapeHtml(e.content_preview)}</td>
        </tr>`;
    }).join("");

    els.waterfallTbody.querySelectorAll("tr[data-seq]").forEach((tr) => {
      tr.addEventListener("click", () => {
        const seq = Number(tr.dataset.seq);
        const idx = edges.findIndex((x) => x.seq === seq);
        const edge = edges[idx];
        if (!edge) return;
        const prevEdge = findPreviousTurnInPair(edges, idx);
        const diffHtml = prevEdge ? renderTokenDiff(prevEdge.full_content, edge.full_content) : "";
        els.messageDetail.classList.remove("hidden");
        els.messageDetail.innerHTML = `
          <div><strong>Message #${edge.seq} (${escapeHtml(edge.message_id)})</strong> | Framework: <code>${escapeHtml(edge.framework)}</code> | Model: <code>${escapeHtml(edge.model || "n/a")}</code> | Tokens: ${edge.tokens} ($${edge.cost_usd.toFixed(5)})</div>
          ${edge.reason ? `<div class="accent-amber" style="margin-top:6px;"><strong>Sentinel Reason:</strong> ${escapeHtml(edge.reason)}</div>` : ""}
          <pre class="code-output" style="margin-top:8px;">${escapeHtml(edge.full_content)}</pre>
          ${diffHtml}`;
      });
    });
  }

  function findPreviousTurnInPair(edges, idx) {
    const cur = edges[idx];
    for (let i = idx - 1; i >= 0; i--) {
      const p = edges[i];
      if ((p.source === cur.source && p.target === cur.target) || (p.source === cur.target && p.target === cur.source)) {
        return p;
      }
    }
    return null;
  }

  function renderTokenDiff(prevText, curText) {
    const prevSet = new Set((prevText || "").toLowerCase().match(/[a-z0-9_]+/g) || []);
    const curTokens = (curText || "").match(/[a-zA-Z0-9_]+/g) || [];
    if (curTokens.length === 0) return "";
    let sharedCount = 0;
    const chips = curTokens.map((tok) => {
      const isShared = prevSet.has(tok.toLowerCase());
      if (isShared) sharedCount++;
      const cls = isShared ? "tok-shared" : "tok-novel";
      return `<span class="tok-chip ${cls}">${escapeHtml(tok)}</span>`;
    }).join("");
    const pct = Math.round((sharedCount / curTokens.length) * 100);
    return `
      <div style="margin-top:10px;">
        <div class="muted" style="margin-bottom:4px;"><strong>Lexical Overlap vs Previous Pair Turn:</strong> ${pct}% repeated (${sharedCount}/${curTokens.length} tokens) <span class="tok-chip tok-shared">repeated</span><span class="tok-chip tok-novel">novel</span></div>
        <div>${chips}</div>
      </div>`;
  }

  function renderActiveBreaks() {
    const entries = Object.entries(state.activeBreaks || {});
    if (entries.length === 0) {
      els.activeBreaksList.innerHTML = '<p class="muted">No active breaks.</p>';
      return;
    }
    els.activeBreaksList.innerHTML = entries.map(([k, reason]) => `
      <div class="break-item">
        <div>
          <strong class="tabular">${escapeHtml(k)}</strong>
          <div class="muted">${escapeHtml(reason)}</div>
        </div>
      </div>`).join("");
  }

  // Force-directed topology physics & Canvas rendering
  function syncSimNodes(width, height, nodesList) {
    const nodes = nodesList || activeNodesView(activeEdgesView());
    const activeIds = new Set(nodes.map((n) => n.id));
    Object.keys(state.simNodes).forEach((id) => {
      if (!activeIds.has(id)) delete state.simNodes[id];
    });
    const cx = width / 2;
    const cy = height / 2;
    nodes.forEach((n, idx) => {
      if (!state.simNodes[n.id]) {
        const angle = (idx / Math.max(1, nodes.length)) * Math.PI * 2;
        const r = Math.min(width, height) * 0.28;
        state.simNodes[n.id] = {
          x: cx + Math.cos(angle) * r,
          y: cy + Math.sin(angle) * r,
          vx: 0,
          vy: 0,
          pinned: false
        };
      }
    });
  }

  function stepTopology(width, height) {
    const edges = activeEdgesView();
    const nodes = activeNodesView(edges);
    if (nodes.length === 0) return;
    syncSimNodes(width, height, nodes);

    const cx = width / 2;
    const cy = height / 2;
    const ids = nodes.map((n) => n.id);

    // Repulsion between nodes
    for (let i = 0; i < ids.length; i++) {
      const a = state.simNodes[ids[i]];
      for (let j = i + 1; j < ids.length; j++) {
        const b = state.simNodes[ids[j]];
        let dx = b.x - a.x;
        let dy = b.y - a.y;
        let dist = Math.hypot(dx, dy) || 1;
        if (dist < 180) {
          const force = (180 - dist) * 0.04;
          const fx = (dx / dist) * force;
          const fy = (dy / dist) * force;
          if (!a.pinned) { a.vx -= fx; a.vy -= fy; }
          if (!b.pinned) { b.vx += fx; b.vy += fy; }
        }
      }
    }

    // Spring attraction along recent edges
    const seenPairs = new Set();
    edges.slice(-40).forEach((e) => {
      const key = e.source + "->" + e.target;
      if (seenPairs.has(key)) return;
      seenPairs.add(key);
      const a = state.simNodes[e.source];
      const b = state.simNodes[e.target];
      if (!a || !b || a === b) return;
      const dx = b.x - a.x;
      const dy = b.y - a.y;
      const dist = Math.hypot(dx, dy) || 1;
      const targetLen = 165;
      const force = (dist - targetLen) * 0.012;
      const fx = (dx / dist) * force;
      const fy = (dy / dist) * force;
      if (!a.pinned) { a.vx += fx; a.vy += fy; }
      if (!b.pinned) { b.vx -= fx; b.vy -= fy; }
    });

    // Center gravity & velocity damping
    ids.forEach((id) => {
      const p = state.simNodes[id];
      if (p.pinned) return;
      p.vx = (p.vx + (cx - p.x) * 0.008) * 0.82;
      p.vy = (p.vy + (cy - p.y) * 0.008) * 0.82;
      p.x = Math.max(48, Math.min(width - 48, p.x + p.vx));
      p.y = Math.max(48, Math.min(height - 48, p.y + p.vy));
    });
  }

  function statusColor(status) {
    switch (status) {
      case "DEADLOCKED":
      case "HALTED":
        return "#f87171";
      case "LOOPING":
        return "#fbbf24";
      case "HALLUCINATING":
        return "#a78bfa";
      case "WAITING":
        return "#38bdf8";
      default:
        return "#34d399";
    }
  }

  function drawTopology() {
    const canvas = els.topoCanvas;
    const rect = canvas.getBoundingClientRect();
    if (rect.width === 0 || rect.height === 0) {
      requestAnimationFrame(drawTopology);
      return;
    }
    const dpr = window.devicePixelRatio || 1;
    if (canvas.width !== Math.round(rect.width * dpr) || canvas.height !== Math.round(rect.height * dpr)) {
      canvas.width = Math.round(rect.width * dpr);
      canvas.height = Math.round(rect.height * dpr);
    }

    const ctx = canvas.getContext("2d");
    ctx.save();
    ctx.scale(dpr, dpr);
    ctx.clearRect(0, 0, rect.width, rect.height);

    stepTopology(rect.width, rect.height);

    const edges = activeEdgesView();
    const nodes = activeNodesView(edges);
    const waitEdges = state.replayStep === null ? (state.snapshot.wait_edges || []) : [];

    // Draw aggregated communication edges
    const edgeMap = new Map();
    edges.forEach((e) => {
      edgeMap.set(e.source + "->" + e.target, e);
    });

    edgeMap.forEach((e) => {
      const a = state.simNodes[e.source];
      const b = state.simNodes[e.target];
      if (!a || !b) return;

      const color = e.action === "kill" ? "#f87171" : e.action === "arbitrate" ? "#fbbf24" : "#38bdf8";
      drawArrow(ctx, a.x, a.y, b.x, b.y, color, false, 1.8);
    });

    // Draw active Wait-For deadlock dependencies as crimson dashed arrows
    waitEdges.forEach((w) => {
      const a = state.simNodes[w.from];
      const b = state.simNodes[w.to];
      if (!a || !b) return;
      drawArrow(ctx, a.x, a.y, b.x, b.y, "#f87171", true, 2.4);
    });

    // Animate message pulses
    const now = performance.now();
    state.pulses = state.pulses.filter((p) => now - p.t0 < 900);
    state.pulses.forEach((p) => {
      const a = state.simNodes[p.from];
      const b = state.simNodes[p.to];
      if (!a || !b) return;
      const u = (now - p.t0) / 900;
      const px = a.x + (b.x - a.x) * u;
      const py = a.y + (b.y - a.y) * u;
      ctx.beginPath();
      ctx.arc(px, py, 4.5, 0, Math.PI * 2);
      ctx.fillStyle = p.color;
      ctx.fill();
    });

    // Draw nodes
    nodes.forEach((n) => {
      const pos = state.simNodes[n.id];
      if (!pos) return;
      const col = statusColor(n.status);
      const selected = n.id === state.selectedNodeId;

      ctx.beginPath();
      ctx.arc(pos.x, pos.y, selected ? 26 : 22, 0, Math.PI * 2);
      ctx.fillStyle = "#121821";
      ctx.fill();
      ctx.lineWidth = selected ? 3 : 2;
      ctx.strokeStyle = col;
      ctx.stroke();

      ctx.fillStyle = "#eef3f9";
      ctx.font = "600 12px Inter, sans-serif";
      ctx.textAlign = "center";
      ctx.fillText(n.id, pos.x, pos.y + 38);

      ctx.fillStyle = col;
      ctx.font = "600 10px JetBrains Mono, monospace";
      ctx.fillText(n.messages_sent + "tx", pos.x, pos.y + 4);
    });

    ctx.restore();
    requestAnimationFrame(drawTopology);
  }

  function drawArrow(ctx, x1, y1, x2, y2, color, dashed, width) {
    const dx = x2 - x1;
    const dy = y2 - y1;
    const dist = Math.hypot(dx, dy) || 1;
    const ux = dx / dist;
    const uy = dy / dist;
    const sx = x1 + ux * 24;
    const sy = y1 + uy * 24;
    const ex = x2 - ux * 26;
    const ey = y2 - uy * 26;

    ctx.save();
    ctx.beginPath();
    if (dashed) ctx.setLineDash([6, 4]);
    ctx.moveTo(sx, sy);
    ctx.lineTo(ex, ey);
    ctx.strokeStyle = color;
    ctx.globalAlpha = dashed ? 0.9 : 0.55;
    ctx.lineWidth = width;
    ctx.stroke();

    const angle = Math.atan2(ey - sy, ex - sx);
    ctx.beginPath();
    ctx.setLineDash([]);
    ctx.moveTo(ex, ey);
    ctx.lineTo(ex - 9 * Math.cos(angle - Math.PI / 7), ey - 9 * Math.sin(angle - Math.PI / 7));
    ctx.lineTo(ex - 9 * Math.cos(angle + Math.PI / 7), ey - 9 * Math.sin(angle + Math.PI / 7));
    ctx.closePath();
    ctx.fillStyle = color;
    ctx.fill();
    ctx.restore();
  }

  // Canvas pointer interaction (click to inspect, drag to reposition)
  els.topoCanvas.addEventListener("pointerdown", (ev) => {
    const rect = els.topoCanvas.getBoundingClientRect();
    const x = ev.clientX - rect.left;
    const y = ev.clientY - rect.top;
    let hit = null;
    Object.entries(state.simNodes).forEach(([id, pos]) => {
      if (Math.hypot(pos.x - x, pos.y - y) <= 26) {
        hit = id;
      }
    });
    if (hit) {
      state.selectedNodeId = hit;
      state.dragNode = hit;
      state.simNodes[hit].pinned = true;
      renderInspector();
    }
  });

  window.addEventListener("pointermove", (ev) => {
    if (!state.dragNode) return;
    const rect = els.topoCanvas.getBoundingClientRect();
    const pos = state.simNodes[state.dragNode];
    if (pos) {
      pos.x = Math.max(36, Math.min(rect.width - 36, ev.clientX - rect.left));
      pos.y = Math.max(36, Math.min(rect.height - 36, ev.clientY - rect.top));
    }
  });

  window.addEventListener("pointerup", () => {
    state.dragNode = null;
  });

  // Time-series charts (Novelty Delta and CHPI)
  function drawTimeSeriesCharts() {
    const edges = activeEdgesView().slice(-60);
    drawMetricChart(els.noveltyChart, edges.map((e) => e.novelty_delta), 1.0, 0.15, "#38bdf8", "#f87171", "below");
    const maxChpi = Math.max(1.8, ...edges.map((e) => e.chpi || 0));
    drawMetricChart(els.chpiChart, edges.map((e) => e.chpi), maxChpi, 1.45, "#a78bfa", "#f87171", "above");
  }

  function drawMetricChart(canvas, values, maxVal, threshold, lineColor, alertColor, breachMode) {
    const rect = canvas.getBoundingClientRect();
    if (rect.width === 0 || rect.height === 0) return;
    const dpr = window.devicePixelRatio || 1;
    canvas.width = Math.round(rect.width * dpr);
    canvas.height = Math.round(rect.height * dpr);

    const ctx = canvas.getContext("2d");
    ctx.save();
    ctx.scale(dpr, dpr);
    ctx.clearRect(0, 0, rect.width, rect.height);

    const pad = { top: 20, right: 20, bottom: 28, left: 42 };
    const w = rect.width - pad.left - pad.right;
    const h = rect.height - pad.top - pad.bottom;

    // Grid & Y labels
    ctx.strokeStyle = "#253142";
    ctx.fillStyle = "#98a7bc";
    ctx.font = "11px JetBrains Mono, monospace";
    for (let i = 0; i <= 4; i++) {
      const y = pad.top + (h * i) / 4;
      ctx.beginPath();
      ctx.moveTo(pad.left, y);
      ctx.lineTo(pad.left + w, y);
      ctx.stroke();
      const val = (maxVal * (1 - i / 4)).toFixed(2);
      ctx.fillText(val, 4, y + 4);
    }

    // Threshold line
    const ty = pad.top + h * (1 - Math.min(1, threshold / maxVal));
    ctx.save();
    ctx.setLineDash([5, 4]);
    ctx.strokeStyle = alertColor;
    ctx.beginPath();
    ctx.moveTo(pad.left, ty);
    ctx.lineTo(pad.left + w, ty);
    ctx.stroke();
    ctx.restore();

    if (values.length === 0) {
      ctx.fillStyle = "#98a7bc";
      ctx.fillText("No telemetry samples yet", pad.left + 12, pad.top + h / 2);
      ctx.restore();
      return;
    }

    ctx.beginPath();
    values.forEach((v, idx) => {
      const x = pad.left + (values.length === 1 ? w / 2 : (idx / (values.length - 1)) * w);
      const y = pad.top + h * (1 - Math.min(1, Math.max(0, v) / maxVal));
      if (idx === 0) ctx.moveTo(x, y);
      else ctx.lineTo(x, y);
    });
    ctx.strokeStyle = lineColor;
    ctx.lineWidth = 2;
    ctx.stroke();

    values.forEach((v, idx) => {
      const x = pad.left + (values.length === 1 ? w / 2 : (idx / (values.length - 1)) * w);
      const y = pad.top + h * (1 - Math.min(1, Math.max(0, v) / maxVal));
      const breached = breachMode === "below" ? v < threshold : v > threshold;
      ctx.beginPath();
      ctx.arc(x, y, breached ? 4.5 : 3, 0, Math.PI * 2);
      ctx.fillStyle = breached ? alertColor : lineColor;
      ctx.fill();
    });

    ctx.restore();
  }

  // WebSocket live connection with automatic reconnect
  function connectWS() {
    const proto = location.protocol === "https:" ? "wss:" : "ws:";
    const ws = new WebSocket(`${proto}//${location.host}/ws`);

    ws.onopen = () => {
      els.wsBadge.className = "status-badge status-live";
      els.wsStatusText.textContent = "WS Live";
    };

    ws.onmessage = (ev) => {
      const msg = JSON.parse(ev.data);
      if (msg.type === "snapshot") {
        applyFullState(msg);
      } else if (msg.type === "message") {
        if (msg.edge) {
          state.pulses.push({
            from: msg.edge.source,
            to: msg.edge.target,
            color: msg.edge.action === "kill" ? "#f87171" : msg.edge.action === "arbitrate" ? "#fbbf24" : "#38bdf8",
            t0: performance.now()
          });
        }
        fetchSnapshot();
      } else if (msg.type === "incident" || msg.type === "reset") {
        fetchSnapshot();
      }
    };

    ws.onclose = () => {
      els.wsBadge.className = "status-badge status-warn";
      els.wsStatusText.textContent = "Reconnecting";
      setTimeout(connectWS, 1500);
    };
  }

  function escapeHtml(str) {
    return String(str || "")
      .replace(/&/g, "&amp;")
      .replace(/</g, "&lt;")
      .replace(/>/g, "&gt;")
      .replace(/"/g, "&quot;");
  }

  fetchSnapshot();
  connectWS();
  requestAnimationFrame(drawTopology);
})();
