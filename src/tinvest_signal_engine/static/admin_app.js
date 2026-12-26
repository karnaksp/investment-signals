(function () {
  "use strict";

  const TOKEN_KEY = "tinvest_admin_token";
  const app = document.getElementById("app");
  const state = {
    token: localStorage.getItem(TOKEN_KEY) || "",
    minutes: localStorage.getItem("tinvest_admin_minutes") || "1440",
    auto: localStorage.getItem("tinvest_admin_auto") !== "0",
    offset: 0,
    runtime: null,
    signalRows: {},
    filters: {
      instrument: "",
      type: "",
      delivery: "",
      qmin: "",
      qmax: "",
      feedback: "",
      severity: "",
    },
    shadowUi: {
      data: null,
      toast: null,
      shadow: {
        search: "",
        mode: "ALL",
        source: "ALL",
        minN: "",
        minWin: "",
        netFilter: "ALL",
        horizon: "ALL",
        sortBy: "net_avg_bps",
        sortDir: "desc",
        selected: new Set(),
        lastIdx: null,
        reason: "",
      },
      live: {
        search: "",
        mode: "ALL",
        sortBy: "delivered",
        sortDir: "desc",
        selected: new Set(),
        lastIdx: null,
        reason: "",
      },
    },
    swingLabUi: {
      data: null,
      sortBy: "avg_net_pct",
      sortDir: "desc",
      toast: null,
    },
  };

  const nav = [
    ["triage", "Triage", "TR"],
    ["radar", "Компас", "RD"],
    ["shadow", "Shadow Lab", "SH"],
    ["swing-lab", "Swing Lab", "SW"],
    ["pulse", "Пульс", "PL"],
    ["audience", "Аудитория TG", "TG"],
    ["status", "Status", "ST"],
    ["signals", "Signals", "SG"],
    ["delivery", "Delivery", "DL"],
    ["calibration", "Calibration", "CL"],
    ["feedback", "Feedback", "FB"],
    ["instruments", "Instruments", "IN"],
    ["accuracy", "Accuracy", "AC"],
    ["settings", "Settings", "SE"],
  ];

  function route() {
    const raw = (location.hash || "#/triage").replace(/^#/, "") || "/triage";
    const u = new URL(raw, location.origin);
    return {
      name: (u.pathname.replace(/^\/+/, "") || "triage").toLowerCase(),
      params: u.searchParams,
    };
  }

  function esc(value) {
    return String(value == null ? "" : value)
      .replace(/&/g, "&amp;")
      .replace(/</g, "&lt;")
      .replace(/>/g, "&gt;")
      .replace(/"/g, "&quot;");
  }

  function n(value, digits) {
    const num = finiteNumberOrNull(value);
    if (num == null) return "-";
    return num.toLocaleString("ru-RU", {
      maximumFractionDigits: digits == null ? 1 : digits,
    });
  }

  function pct(value) {
    const num = finiteNumberOrNull(value);
    if (num == null) return "-";
    return (num * 100).toFixed(1) + "%";
  }

  function signedPct(value) {
    const num = finiteNumberOrNull(value);
    if (num == null) return "-";
    const sign = num > 0 ? "+" : "";
    return sign + (num * 100).toFixed(1) + "%";
  }

  function shortTime(value) {
    if (!value) return "-";
    const d = new Date(value);
    if (Number.isNaN(d.getTime())) return "-";
    return d.toLocaleString("ru-RU", {
      day: "2-digit",
      month: "2-digit",
      hour: "2-digit",
      minute: "2-digit",
    });
  }

  function finiteNumberOrNull(value) {
    if (value == null || value === "") return null;
    const num = Number(value);
    return Number.isFinite(num) ? num : null;
  }

  function finiteNumber(value, fallback) {
    const num = finiteNumberOrNull(value);
    return num == null ? fallback : num;
  }

  function params(obj) {
    const qs = new URLSearchParams();
    Object.entries(obj).forEach(([k, v]) => {
      if (v !== undefined && v !== null && String(v).trim() !== "") {
        qs.set(k, String(v).trim());
      }
    });
    const s = qs.toString();
    return s ? "?" + s : "";
  }

  async function api(path, options) {
    const res = await fetch(path, {
      ...(options || {}),
      headers: {
        "X-Admin-Token": state.token,
        ...((options && options.headers) || {}),
      },
    });
    const text = await res.text();
    let body = null;
    try {
      body = text ? JSON.parse(text) : null;
    } catch (_) {
      body = text;
    }
    if (!res.ok) {
      const detail = body && body.detail ? body.detail : text || res.statusText;
      throw new Error(detail);
    }
    return body;
  }

  function badge(text, cls) {
    return `<span class="badge ${cls || ""}">${esc(text)}</span>`;
  }

  function deliveryBadge(status) {
    const s = status || "unknown";
    return badge(s, s === "delivered" ? "b-delivered" : s === "suppressed" ? "b-suppressed" : "b-unknown");
  }

  function feedbackBadge(label) {
    const value = label || "unlabeled";
    const cls = value === "useful" ? "b-high" :
      value === "noise" ? "b-low" :
      value === "unsure" ? "b-medium" : "b-unknown";
    return badge(value, cls);
  }

  function safeHttpUrl(raw) {
    if (!raw || typeof raw !== "string") return "";
    try {
      const u = new URL(raw, window.location.origin);
      return u.protocol === "https:" || u.protocol === "http:" ? u.href : "";
    } catch (_e) {
      return "";
    }
  }

  function qualityBadge(score) {
    const q = finiteNumberOrNull(score);
    if (q == null) return badge("q -", "b-unknown");
    const cls = q >= 72 ? "b-high" : q >= 48 ? "b-medium" : "b-low";
    return badge("q " + Math.round(q), cls);
  }

  function severityBadge(sev) {
    const s = Number(sev || 0);
    return badge("S" + (s || "-"), s >= 3 ? "b-sev3" : s === 2 ? "b-sev2" : "");
  }

  function statusBadge(status) {
    const s = status || "unknown";
    const cls = s === "ok" ? "b-high" :
      s === "warning" ? "b-medium" :
      s === "critical" ? "b-low" : "b-unknown";
    return badge(s, cls);
  }

  function durationShort(seconds) {
    const nsec = finiteNumberOrNull(seconds);
    if (nsec == null) return "-";
    if (nsec < 60) return Math.round(nsec) + "s";
    if (nsec < 3600) return Math.round(nsec / 60) + "m";
    if (nsec < 86400) return Math.round(nsec / 3600) + "h";
    return Math.round(nsec / 86400) + "d";
  }

  function signalScore(row) {
    const p = row.payload || {};
    const q = finiteNumber(p.quality_score, 0);
    const delivered = (row.delivery_status || p.delivery_status) === "delivered" ? 100 : 0;
    return delivered + q + finiteNumber(row.severity, 0) * 8 + Math.abs(finiteNumber(row.z_score, 0));
  }

  function humanLine(row) {
    const p = row.payload || {};
    const i = p.interpretation || {};
    return i.headline_ru || p.interpretation_ru || (row.summary || "").split("\n")[0] || "";
  }

  function interpretationFacts(payload) {
    const i = (payload || {}).interpretation || {};
    const facts = Array.isArray(i.facts) ? i.facts : [];
    if (!facts.length) return "";
    return `
      <div class="fact-grid">
        ${facts.slice(0, 12).map((f) => `
          <div class="fact">
            <div class="label">${esc(f.label || f.key || "")}</div>
            <div class="value">${esc(f.value || "")}</div>
          </div>
        `).join("")}
      </div>
    `;
  }

  function renderShell(active) {
    app.className = "";
    app.innerHTML = `
      <div class="shell">
        <aside class="side">
          <div class="brand">
            <div class="brand-mark">SC</div>
            <div>
              <div class="brand-title">Signal Cockpit</div>
              <div class="brand-sub">T-Invest anomaly desk</div>
            </div>
          </div>
          <nav class="nav">
            ${nav.map(([id, label, glyph]) => `
              <a href="#/${id}" class="${id === active ? "active" : ""}">
                <span class="glyph">${glyph}</span><span>${label}</span>
              </a>
            `).join("")}
          </nav>
          <div class="side-footer">
            <label for="tokenInput">Admin token</label>
            <input id="tokenInput" type="password" value="${esc(state.token)}" autocomplete="off" />
            <button id="saveToken" class="primary">Save token</button>
          </div>
        </aside>
        <main class="main">
          <div class="topbar">
            <div class="topbar-left">
              <span class="status-dot"></span>
              <span id="runtimeBadge" class="runtime-badge"></span>
              <span class="status-text"><strong>${esc(activeLabel(active))}</strong> / ${esc(periodLabel())}</span>
            </div>
            <div class="topbar-right">
              <select id="periodSelect" title="Период">
                ${periodOption("60", "1h")}
                ${periodOption("360", "6h")}
                ${periodOption("1440", "24h")}
                ${periodOption("10080", "7d")}
                ${periodOption("0", "All")}
              </select>
              <label class="toggle"><input id="autoRefresh" type="checkbox" ${state.auto ? "checked" : ""} /> auto</label>
              <button id="refreshBtn" class="icon" title="Refresh">R</button>
            </div>
          </div>
          <section id="view" class="view"></section>
        </main>
      </div>
    `;
    document.getElementById("saveToken").onclick = () => {
      state.token = document.getElementById("tokenInput").value.trim();
      localStorage.setItem(TOKEN_KEY, state.token);
      loadCurrent();
    };
    document.getElementById("periodSelect").onchange = (e) => {
      state.minutes = e.target.value;
      localStorage.setItem("tinvest_admin_minutes", state.minutes);
      state.offset = 0;
      loadCurrent();
    };
    document.getElementById("autoRefresh").onchange = (e) => {
      state.auto = e.target.checked;
      localStorage.setItem("tinvest_admin_auto", state.auto ? "1" : "0");
    };
    document.getElementById("refreshBtn").onclick = () => loadCurrent();
    updateRuntimeBadge();
  }

  function rememberRuntime(data) {
    if (data && data.runtime) {
      state.runtime = data.runtime;
      updateRuntimeBadge();
    }
  }

  function runtimeLabel() {
    const rt = state.runtime || {};
    const sha = String(rt.commit_sha || "unknown");
    const shortSha = sha === "unknown" ? sha : sha.slice(0, 12);
    const version = rt.app_version || "0.0.0+local";
    const built = rt.build_time && rt.build_time !== "unknown" ? " / " + rt.build_time : "";
    return "v" + version + " / " + shortSha + built;
  }

  function updateRuntimeBadge() {
    const el = document.getElementById("runtimeBadge");
    if (el && state.runtime) el.textContent = runtimeLabel();
  }

  function periodOption(value, label) {
    return `<option value="${value}" ${state.minutes === value ? "selected" : ""}>${label}</option>`;
  }

  function activeLabel(active) {
    const item = nav.find((x) => x[0] === active);
    return item ? item[1] : "Signal";
  }

  function periodLabel() {
    return state.minutes === "0" ? "all time" : "last " + activePeriodShort();
  }

  function activePeriodShort() {
    return state.minutes === "60" ? "1h" :
      state.minutes === "360" ? "6h" :
      state.minutes === "1440" ? "24h" :
      state.minutes === "10080" ? "7d" : "all";
  }

  function sourceHealthMinutes() {
    const m = Number(state.minutes || 1440);
    return m > 0 ? m : 1440;
  }

  function view() {
    return document.getElementById("view");
  }

  function authEmpty() {
    view().innerHTML = `
      <div class="page-head"><div><h1>Signal Cockpit</h1><p>Введите ADMIN_API_TOKEN в левой панели.</p></div></div>
      <div class="empty">API защищён токеном. Токен хранится только в localStorage браузера.</div>
    `;
  }

  function pageHead(title, sub, actionHtml) {
    return `
      <div class="page-head">
        <div><h1>${esc(title)}</h1>${sub ? `<p>${esc(sub)}</p>` : ""}</div>
        ${actionHtml || ""}
      </div>
    `;
  }

  function metrics(items) {
    return `<div class="metrics">${items.map((m) => `
      <div class="metric">
        <div class="label">${esc(m.label)}</div>
        <div class="value">${m.value}</div>
        <div class="hint">${esc(m.hint || "")}</div>
      </div>
    `).join("")}</div>`;
  }

  function table(headers, rows, emptyText) {
    if (!rows.length) return `<div class="empty">${esc(emptyText || "Нет данных")}</div>`;
    return `
      <div class="table-wrap">
        <table>
          <thead><tr>${headers.map((h) => `<th class="${h.cls || ""}">${esc(h.label)}</th>`).join("")}</tr></thead>
          <tbody>${rows.join("")}</tbody>
        </table>
      </div>
    `;
  }

  function rememberSignalRows(rows) {
    (rows || []).forEach((row) => {
      if (row && row.signal_id) state.signalRows[row.signal_id] = row;
    });
  }

  function feedbackControls(row) {
    const current = row.admin_feedback_label || "";
    const labels = [
      ["useful", "Useful"],
      ["noise", "Noise"],
      ["unsure", "Unsure"],
    ];
    return `
      <div class="feedback-cell">
        ${feedbackBadge(current)}
        <div class="feedback-actions">
          ${labels.map(([value, label]) => `<button type="button" class="feedback-btn ${current === value ? "is-active" : ""}" data-signal-id="${esc(row.signal_id)}" data-feedback="${esc(value)}" title="Mark ${esc(label.toLowerCase())}">${esc(label)}</button>`).join("")}
        </div>
      </div>
    `;
  }

  function bindQuickFeedback(reloadFn) {
    document.querySelectorAll(".feedback-btn").forEach((btn) => {
      btn.onclick = async () => {
        const signalId = btn.getAttribute("data-signal-id") || "";
        const label = btn.getAttribute("data-feedback") || "";
        if (!signalId || !label) return;
        const row = state.signalRows[signalId] || {};
        btn.disabled = true;
        try {
          await api("/admin/api/feedback", {
            method: "POST",
            headers: { "Content-Type": "application/json" },
            body: JSON.stringify({
              signal_id: signalId,
              label,
              note: row.admin_feedback_note || "",
            }),
          });
          row.admin_feedback_label = label;
          row.admin_feedback_at = new Date().toISOString();
          state.signalRows[signalId] = row;
          await reloadFn();
        } catch (err) {
          btn.disabled = false;
          showError(err);
        }
      };
    });
  }

  function signalRow(row) {
    const p = row.payload || {};
    const status = row.delivery_status || p.delivery_status || "unknown";
    const reason = row.delivery_reason || p.delivery_reason || "unknown";
    return `
      <tr>
        <td class="mono">${shortTime(row.detected_at)}</td>
        <td><a href="#/signal?id=${encodeURIComponent(row.signal_id)}"><strong>${esc(row.ticker)}</strong></a><div class="muted">${esc(row.instrument_id)}</div></td>
        <td><span class="clip">${esc(row.signal_type)}</span></td>
        <td>${deliveryBadge(status)}<div class="muted clip">${esc(reason)}</div></td>
        <td>${qualityBadge(p.quality_score)}</td>
        <td>${severityBadge(row.severity)}</td>
        <td>${feedbackControls(row)}</td>
        <td class="num">${n(row.z_score, 2)}</td>
        <td class="clip">${esc(humanLine(row))}</td>
      </tr>
    `;
  }

  async function pageTriage() {
    const [ov, delivery, signals, settings, pipeline] = await Promise.all([
      api("/admin/api/overview" + params({ minutes: state.minutes })),
      api("/admin/api/delivery/overview" + params({ minutes: state.minutes })),
      api("/admin/api/signals" + params({ minutes: state.minutes, limit: 40 })),
      api("/admin/api/settings"),
      api("/admin/api/pipeline/status" + params({ minutes: sourceHealthMinutes() })),
    ]);
    rememberRuntime(settings);
    rememberSignalRows(signals.items || []);
    const totals = delivery.totals || {};
    const all = totals.total || 0;
    const ranked = (signals.items || []).slice().sort((a, b) => signalScore(b) - signalScore(a)).slice(0, 14);
    const last = (ov.totals || {}).last_detected_at;
    view().innerHTML = `
      ${pageHead("Triage", "Очередь внимания, доставка и шум за выбранный период.")}
      ${pipelineStatusPanel(pipeline)}
      ${metrics([
        { label: "Generated", value: n(all, 0), hint: "saved signals" },
        { label: "Delivered", value: n(totals.delivered, 0), hint: pct(totals.delivery_rate) },
        { label: "Suppressed", value: n(totals.suppressed, 0), hint: "visible in cockpit" },
        { label: "Last signal", value: shortTime(last), hint: "exchange stream" },
      ])}
      <div class="grid-2">
        <section class="panel">
          <div class="panel-head"><h2>Priority Queue</h2><a href="#/signals">Open table</a></div>
          ${table(priorityHeaders(), ranked.map(priorityRow), "Нет сигналов за период")}
        </section>
        <div class="stack">
          <section class="panel">
            <div class="panel-head"><h2>Delivery Funnel</h2></div>
            <div class="panel-body">${deliveryFunnel(totals)}</div>
          </section>
          <section class="panel">
            <div class="panel-head"><h2>Suppressed Reasons</h2><a href="#/delivery">Details</a></div>
            <div class="panel-body">${reasonBars(delivery.reasons || [])}</div>
          </section>
          <section class="panel">
            <div class="panel-head"><h2>Hot Tickers</h2><a href="#/instruments">All</a></div>
            ${tickerTable(delivery.by_ticker || [], 8)}
          </section>
        </div>
      </div>
    `;
    bindQuickFeedback(() => pageTriage());
  }

  function pipelineStatusPanel(data) {
    const d = data || {};
    const m = d.metrics || {};
    const checks = Array.isArray(d.checks) ? d.checks : [];
    const critical = checks.filter((c) => c.status === "critical").length;
    const warning = checks.filter((c) => c.status === "warning").length;
    return `
      <section class="panel">
        <div class="panel-head">
          <h2>Signal Pipeline Status</h2>
          <a href="#/status">Open diagnostics</a>
        </div>
        <div class="panel-body stack">
          <div class="row">${statusBadge(d.status)}<span>${esc(d.headline || "")}</span></div>
          <div class="grid-3">
            ${miniMetric("Generated", n(m.generated, 0))}
            ${miniMetric("Delivered", n(m.delivered, 0))}
            ${miniMetric("Last delivered", shortTime(m.last_delivered_at))}
          </div>
          <div class="muted">
            ${critical ? critical + " critical" : "no critical blockers"} ·
            ${warning ? warning + " warnings" : "no warnings"} ·
            last signal age ${esc(durationShort(m.last_signal_age_seconds))}
          </div>
        </div>
      </section>
    `;
  }

  async function pageStatus() {
    const data = await api("/admin/api/pipeline/status" + params({ minutes: sourceHealthMinutes() }));
    rememberRuntime(data);
    const m = data.metrics || {};
    view().innerHTML = `
      ${pageHead("Status", "Диагностика контура detector → Postgres → delivery policy → Telegram.")}
      <section class="panel">
        <div class="panel-head"><h2>Current State</h2>${statusBadge(data.status)}</div>
        <div class="panel-body stack">
          <div class="summary-text">${esc(data.headline || "")}</div>
          <div class="muted">${esc(data.incident_note || "")}</div>
          <div class="grid-3">
            ${miniMetric("Generated", n(m.generated, 0))}
            ${miniMetric("Delivered", n(m.delivered, 0))}
            ${miniMetric("Suppressed", n(m.suppressed, 0))}
            ${miniMetric("Delivery rate", pct(m.delivery_rate))}
            ${miniMetric("Last signal", shortTime(m.last_signal_at))}
            ${miniMetric("Last delivered", shortTime(m.last_delivered_at))}
          </div>
        </div>
      </section>
      <section class="panel">
        <div class="panel-head"><h2>Checks</h2><span class="muted">last ${esc(activePeriodShort())}</span></div>
        ${statusCheckTable(data.checks || [])}
      </section>
    `;
  }

  function statusCheckTable(rows) {
    return table(
      [
        { label: "Check" },
        { label: "Status" },
        { label: "Last" },
        { label: "Age" },
        { label: "Detail" },
      ],
      rows.map((r) => `
        <tr>
          <td><strong>${esc(r.label || r.id || "")}</strong><div class="muted">${esc(r.id || "")}</div></td>
          <td>${statusBadge(r.status)}</td>
          <td>${shortTime(r.last_at)}</td>
          <td>${esc(durationShort(r.age_seconds))}</td>
          <td class="clip">${esc(r.detail || "")}</td>
        </tr>
      `),
      "Нет проверок"
    );
  }

  function signalHeaders() {
    return [
      { label: "Time" },
      { label: "Ticker" },
      { label: "Type" },
      { label: "Delivery" },
      { label: "Quality" },
      { label: "Sev" },
      { label: "Feedback" },
      { label: "z", cls: "num" },
      { label: "Summary" },
    ];
  }

  function priorityHeaders() {
    return [
      { label: "Time" },
      { label: "Ticker" },
      { label: "Type" },
      { label: "Delivery" },
      { label: "Quality" },
      { label: "Feedback" },
      { label: "z", cls: "num" },
    ];
  }

  function priorityRow(row) {
    const p = row.payload || {};
    const status = row.delivery_status || p.delivery_status || "unknown";
    const reason = row.delivery_reason || p.delivery_reason || "unknown";
    return `
      <tr>
        <td class="mono">${shortTime(row.detected_at)}</td>
        <td><a href="#/signal?id=${encodeURIComponent(row.signal_id)}"><strong>${esc(row.ticker)}</strong></a><div class="muted">${esc(row.instrument_id)}</div></td>
        <td><span class="clip">${esc(row.signal_type)}</span></td>
        <td>${deliveryBadge(status)}<div class="muted clip">${esc(reason)}</div></td>
        <td>${qualityBadge(p.quality_score)}</td>
        <td>${feedbackControls(row)}</td>
        <td class="num">${n(row.z_score, 2)}</td>
      </tr>
    `;
  }

  function deliveryFunnel(t) {
    const total = Number(t.total || 0) || 1;
    return barList([
      ["delivered", Number(t.delivered || 0), total],
      ["suppressed", Number(t.suppressed || 0), total],
      ["unknown", Number(t.unknown || 0), total],
    ]);
  }

  function reasonBars(rows) {
    const filtered = rows.filter((r) => r.delivery_status !== "delivered").slice(0, 8);
    const max = Math.max(1, ...filtered.map((r) => Number(r.signal_count || 0)));
    return barList(filtered.map((r) => [r.delivery_reason, Number(r.signal_count || 0), max]));
  }

  function barList(rows) {
    if (!rows.length) return `<div class="empty">Нет данных</div>`;
    return `<div class="bar">${rows.map(([label, value, max]) => {
      const val = Number(value);
      const den = Number(max);
      const pctWidth = Number.isFinite(val) && Number.isFinite(den) && den > 0
        ? Math.max(2, Math.min(100, (val / den) * 100))
        : 0;
      return `
      <div class="bar-row">
        <div class="clip">${esc(label)}</div>
        <div class="bar-track"><div class="bar-fill" style="width:${pctWidth}%"></div></div>
        <div class="num">${Number.isFinite(val) ? n(val, 0) : "-"}</div>
      </div>
    `;
    }).join("")}</div>`;
  }

  function tickerTable(rows, limit) {
    const items = rows.slice(0, limit || 40);
    return table(
      [{ label: "Ticker" }, { label: "Total", cls: "num" }, { label: "Delivered", cls: "num" }, { label: "Rate", cls: "num" }],
      items.map((r) => {
        const total = Number(r.total || r.signal_count || 0);
        const delivered = Number(r.delivered || 0);
        return `<tr>
          <td><strong>${esc(r.ticker)}</strong><div class="muted">${shortTime(r.last_detected_at)}</div></td>
          <td class="num">${n(total, 0)}</td>
          <td class="num">${n(delivered, 0)}</td>
          <td class="num">${pct(total ? delivered / total : 0)}</td>
        </tr>`;
      }),
      "Нет тикеров"
    );
  }

  function sourceBadges(sources) {
    const list = Array.isArray(sources) ? sources : [];
    if (!list.length) return `<span class="muted">none</span>`;
    return list.map((name) => badge(name)).join(" ");
  }

  function sourceHealthBadges(sourceHealth) {
    const data = sourceHealth || {};
    const rows = Object.entries(data).filter(([, info]) => info && info.subscribed);
    if (!rows.length) return `<span class="muted">not subscribed</span>`;
    return rows.map(([name, info]) => {
      const status = info.status || "unknown";
      const cls = status === "ok" ? "b-high" :
        status === "stale" || status === "missing" ? "b-medium" :
        status === "not_subscribed" ? "b-unknown" : "b-low";
      const last = info.last_source_time ? shortTime(info.last_source_time) : status;
      return `${badge(name + ":" + status, cls)}<div class="muted clip">${esc(last)}</div>`;
    }).join("");
  }

  function unavailableSignalHint(rows) {
    const blocked = (Array.isArray(rows) ? rows : [])
      .filter((r) => !r.enabled)
      .slice(0, 3)
      .map((r) => (r.signal_type || "") + ":" + (r.reason || "blocked"));
    return blocked.length ? blocked.join(" / ") : "all configured signals possible";
  }

  function instrumentUniverseTable(rows) {
    return table(
      [
        { label: "Instrument" },
        { label: "Sources" },
        { label: "Freshness" },
        { label: "Blocked" },
        { label: "Signals", cls: "num" },
        { label: "Delivered", cls: "num" },
        { label: "Rate", cls: "num" },
        { label: "Avg q", cls: "num" },
        { label: "Last" },
      ],
      rows.map((r) => {
        const total = Number(r.total || 0);
        const delivered = Number(r.delivered || 0);
        return `<tr>
          <td><a href="#/instrument?id=${encodeURIComponent(r.instrument_id)}"><strong>${esc(r.ticker)}</strong></a><div class="muted">${esc(r.instrument_id)} / ${esc(r.alias || "")}</div></td>
          <td>${sourceBadges(r.sources)}<div class="muted">book ${esc((r.subscriptions || {}).order_book_depth || "off")}</div></td>
          <td>${sourceHealthBadges(r.source_health)}</td>
          <td class="clip">${esc(unavailableSignalHint(r.signal_availability))}</td>
          <td class="num">${n(total, 0)}</td>
          <td class="num">${n(delivered, 0)}</td>
          <td class="num">${pct(total ? delivered / total : 0)}</td>
          <td class="num">${r.avg_quality == null ? "-" : n(r.avg_quality, 1)}</td>
          <td>${shortTime(r.last_detected_at)}</td>
        </tr>`;
      }),
      "Нет инструментов в конфиге"
    );
  }

  async function pageSignals() {
    const q = {
      minutes: state.minutes,
      limit: 50,
      offset: state.offset,
      instrument_id: state.filters.instrument,
      signal_type: state.filters.type,
      delivery_status: state.filters.delivery,
      quality_min: state.filters.qmin,
      quality_max: state.filters.qmax,
      feedback: state.filters.feedback,
      severity: state.filters.severity,
    };
    const data = await api("/admin/api/signals" + params(q));
    rememberSignalRows(data.items || []);
    const exportUrl = "/admin/api/signals/export.csv" + params({
      ...q,
      offset: "",
      limit: "",
    });
    view().innerHTML = `
      ${pageHead("Signals", "Плотная таблица всех сохранённых сигналов.", `<button id="exportCsvBtn" type="button" data-url="${esc(exportUrl)}">Export CSV</button>`)}
      <section class="panel">
        ${filtersHtml()}
        ${table(signalHeaders(), (data.items || []).map(signalRow), "Нет сигналов под фильтрами")}
        <div class="pager">
          <button id="prevPage">Prev</button>
          <span class="mono">${Number(data.total || 0) === 0 ? "0-0 / 0" : `${n(state.offset + 1, 0)}-${n(Math.min(state.offset + 50, data.total || 0), 0)} / ${n(data.total, 0)}`}</span>
          <button id="nextPage">Next</button>
        </div>
      </section>
    `;
    bindFilters();
    bindQuickFeedback(() => pageSignals());
    const exportBtn = document.getElementById("exportCsvBtn");
    if (exportBtn) {
      exportBtn.onclick = async () => {
        exportBtn.disabled = true;
        try {
          const res = await fetch(exportBtn.dataset.url, {
            headers: { "X-Admin-Token": state.token },
          });
          if (!res.ok) {
            throw new Error(`Export failed: HTTP ${res.status}`);
          }
          const blob = await res.blob();
          const objUrl = URL.createObjectURL(blob);
          const a = document.createElement("a");
          a.href = objUrl;
          a.download = "signals_export.csv";
          document.body.appendChild(a);
          a.click();
          a.remove();
          URL.revokeObjectURL(objUrl);
        } catch (err) {
          showError(err);
        } finally {
          exportBtn.disabled = false;
        }
      };
    }
    document.getElementById("prevPage").onclick = () => {
      state.offset = Math.max(0, state.offset - 50);
      pageSignals().catch(showError);
    };
    document.getElementById("nextPage").onclick = () => {
      if (state.offset + 50 < Number(data.total || 0)) {
        state.offset += 50;
        pageSignals().catch(showError);
      }
    };
  }

  function filtersHtml() {
    return `
      <div class="filters">
        ${filterInput("instrument", "Instrument", "SBER_TQBR")}
        ${filterInput("type", "Signal type", "volume_spike")}
        <label>Delivery
          <select id="f_delivery">
            ${selectOption("", "any", state.filters.delivery)}
            ${selectOption("delivered", "delivered", state.filters.delivery)}
            ${selectOption("suppressed", "suppressed", state.filters.delivery)}
            ${selectOption("unknown", "unknown", state.filters.delivery)}
          </select>
        </label>
        ${filterInput("qmin", "Q min", "65")}
        ${filterInput("qmax", "Q max", "100")}
        <label>Feedback
          <select id="f_feedback">
            ${selectOption("", "any", state.filters.feedback)}
            ${selectOption("useful", "useful", state.filters.feedback)}
            ${selectOption("noise", "noise", state.filters.feedback)}
            ${selectOption("unsure", "unsure", state.filters.feedback)}
            ${selectOption("unlabeled", "unlabeled", state.filters.feedback)}
          </select>
        </label>
        <label>Severity
          <select id="f_severity">
            ${selectOption("", "any", state.filters.severity)}
            ${selectOption("1", "1", state.filters.severity)}
            ${selectOption("2", "2", state.filters.severity)}
            ${selectOption("3", "3", state.filters.severity)}
          </select>
        </label>
        <div class="row"><button id="applyFilters" class="primary">Apply</button><button id="clearFilters">Clear</button></div>
      </div>
    `;
  }

  function filterInput(id, label, ph) {
    return `<label>${esc(label)}<input id="f_${id}" value="${esc(state.filters[id])}" placeholder="${esc(ph)}" /></label>`;
  }

  function selectOption(value, label, current) {
    return `<option value="${esc(value)}" ${String(current) === String(value) ? "selected" : ""}>${esc(label)}</option>`;
  }

  function bindFilters() {
    document.getElementById("applyFilters").onclick = () => {
      Object.keys(state.filters).forEach((k) => {
        state.filters[k] = document.getElementById("f_" + k).value.trim();
      });
      state.offset = 0;
      pageSignals().catch(showError);
    };
    document.getElementById("clearFilters").onclick = () => {
      Object.keys(state.filters).forEach((k) => { state.filters[k] = ""; });
      state.offset = 0;
      pageSignals().catch(showError);
    };
  }

  async function pageDelivery() {
    const [overview, reasons, settings, simulation, rolloutSimulation] = await Promise.all([
      api("/admin/api/delivery/overview" + params({ minutes: state.minutes })),
      api("/admin/api/delivery/reasons" + params({ minutes: state.minutes })),
      api("/admin/api/settings"),
      api("/admin/api/delivery/simulation", {
        method: "POST",
        headers: { "Content-Type": "application/json" },
        body: JSON.stringify({ preset: "conservative", minutes: Number(state.minutes || 0), limit: 200 }),
      }),
      api("/admin/api/delivery/simulation", {
        method: "POST",
        headers: { "Content-Type": "application/json" },
        body: JSON.stringify({ preset: "admin_only_rollout", minutes: Number(state.minutes || 0), limit: 200 }),
      }),
    ]);
    rememberRuntime(settings);
    const t = overview.totals || {};
    view().innerHTML = `
      ${pageHead("Delivery", "Что ушло наружу, что подавлено и почему.")}
      ${metrics([
        { label: "Delivery rate", value: pct(t.delivery_rate), hint: n(t.delivered, 0) + " delivered" },
        { label: "Suppressed", value: n(t.suppressed, 0), hint: "stored, not sent" },
        { label: "Unknown", value: n(t.unknown, 0), hint: "old rows" },
        { label: "Total", value: n(t.total, 0), hint: activePeriodShort() },
      ])}
      ${signalCatalogPanel(settings.signals)}
      <div class="grid-2">
        <section class="panel">
          <div class="panel-head"><h2>Per Type</h2></div>
          ${deliveryTypeTable(overview.by_type || [])}
        </section>
        <section class="panel">
          <div class="panel-head"><h2>Reasons</h2></div>
          ${deliveryReasonTable(reasons.items || [])}
        </section>
      </div>
      <section class="panel">
        <div class="panel-head"><h2>Dry-run Simulation</h2><span class="muted">conservative preset, no Telegram impact</span></div>
        ${deliverySimulationPanel(simulation, "Conservative gate")}
        ${deliverySimulationPanel(rolloutSimulation, "Admin-only rollout")}
      </section>
      <section class="panel">
        <div class="panel-head"><h2>Recent Delivered</h2></div>
        ${table(signalHeaders(), (overview.recent_delivered || []).map(signalRow), "Нет delivered сигналов")}
      </section>
    `;
  }

  function deliveryTypeTable(rows) {
    return table(
      [
        { label: "Type" },
        { label: "Total", cls: "num" },
        { label: "Delivered", cls: "num" },
        { label: "Suppressed", cls: "num" },
        { label: "Rate", cls: "num" },
        { label: "Avg q", cls: "num" },
      ],
      rows.map((r) => {
        const total = Number(r.total || 0);
        const delivered = Number(r.delivered || 0);
        return `<tr>
          <td class="clip">${esc(r.signal_type)}</td>
          <td class="num">${n(total, 0)}</td>
          <td class="num">${n(delivered, 0)}</td>
          <td class="num">${n(r.suppressed, 0)}</td>
          <td class="num">${pct(total ? delivered / total : 0)}</td>
          <td class="num">${n(r.avg_quality, 1)}</td>
        </tr>`;
      }),
      "Нет delivery статистики"
    );
  }

  function deliverySimulationPanel(data, title) {
    const rows = data || {};
    const changed = (rows.changed_sample || []).slice(0, 10).map((r) => `<tr>
      <td><strong>${esc(r.ticker)}</strong><div class="muted">${esc(r.instrument_id)}</div></td>
      <td class="clip">${esc(r.signal_type)}</td>
      <td>${deliveryBadge(r.current_delivery_status)}</td>
      <td>${deliveryBadge(r.simulated_delivery_status)}<div class="muted clip">${esc(r.simulated_delivery_reason)}</div></td>
      <td>${badge(r.simulated_delivery_channel || "admin_only")}</td>
    </tr>`);
    return `
      <div class="panel-head"><h3>${esc(title || "Simulation")}</h3><span class="muted">${esc(rows.preset || "current")}</span></div>
      ${metrics([
        { label: "Sampled", value: n(rows.sampled, 0), hint: "stored rows" },
        { label: "Changed", value: n(rows.changed_count, 0), hint: "status delta" },
        { label: "Preset", value: esc(rows.preset || "current"), hint: "dry-run" },
        { label: "Window", value: esc(rows.minutes === 0 ? "all" : String(rows.minutes || state.minutes)), hint: "minutes" },
      ])}
      ${table(
        [
          { label: "Ticker" },
          { label: "Type" },
          { label: "Current" },
          { label: "Simulated" },
          { label: "Channel" },
        ],
        changed,
        "No status changes in the sampled set"
      )}
      <div class="grid-2">
        <section class="mini-panel">
          <h3>By Status</h3>
          ${barList((rows.by_status || []).map((r) => [r.key, r.count, Math.max(1, rows.sampled || 1)]))}
        </section>
        <section class="mini-panel">
          <h3>By Channel</h3>
          ${barList((rows.by_channel || []).map((r) => [r.key, r.count, Math.max(1, rows.sampled || 1)]))}
        </section>
      </div>
    `;
  }

  function deliveryReasonTable(rows) {
    return table(
      [
        { label: "Reason" },
        { label: "Status" },
        { label: "Type" },
        { label: "Count", cls: "num" },
        { label: "Avg q", cls: "num" },
      ],
      rows.map((r) => `<tr>
        <td class="clip">${esc(r.delivery_reason)}</td>
        <td>${deliveryBadge(r.delivery_status)}</td>
        <td class="clip">${esc(r.signal_type)}</td>
        <td class="num">${n(r.signal_count, 0)}</td>
        <td class="num">${n(r.avg_quality, 1)}</td>
      </tr>`),
      "Нет причин"
    );
  }

  function signalCatalogPanel(signals) {
    const all = (signals && signals.types) || [];
    const enabled = all.filter((r) => r.enabled);
    const source = signals && signals.source_coverage ? signals.source_coverage : {};
    const sourceHint = [
      `trade ${n(source.trade, 0)}`,
      `last ${n(source.last_price, 0)}`,
      `book ${n(source.orderbook, 0)}`,
      `info ${n(source.trading_status, 0)}`,
    ].join(" / ");
    return `<section class="panel">
      <div class="panel-head">
        <h2>Configured Detector Types</h2>
        <span class="muted">${n(enabled.length, 0)} active / ${n(all.length, 0)} known / ${esc(sourceHint)}</span>
      </div>
      ${signalCatalogTable(all)}
    </section>`;
  }

  function signalCatalogTable(rows) {
    const sorted = (rows || []).slice().sort((a, b) => {
      if (a.enabled !== b.enabled) return a.enabled ? -1 : 1;
      return String(a.signal_type || "").localeCompare(String(b.signal_type || ""));
    });
    return table(
      [
        { label: "Type" },
        { label: "State" },
        { label: "Source", cls: "num" },
        { label: "Config" },
        { label: "Delivery rule" },
      ],
      sorted.map((r) => {
        const cls = r.enabled ? "b-high" : r.reason === "source_not_subscribed" ? "b-medium" : "b-unknown";
        const state = r.enabled ? "active" : (r.reason || "disabled");
        return `<tr>
          <td class="clip">${esc(r.signal_type)}</td>
          <td>${badge(state, cls)}<div class="muted clip">${esc(r.scope || "")}</div></td>
          <td class="num">${n(r.source_coverage, 0)}<div class="muted clip">${esc(r.source || "")}</div></td>
          <td class="clip">${esc(r.config || "")}</td>
          <td class="clip">${esc(r.delivery_rule || "")}</td>
        </tr>`;
      }),
      "Нет каталога типов сигналов"
    );
  }

  async function pageCalibration() {
    const [data, settings] = await Promise.all([
      api("/admin/api/calibration" + params({ minutes: state.minutes })),
      api("/admin/api/settings"),
    ]);
    rememberRuntime(settings);
    const rows = data.items || [];
    view().innerHTML = `
      ${pageHead("Calibration", "Матрица качества, доставки и ручной разметки.")}
      ${signalCatalogPanel(settings.signals)}
      <section class="panel">
        <div class="panel-head"><h2>Signal Type Matrix</h2></div>
        ${calibrationTable(rows)}
      </section>
    `;
  }

  function calibrationTable(rows) {
    return table(
      [
        { label: "Type" },
        { label: "Tier" },
        { label: "Delivery" },
        { label: "Feedback" },
        { label: "Count", cls: "num" },
        { label: "Avg q", cls: "num" },
      ],
      rows.map((r) => `<tr>
        <td class="clip">${esc(r.signal_type)}</td>
        <td>${badge(r.quality_tier, r.quality_tier === "high" ? "b-high" : r.quality_tier === "medium" ? "b-medium" : "b-low")}</td>
        <td>${deliveryBadge(r.delivery_status)}</td>
        <td>${badge(r.feedback || "none")}</td>
        <td class="num">${n(r.signal_count, 0)}</td>
        <td class="num">${n(r.avg_quality, 1)}</td>
      </tr>`),
      "Нет данных для калибровки"
    );
  }

  async function pageFeedback() {
    const data = await api("/admin/api/feedback/overview" + params({ minutes: state.minutes }));
    const s = feedbackSummary(data);
    view().innerHTML = `
      ${pageHead("Feedback Quality", "Разметка useful/noise/unsure: где delivered-сигналы шумят, а suppressed могли быть полезными.")}
      ${metrics([
        { label: "Signals", value: n(s.total, 0), hint: activePeriodShort() },
        { label: "Labeled", value: n(s.labeled, 0), hint: pct(s.coverage_rate) },
        { label: "Useful", value: n(feedbackTotal(data.totals, "useful"), 0), hint: "manual" },
        { label: "Noise", value: n(feedbackTotal(data.totals, "noise"), 0), hint: "manual" },
      ])}
      <div class="grid-2">
        <section class="panel">
          <div class="panel-head"><h2>By Type</h2></div>
          ${feedbackByTypeTable(data.by_type || [])}
        </section>
        <section class="panel">
          <div class="panel-head"><h2>By Ticker</h2></div>
          ${feedbackByTickerTable(data.by_ticker || [])}
        </section>
      </div>
      <div class="grid-2">
        <section class="panel">
          <div class="panel-head"><h2>Delivered Marked Noise</h2></div>
          ${feedbackReasonTable(data.noise_delivered || [])}
        </section>
        <section class="panel">
          <div class="panel-head"><h2>Suppressed Marked Useful</h2></div>
          ${feedbackReasonTable(data.useful_suppressed || [])}
        </section>
      </div>
    `;
  }

  function feedbackSummary(data) {
    const raw = data && data.summary ? data.summary : {};
    const totals = feedbackRows(data && data.totals);
    const totalFromRows = totals.reduce((acc, r) => acc + finiteNumber(r.signal_count, 0), 0);
    const labeledFromRows = totals
      .filter((r) => (r.feedback || "none") !== "none")
      .reduce((acc, r) => acc + finiteNumber(r.signal_count, 0), 0);
    const total = finiteNumber(raw.total ?? raw.total_signals, totalFromRows);
    const labeled = finiteNumber(raw.labeled ?? raw.labeled_count, labeledFromRows);
    const coverage = total > 0 ? labeled / total : 0;
    return {
      total,
      labeled,
      coverage_rate: finiteNumber(raw.coverage_rate, coverage),
    };
  }

  function feedbackRows(rows) {
    if (Array.isArray(rows)) return rows;
    if (rows && typeof rows === "object") {
      return Object.entries(rows).map(([feedback, signal_count]) => ({
        feedback,
        signal_count,
      }));
    }
    return [];
  }

  function feedbackTotal(rows, label) {
    return feedbackRows(rows)
      .filter((r) => r.feedback === label)
      .reduce((acc, r) => acc + finiteNumber(r.signal_count, 0), 0);
  }

  function feedbackByTypeTable(rows) {
    return table(
      [
        { label: "Type" },
        { label: "Delivery" },
        { label: "Feedback" },
        { label: "Count", cls: "num" },
        { label: "Avg q", cls: "num" },
      ],
      rows.map((r) => `<tr>
        <td class="clip">${esc(r.signal_type)}</td>
        <td>${deliveryBadge(r.delivery_status)}</td>
        <td>${badge(r.feedback || "none")}</td>
        <td class="num">${n(r.signal_count, 0)}</td>
        <td class="num">${n(r.avg_quality, 1)}</td>
      </tr>`),
      "Пока нет feedback-разметки"
    );
  }

  function feedbackByTickerTable(rows) {
    return table(
      [
        { label: "Ticker" },
        { label: "Delivery" },
        { label: "Feedback" },
        { label: "Count", cls: "num" },
        { label: "Avg q", cls: "num" },
      ],
      rows.slice(0, 80).map((r) => `<tr>
        <td><strong>${esc(r.ticker)}</strong><div class="muted">${esc(r.instrument_id)}</div></td>
        <td>${deliveryBadge(r.delivery_status)}</td>
        <td>${badge(r.feedback || "none")}</td>
        <td class="num">${n(r.signal_count, 0)}</td>
        <td class="num">${n(r.avg_quality, 1)}</td>
      </tr>`),
      "Нет feedback по тикерам"
    );
  }

  function feedbackReasonTable(rows) {
    return table(
      [
        { label: "Type" },
        { label: "Reason" },
        { label: "Count", cls: "num" },
        { label: "Avg q", cls: "num" },
      ],
      rows.map((r) => `<tr>
        <td class="clip">${esc(r.signal_type)}</td>
        <td class="clip">${esc(r.delivery_reason)}</td>
        <td class="num">${n(r.signal_count, 0)}</td>
        <td class="num">${n(r.avg_quality, 1)}</td>
      </tr>`),
      "Нет таких меток"
    );
  }

  async function pageInstruments() {
    const [data, sourceHealth] = await Promise.all([
      api("/admin/api/instruments" + params({ minutes: state.minutes })),
      api("/admin/api/source-health" + params({ minutes: sourceHealthMinutes() })),
    ]);
    const healthById = {};
    (sourceHealth.items || []).forEach((row) => { healthById[row.instrument_id] = row; });
    const items = (data.items || []).map((row) => ({
      ...row,
      source_health: (healthById[row.instrument_id] || {}).source_health || {},
      signal_availability: (healthById[row.instrument_id] || {}).signal_availability || [],
    }));
    const totals = items.reduce((acc, row) => {
      acc.signals += Number(row.total || 0);
      acc.delivered += Number(row.delivered || 0);
      return acc;
    }, { signals: 0, delivered: 0 });
    const coverage = data.source_coverage || {};
    view().innerHTML = `
      ${pageHead("Instruments", "Тикеры с частотой сигналов, качеством и delivery rate.")}
      ${metrics([
        { label: "Configured", value: n(data.count, 0), hint: "instruments.yaml" },
        { label: "With signals", value: n(data.active_count, 0), hint: activePeriodShort() },
        { label: "Signals", value: n(totals.signals, 0), hint: "stored" },
        { label: "Delivered", value: n(totals.delivered, 0), hint: pct(totals.signals ? totals.delivered / totals.signals : 0) },
        { label: "Orderbook", value: n(coverage.orderbook, 0), hint: "L2 subscriptions" },
        { label: "Raw source", value: esc(sourceHealth.status || "unknown"), hint: n(sourceHealth.ok_source_count, 0) + " fresh" },
      ])}
      <section class="panel">
        <div class="panel-head"><h2>Configured Instruments</h2><span class="muted">Rows with 0 signals are still monitored</span></div>
        ${instrumentUniverseTable(items)}
      </section>
    `;
  }

  async function pageInstrument(id) {
    if (!id) {
      view().innerHTML = `${pageHead("Instrument", "")}<div class="empty">instrument_id missing</div>`;
      return;
    }
    const data = await api("/admin/api/instrument-insights/" + encodeURIComponent(id));
    const inst = data.instrument || {};
    view().innerHTML = instrumentInsightHtml(data, inst);
  }

  function instrumentInsightHtml(data, inst) {
    if (data.status !== "ok") {
      return `
        ${pageHead(inst.ticker || "Instrument", inst.instrument_id || "", `<a href="#/instruments">Back to instruments</a>`)}
        <div class="empty">${esc(data.message_ru || data.reason_code || "Статистика инструмента недоступна")}</div>
      `;
    }
    const volume = data.volume || {};
    const today = volume.today || {};
    const previous = volume.previous_same_time || {};
    const flow = data.aggressive_flow || {};
    const book = data.orderbook || {};
    const hidden = data.hidden_liquidity || {};
    const turnoverDelta = ratioDelta(volume.turnover_ratio_today_to_previous);
    const quantityDelta = ratioDelta(volume.quantity_ratio_today_to_previous);
    return `
      ${pageHead(
        (inst.ticker || data.instrument_id) + " / Market card",
        "Объёмы, поток сделок, стакан и эвристики скрытой ликвидности",
        `<a href="#/instruments">Back to instruments</a>`
      )}
      ${metrics([
        { label: "Turnover today", value: n(today.turnover_raw, 0), hint: `vs yesterday ${signedPct(turnoverDelta)}` },
        { label: "Lots today", value: n(today.quantity_lots, 0), hint: `vs yesterday ${signedPct(quantityDelta)}` },
        { label: "Trades", value: n(today.trade_count, 0), hint: `yesterday ${n(previous.trade_count, 0)}` },
        { label: "Spread", value: book.spread_bps == null ? "-" : n(book.spread_bps, 2) + " bps", hint: shortTime(book.last_orderbook_at) },
      ])}
      <div class="grid-2">
        <section class="panel">
          <div class="panel-head"><h2>Сегодня к текущему моменту</h2><span class="muted">${esc(data.windows && data.windows.today_start_moscow || "")}</span></div>
          ${instrumentVolumeTable(today, previous, volume)}
        </section>
        <section class="panel">
          <div class="panel-head"><h2>Агрессивный поток</h2></div>
          <div class="panel-body stack">
            ${sideShare("Покупки", flow.buy_share, "b-high")}
            ${sideShare("Продажи", flow.sell_share, "b-low")}
            <div class="grid-3">
              ${miniMetric("Buy lots", n(flow.buy_lots, 0))}
              ${miniMetric("Sell lots", n(flow.sell_lots, 0))}
              ${miniMetric("Net lots", n(flow.net_lots, 0))}
            </div>
          </div>
        </section>
      </div>
      <div class="grid-2">
        <section class="panel">
          <div class="panel-head"><h2>Стакан</h2><span class="muted">последний снимок</span></div>
          <div class="panel-body stack">
            <div class="grid-3">
              ${miniMetric("Best bid", n(book.best_bid, 4))}
              ${miniMetric("Best ask", n(book.best_ask, 4))}
              ${miniMetric("Mid", n(book.mid_price, 4))}
              ${miniMetric("Bid top-5", n(book.bid_qty_top5, 0))}
              ${miniMetric("Ask top-5", n(book.ask_qty_top5, 0))}
              ${miniMetric("Depth top-5", n(book.visible_depth_top5, 0))}
            </div>
            ${sideShare("Дисбаланс bid/ask", imbalanceToShare(book.imbalance_ratio), "b-medium")}
            <div class="muted">Дисбаланс: ${n(book.imbalance_ratio, 3)}; wall ratio: ${n(book.wall_ratio, 2)}</div>
          </div>
        </section>
        <section class="panel">
          <div class="panel-head"><h2>Скрытая ликвидность</h2><span class="muted">эвристика</span></div>
          <div class="panel-body stack">
            ${miniMetric("Iceberg score", n(hidden.possible_iceberg_score, 0) + " / 100")}
            <div class="grid-3">
              ${miniMetric("Repeated prices", n(hidden.repeated_price_levels, 0))}
              ${miniMetric("Max prints", n(hidden.max_same_price_prints, 0))}
              ${miniMetric("Max lots", n(hidden.max_same_price_lots, 0))}
            </div>
            ${reasonList(hidden.reasons || [])}
          </div>
        </section>
      </div>
    `;
  }

  function ratioDelta(ratio) {
    const num = finiteNumberOrNull(ratio);
    return num == null ? null : num - 1;
  }

  function instrumentVolumeTable(today, previous, volume) {
    return table(
      [
        { label: "Metric" },
        { label: "Today", cls: "num" },
        { label: "Yesterday same time", cls: "num" },
        { label: "Ratio", cls: "num" },
      ],
      [
        ["Turnover", today.turnover_raw, previous.turnover_raw, volume.turnover_ratio_today_to_previous],
        ["Lots", today.quantity_lots, previous.quantity_lots, volume.quantity_ratio_today_to_previous],
        ["Trades", today.trade_count, previous.trade_count, ratio(today.trade_count, previous.trade_count)],
        ["Avg price", today.avg_trade_price, previous.avg_trade_price, ratio(today.avg_trade_price, previous.avg_trade_price)],
      ].map((row) => `<tr>
        <td>${esc(row[0])}</td>
        <td class="num">${n(row[1], row[0] === "Avg price" ? 4 : 0)}</td>
        <td class="num">${n(row[2], row[0] === "Avg price" ? 4 : 0)}</td>
        <td class="num">${row[3] == null ? "-" : n(row[3], 2) + "x"}</td>
      </tr>`),
      "Нет сделок за выбранное окно"
    );
  }

  function ratio(a, b) {
    const x = finiteNumberOrNull(a);
    const y = finiteNumberOrNull(b);
    return x == null || y == null || y === 0 ? null : x / y;
  }

  function sideShare(label, share, cls) {
    const value = finiteNumber(share, 0);
    const width = Math.max(0, Math.min(100, value * 100));
    return `<div class="bar-row">
      <span>${esc(label)}</span>
      <div class="bar-track"><div class="bar-fill" style="width:${width}%"></div></div>
      <span class="num">${pct(value)}</span>
    </div>`;
  }

  function imbalanceToShare(value) {
    const num = finiteNumberOrNull(value);
    return num == null ? null : (num + 1) / 2;
  }

  function reasonList(rows) {
    const items = Array.isArray(rows) ? rows : [];
    if (!items.length) return `<div class="empty">Признаков скрытой ликвидности по текущему окну не найдено.</div>`;
    return `<ul class="compact-list">${items.map((item) => `<li>${esc(item)}</li>`).join("")}</ul>`;
  }

  async function pageAccuracy() {
    try {
      const data = await api("/admin/api/accuracy");
      const summary = data.summary || {};
      view().innerHTML = accuracyHtml(data, summary);
      return;
      view().innerHTML = `
        ${pageHead("Accuracy", "Офлайн JSON из duckdb_label_signals.")}
        <section class="panel"><div class="panel-body"><pre class="json">${esc(JSON.stringify(data, null, 2))}</pre></div></section>
      `;
    } catch (err) {
      view().innerHTML = `
        ${pageHead("Accuracy", "Офлайн JSON из duckdb_label_signals.")}
        <div class="empty">${esc(err.message)}</div>
      `;
    }
  }

  function accuracyHtml(data, summary) {
    return `
      ${pageHead("Accuracy", "Offline DuckDB accuracy report from signal_accuracy.json.")}
      ${data.status === "missing" ? `<div class="empty">Accuracy JSON is not built yet: ${esc(data.path || "")}</div>` : ""}
      <section class="panel">
        <div class="panel-head"><h2>Forward Horizons</h2></div>
        ${accuracyHorizonTable(summary.horizons || [])}
      </section>
      <div class="grid-2">
        <section class="panel">
          <div class="panel-head"><h2>By Type</h2></div>
          ${accuracyMetricTable(summary.by_type || [], "signal_type")}
        </section>
        <section class="panel">
          <div class="panel-head"><h2>By Quality Tier</h2></div>
          ${accuracyMetricTable(summary.by_quality_tier || [], "quality_tier")}
        </section>
      </div>
      <div class="grid-2">
        <section class="panel">
          <div class="panel-head"><h2>Delivered vs Suppressed</h2></div>
          ${accuracyMetricTable(summary.by_delivery_status || [], "delivery_status")}
        </section>
        <section class="panel">
          <div class="panel-head"><h2>Noisiest Tickers</h2></div>
          ${accuracyMetricTable((summary.by_ticker || []).slice(0, 80), "ticker")}
        </section>
      </div>
      <section class="panel">
        <div class="panel-head"><h2>Raw JSON</h2></div>
        <div class="panel-body"><pre class="json">${esc(JSON.stringify(data.raw || {}, null, 2))}</pre></div>
      </section>
    `;
  }

  function accuracyHorizonTable(rows) {
    return table(
      [
        { label: "Horizon" },
        { label: "Hit-rate", cls: "num" },
        { label: "Hits", cls: "num" },
        { label: "Misses", cls: "num" },
        { label: "Decided", cls: "num" },
      ],
      rows.map((r) => `<tr>
        <td>${esc(r.horizon)}m</td>
        <td class="num">${r.directional_hit_rate == null ? "-" : pct(r.directional_hit_rate)}</td>
        <td class="num">${n(r.directional_hits, 0)}</td>
        <td class="num">${n(r.directional_misses, 0)}</td>
        <td class="num">${n(r.directional_decided, 0)}</td>
      </tr>`),
      "No accuracy horizons yet"
    );
  }

  function accuracyMetricTable(rows, key) {
    return table(
      [
        { label: key },
        { label: "H" },
        { label: "Count", cls: "num" },
        { label: "Hit-rate", cls: "num" },
        { label: "Median move", cls: "num" },
      ],
      rows.map((r) => `<tr>
        <td class="clip">${esc(r[key] || "unknown")}</td>
        <td>${esc(r.horizon || "")}</td>
        <td class="num">${n(r.signal_count, 0)}</td>
        <td class="num">${r.directional_hit_rate == null ? "-" : pct(r.directional_hit_rate)}</td>
        <td class="num">${r.median_forward_return_pct == null ? "-" : n(r.median_forward_return_pct, 3) + "%"}</td>
      </tr>`),
      "No grouped accuracy data"
    );
  }

  async function pageSettings() {
    const data = await api("/admin/api/settings");
    rememberRuntime(data);
    view().innerHTML = `
      ${pageHead("Settings", "Read-only runtime configuration.")}
      <div class="grid-3">
        ${settingsPanel("Delivery", data.delivery)}
        ${settingsPanel("Signals", data.signals)}
        ${settingsPanel("Paths", data.paths)}
        ${settingsPanel("Kafka", data.kafka)}
      </div>
    `;
  }

  function settingsPanel(title, obj) {
    return `<section class="panel">
      <div class="panel-head"><h2>${esc(title)}</h2></div>
      <div class="panel-body"><pre class="json">${esc(JSON.stringify(obj || {}, null, 2))}</pre></div>
    </section>`;
  }

  async function pageSignal(id) {
    if (!id) {
      view().innerHTML = `${pageHead("Signal", "")}<div class="empty">signal_id missing</div>`;
      return;
    }
    const row = await api("/admin/api/signal/" + encodeURIComponent(id));
    const p = row.payload || {};
    view().innerHTML = `
      ${pageHead(row.ticker + " / " + row.signal_type, row.instrument_id, `<a href="#/signals">Back to table</a>`)}
      <div class="detail-grid">
        <section class="panel">
          <div class="panel-head"><h2>Signal</h2><div class="row">${deliveryBadge(row.delivery_status || p.delivery_status)} ${qualityBadge(p.quality_score)} ${severityBadge(row.severity)}</div></div>
          <div class="panel-body stack">
            <div class="summary-text">${esc(row.summary)}</div>
            ${interpretationFacts(p)}
            <div class="grid-3">
              ${miniMetric("Detected", shortTime(row.detected_at))}
              ${miniMetric("z-score", n(row.z_score, 2))}
              ${miniMetric("Metric", n(row.metric_value, 4))}
            </div>
            <div class="row">
              ${safeHttpUrl(p.terminal_url) ? `<a class="badge" href="${esc(safeHttpUrl(p.terminal_url))}" target="_blank" rel="noopener noreferrer">Terminal</a>` : ""}
              ${safeHttpUrl(p.instrument_page_url) ? `<a class="badge" href="${esc(safeHttpUrl(p.instrument_page_url))}" target="_blank" rel="noopener noreferrer">Instrument</a>` : ""}
            </div>
          </div>
        </section>
        <section class="panel">
          <div class="panel-head"><h2>Delivery Decision</h2></div>
          <div class="panel-body stack">
            ${decisionLine("Status", row.delivery_status || p.delivery_status || "unknown")}
            ${decisionLine("Reason", row.delivery_reason || p.delivery_reason || "unknown")}
            ${decisionLine("Rule", p.delivery_rule || "unknown")}
            ${decisionLine("Policy", p.delivery_policy_version || "unknown")}
            ${decisionLine("Priority", p.delivery_priority || "unknown")}
            ${decisionLine("Channel", p.delivery_channel || "unknown")}
            ${decisionLine("Explanation", p.delivery_explanation_ru || "unknown")}
            ${decisionLine("Delivered at", p.delivered_at || "-")}
          </div>
        </section>
      </div>
      <div class="detail-grid">
        <section class="panel">
          <div class="panel-head"><h2>Payload</h2></div>
          <div class="panel-body"><pre class="json">${esc(JSON.stringify(p, null, 2))}</pre></div>
        </section>
        <section class="panel">
          <div class="panel-head"><h2>Feedback</h2></div>
          <div class="panel-body stack">
            <select id="fbLabel">
              ${selectOption("useful", "useful", row.admin_feedback_label || "")}
              ${selectOption("noise", "noise", row.admin_feedback_label || "")}
              ${selectOption("unsure", "unsure", row.admin_feedback_label || "")}
            </select>
            <textarea id="fbNote" placeholder="note">${esc(row.admin_feedback_note || "")}</textarea>
            <button id="saveFeedback" class="primary">Save feedback</button>
            <div class="muted">${row.admin_feedback_at ? "updated " + shortTime(row.admin_feedback_at) : "no feedback yet"}</div>
          </div>
        </section>
      </div>
    `;
    const saveBtn = document.getElementById("saveFeedback");
    saveBtn.onclick = async () => {
      saveBtn.disabled = true;
      try {
        await api("/admin/api/feedback", {
          method: "POST",
          headers: { "Content-Type": "application/json" },
          body: JSON.stringify({
            signal_id: row.signal_id,
            label: document.getElementById("fbLabel").value,
            note: document.getElementById("fbNote").value,
          }),
        });
        await pageSignal(id);
      } catch (err) {
        showError(err);
      } finally {
        saveBtn.disabled = false;
      }
    };
  }

  function miniMetric(label, value, hint) {
    return `<div class="metric"><div class="label">${esc(label)}</div><div class="value">${esc(value)}</div>${hint ? `<div class="hint">${esc(hint)}</div>` : ""}</div>`;
  }

  function fmtFixed(value, digits, suffix) {
    const num = finiteNumberOrNull(value);
    if (num == null) return "-";
    const d = digits == null ? 2 : digits;
    const rounded = Math.abs(num) < Math.pow(10, -(d + 1)) * 5 ? 0 : num;
    return rounded.toFixed(d) + (suffix || "");
  }

  function fmtSignedFixed(value, digits, suffix) {
    const num = finiteNumberOrNull(value);
    if (num == null) return "-";
    const d = digits == null ? 2 : digits;
    if (Math.abs(num) < Math.pow(10, -(d + 1)) * 5) return (0).toFixed(d) + (suffix || "");
    return (num > 0 ? "+" : "") + num.toFixed(d) + (suffix || "");
  }

  function fmtLlmBudget(budget) {
    if (!budget) return "-";
    const used = finiteNumberOrNull(budget.total_used != null ? budget.total_used : budget.total_tokens);
    const limit = finiteNumberOrNull(budget.daily_limit);
    const pctVal = finiteNumberOrNull(budget.utilization_pct);
    if (used == null && limit == null) return "-";
    if (limit == null) return `${n(used, 0)}`;
    const pctText = pctVal != null ? ` (${fmtFixed(pctVal, 1)}%)` : "";
    return `${n(used, 0)}/${n(limit, 0)}${pctText}`;
  }

  function wrapTable(innerHtml) {
    return `<div class="table-wrap">${innerHtml}</div>`;
  }

  function showLoading(label) {
    view().innerHTML = `<div class="empty">Загрузка данных${label ? ": " + esc(label) : ""}…</div>`;
  }

  function decisionLine(label, value) {
    return `<div class="split"><span class="muted">${esc(label)}</span><code>${esc(value)}</code></div>`;
  }

  function showError(err) {
    view().innerHTML = `<div class="error">${esc(err.message || err)}</div>`;
  }

  async function pageRadar() {
    showLoading("Компас рынка");
    const data = await api("/admin/api/radar");
    const r = data.regime;
    const quotes = data.global_quotes || [];
    const news = data.news || [];
    const speedRowsAll = Array.isArray(data.news_speed_leaderboard) ? data.news_speed_leaderboard : [];
    const speedShown = speedRowsAll.slice(0, 20);
    const budget = data.llm_budget;
    const feeds = data.feed_health || {};
    const lat = data.delivery_latency_24h || {};
    const transportFailed = lat.failed_transport_24h != null ? lat.failed_transport_24h : lat.failed_24h;
    const latHint = lat.delivered_24h != null
      ? `Доставлено: ${n(lat.delivered_24h, 0)} · Ошибок: ${n(transportFailed || 0, 0)}${lat.policy_suppressed_24h ? ` · Политика: ${n(lat.policy_suppressed_24h, 0)}` : ""}`
      : "";
    const marketSummary = r && (r.imoex_change_pct != null || r.rub_change_pct != null)
      ? `${fmtSignedFixed(r.imoex_change_pct, 2, "%")} / ${fmtSignedFixed(r.rub_change_pct, 2, "%")}`
      : "-";
    const spreadHint = r && r.avg_spread_bps != null ? `Спред ср.: ${fmtFixed(r.avg_spread_bps, 2, " б.п.")}` : "";
    const quoteRows = quotes.map((q) => `
      <tr>
        <td><b>${esc(q.label_ru || q.symbol)}</b></td>
        <td><code>${esc(q.symbol)}</code></td>
        <td>${n(q.price, finiteNumber(q.price, 0) >= 1 ? 2 : 4)}</td>
        <td>${q.change_pct == null ? "-" : esc(fmtSignedFixed(q.change_pct, 2, "%"))}</td>
      </tr>`).join("");
    const newsRows = news.map((c) => `
      <tr>
        <td>${esc(c.category)}</td>
        <td><b>${esc(c.impact_score)}</b></td>
        <td>${esc(c.title)}</td>
        <td><code>${esc((c.tickers || []).join(", "))}</code></td>
        <td>${esc((c.sources || []).join(", "))}</td>
      </tr>`).join("");
    const speedTitle = speedRowsAll.length > speedShown.length
      ? `Рейтинг скорости источников (топ-${speedShown.length} из ${speedRowsAll.length})`
      : (speedShown.length === 20 ? "Рейтинг скорости источников (топ-20)" : "Рейтинг скорости источников");
    const speedTableHtml = speedShown.length
      ? `<section class="panel">
          <div class="panel-head"><h2>${esc(speedTitle)}</h2></div>
          <div class="panel-body">${wrapTable(`<table><thead><tr><th>Источник</th><th class="num">Побед</th><th class="num">Дуэлей</th><th class="num">Соло</th><th class="num">Ср. лаг</th><th class="num">% первенства</th></tr></thead><tbody>${speedShown.map((sr) => `<tr><td>${esc(sr.source)}</td><td class="num">${n(sr.wins, 0)}</td><td class="num">${n(sr.duels, 0)}</td><td class="num">${n(sr.solo_first, 0)}</td><td class="num">${esc(fmtFixed(sr.avg_lag_sec, 1, "с"))}</td><td class="num"><b>${esc(fmtFixed(sr.win_rate_pct, 1, "%"))}</b></td></tr>`).join("")}</tbody></table>`)}</div>
        </section>`
      : "";
    view().innerHTML = `
      <div class="grid metrics">
        ${miniMetric("Режим акций", r ? r.equity_regime : "-")}
        ${miniMetric("Фаза MOEX", r ? r.session_phase : "-")}
        ${miniMetric("Валюта", r ? r.fx_contour_regime : "-")}
        ${miniMetric("IMOEX / RUB", marketSummary, spreadHint)}
        ${miniMetric("Задержка 24ч (p50/p95)", lat.p50_s != null ? `${fmtFixed(lat.p50_s, 2, "s")} / ${fmtFixed(lat.p95_s, 2, "s")}` : "-", latHint)}
        ${miniMetric("LLM бюджет", fmtLlmBudget(budget), budget && budget.day_utc ? String(budget.day_utc) : "")}
      </div>
      ${r && r.trading_guidance_ru ? `<section class="panel"><div class="panel-body">${esc(r.trading_guidance_ru)}</div></section>` : ""}
      <div class="detail-grid">
        <section class="panel">
          <div class="panel-head"><h2>Глобальные котировки</h2></div>
          <div class="panel-body">${wrapTable(`<table><thead><tr><th>Актив</th><th>Тикер</th><th>Цена</th><th>Δ%</th></tr></thead><tbody>${quoteRows || "<tr><td colspan='4' class='muted'>Нет данных</td></tr>"}</tbody></table>`)}</div>
        </section>
        <section class="panel">
          <div class="panel-head"><h2>Статус лент</h2></div>
          <div class="panel-body"><pre class="json">${esc(JSON.stringify(feeds, null, 2))}</pre></div>
        </section>
      </div>
      ${speedTableHtml}
      <section class="panel">
        <div class="panel-head"><h2>Кластеры новостей (NewsHub Ring-Buffer)</h2></div>
        <div class="panel-body">${wrapTable(`<table><thead><tr><th>Категория</th><th>Impact</th><th>Заголовок</th><th>Тикеры</th><th>Источники</th></tr></thead><tbody>${newsRows || "<tr><td colspan='5' class='muted'>Нет кластеров</td></tr>"}</tbody></table>`)}</div>
      </section>
    `;
  }

  function formatDetectorModeBadge(d) {
    const mode = d.effective_mode || d.gate_status || "SHADOW";
    let tag = "";
    if (d.is_manual) {
      tag = `manual${d.override_source ? ": " + d.override_source : ""}`;
    } else if (d.override_source === "config") {
      tag = "config";
    } else if (d.gate_status) {
      tag = d.gate_status;
    }
    const modeCls = mode === "LIVE" ? "b-delivered" : mode === "OFF" ? "b-low" : "b-medium";
    const quiet = d.quiet_hours_guarded ? ` <span class="muted" title="Подавлен в тихие часы МСК">[тихие ч.]</span>` : "";
    return `${badge(mode, modeCls)}${tag ? ` <span class="muted">(${esc(tag)})</span>` : ""}${quiet}`;
  }

  function shadowMetricNum(d, field) {
    if (field === "net_win_rate_pct") {
      return finiteNumberOrNull(d.net_win_rate_pct != null ? d.net_win_rate_pct : d.positive_rate_pct);
    }
    if (field === "net_avg_bps") {
      return finiteNumberOrNull(d.net_avg_bps != null ? d.net_avg_bps : d.avg_return_bps);
    }
    if (field === "delivered") {
      return finiteNumberOrNull(d.delivered != null ? d.delivered : (d.delivered_14d != null ? d.delivered_14d : d.n));
    }
    return finiteNumberOrNull(d[field]);
  }

  function sortDetectorRows(rows, sortBy, sortDir) {
    const dir = sortDir === "asc" ? 1 : -1;
    const isText = sortBy === "signal_type" || sortBy === "effective_mode" || sortBy === "gate_status";
    return rows.slice().sort((a, b) => {
      if (isText) {
        const av = String(a[sortBy] || "").toLowerCase();
        const bv = String(b[sortBy] || "").toLowerCase();
        if (av < bv) return -1 * dir;
        if (av > bv) return 1 * dir;
        return String(a.signal_type || "").localeCompare(String(b.signal_type || ""));
      }
      const av = shadowMetricNum(a, sortBy);
      const bv = shadowMetricNum(b, sortBy);
      if (av == null && bv == null) return String(a.signal_type || "").localeCompare(String(b.signal_type || ""));
      if (av == null) return 1;
      if (bv == null) return -1;
      if (av !== bv) return (av - bv) * dir;
      return String(a.signal_type || "").localeCompare(String(b.signal_type || ""));
    });
  }

  function filterShadowDetectors(rows, f) {
    const q = String(f.search || "").trim().toLowerCase();
    const minN = finiteNumberOrNull(f.minN);
    const minWin = finiteNumberOrNull(f.minWin);
    return rows.filter((d) => {
      const mode = d.effective_mode || d.gate_status || "SHADOW";
      if (f.mode !== "ALL" && mode !== f.mode) return false;
      if (f.source === "MANUAL" && !d.is_manual) return false;
      if (f.source === "AUTO_PROMOTED" && d.gate_status !== "AUTO_PROMOTED") return false;
      if (f.source === "DISABLE_NEGATIVE" && d.gate_status !== "DISABLE_NEGATIVE") return false;
      if (f.source === "CONFIG" && d.override_source !== "config") return false;
      if (f.source === "QUIET" && !d.quiet_hours_guarded) return false;
      if (f.horizon !== "ALL" && String(d.horizon_minutes ?? "") !== f.horizon) return false;
      const nVal = finiteNumberOrNull(d.n);
      if (minN != null && (nVal == null || nVal < minN)) return false;
      const wVal = shadowMetricNum(d, "net_win_rate_pct");
      if (minWin != null && (wVal == null || wVal < minWin)) return false;
      const netVal = shadowMetricNum(d, "net_avg_bps");
      if (f.netFilter === "POS" && (netVal == null || netVal <= 0)) return false;
      if (f.netFilter === "NEG" && (netVal == null || netVal >= 0)) return false;
      if (f.netFilter === "GE15" && (netVal == null || netVal < 15)) return false;
      if (q) {
        const hay = `${d.signal_type || ""} ${d.reason_ru || ""} ${d.gate_status || ""}`.toLowerCase();
        if (!hay.includes(q)) return false;
      }
      return true;
    });
  }

  function filterLiveDetectors(rows, f) {
    const q = String(f.search || "").trim().toLowerCase();
    return rows.filter((d) => {
      const mode = d.effective_mode || "LIVE";
      if (f.mode !== "ALL" && mode !== f.mode) return false;
      if (q && !String(d.signal_type || "").toLowerCase().includes(q)) return false;
      return true;
    });
  }

  function sortableTh(scope, field, label, ui, extraCls) {
    const sorted = ui.sortBy === field;
    const ind = sorted ? (ui.sortDir === "asc" ? "▲" : "▼") : "⇅";
    return `<th class="sortable ${sorted ? "is-sorted" : ""} ${extraCls || ""}" data-sort-scope="${esc(scope)}" data-sort-field="${esc(field)}">${esc(label)}<span class="sort-ind">${ind}</span></th>`;
  }

  function setShadowToast(msg, isErr) {
    state.shadowUi.toast = msg ? { msg: String(msg), isErr: !!isErr } : null;
  }

  async function applyBulkShadowAction(scope, action, ids) {
    const ui = state.shadowUi[scope];
    if (!ids.length) return;
    if ((ids.length >= 5 || action === "LIVE" || action === "OFF" || action === "AUTO") && ids.length > 1) {
      const label = action === "AUTO" ? "сбросить в AUTO" : action === "RECALIBRATE" ? "перекалибровать (grace 7 дн.)" : `перевести в ${action}`;
      if (!window.confirm(`Применить «${label}» к ${ids.length} детекторам (${scope})?`)) return;
    }
    try {
      const resp = await api("/admin/api/detectors/bulk-toggle", {
        method: "POST",
        headers: { "Content-Type": "application/json" },
        body: JSON.stringify({
          detector_ids: ids,
          scope,
          action,
          reason: (ui.reason || "").trim(),
        }),
      });
      ui.selected.clear();
      ui.lastIdx = null;
      ui.reason = "";
      setShadowToast(`Применено ${action} к ${resp.updated || ids.length} детекторам (${scope})`, false);
      await pageShadow();
    } catch (err) {
      setShadowToast("Ошибка массового действия: " + (err && err.message ? err.message : String(err)), true);
      renderShadowContent();
    }
  }

  function renderShadowContent() {
    const data = state.shadowUi.data;
    if (!data) return;
    const activeEl = document.activeElement;
    const activeId = activeEl && activeEl.id ? activeEl.id : "";
    const activeSel = activeEl && typeof activeEl.selectionStart === "number" ? [activeEl.selectionStart, activeEl.selectionEnd] : null;

    const crit = data.promotion_criteria || {};
    const ov = data.override_summary || {};
    const unmatched = Array.isArray(ov.unmatched_override_ids) ? ov.unmatched_override_ids : [];
    const conflicts = Array.isArray(ov.conflict_ids) ? ov.conflict_ids : [];
    const allShadow = Array.isArray(data.detectors) ? data.detectors : [];
    const allLive = Array.isArray(data.live_detectors || data.live_detectors_14d) ? (data.live_detectors || data.live_detectors_14d) : [];
    const recalMap = data.recalibrations && typeof data.recalibrations === "object" ? data.recalibrations : {};

    const countModes = (list, def) => {
      const c = { LIVE: 0, SHADOW: 0, OFF: 0 };
      list.forEach((x) => {
        const m = x.effective_mode || x.gate_status || def;
        if (c[m] != null) c[m] += 1;
      });
      return c;
    };
    const sc = countModes(allShadow, "SHADOW");
    const lc = countModes(allLive, "LIVE");

    const sUi = state.shadowUi.shadow;
    const lUi = state.shadowUi.live;
    const visibleShadow = sortDetectorRows(filterShadowDetectors(allShadow, sUi), sUi.sortBy, sUi.sortDir);
    const visibleLive = sortDetectorRows(filterLiveDetectors(allLive, lUi), lUi.sortBy, lUi.sortDir);
    const horizons = Array.from(new Set(allShadow.map((d) => d.horizon_minutes).filter((v) => v != null && v !== ""))).sort((a, b) => Number(a) - Number(b));

    const criteriaText = crit.auto_promote_min_samples != null
      ? `Авто-промоушен: n≥${crit.auto_promote_min_samples}, net>+${crit.auto_promote_min_net_avg_bps} б.п., WR≥${crit.auto_promote_min_win_rate_pct}%, ≥${crit.auto_promote_min_active_days} дн., доля 1 дня ≤${Math.round(Number(crit.max_single_day_pnl_share || 0) * 100)}%`
      : "";
    const ovHint = ov.total_unique_overrides != null
      ? `${ov.visible_manual_count || 0} в таблицах · ${unmatched.length} вне таблиц · журнал: ${ov.audit_log_count || 0}`
      : "";

    const renderBulkBar = (scope, ui, visList) => {
      if (!ui.selected.size) return "";
      const visIds = visList.map((d) => d.signal_type);
      return `
        <div class="bulk-bar" data-bulk-scope="${esc(scope)}">
          <span class="bulk-count">Выбрано: ${ui.selected.size}</span>
          <input class="bulk-reason" id="bulkReason-${esc(scope)}" type="text" placeholder="Причина (необязательно)" value="${esc(ui.reason)}" />
          <button class="mode-btn is-live" data-bulk-action="LIVE" data-scope="${esc(scope)}">→ LIVE</button>
          <button class="mode-btn is-shadow" data-bulk-action="SHADOW" data-scope="${esc(scope)}">→ SHADOW</button>
          <button class="mode-btn is-off" data-bulk-action="OFF" data-scope="${esc(scope)}">→ OFF</button>
          <button class="mode-btn is-auto" data-bulk-action="AUTO" data-scope="${esc(scope)}">↺ AUTO</button>
          <button class="mode-btn" data-bulk-action="RECALIBRATE" data-scope="${esc(scope)}">🎯 Калибровка 7д</button>
          <button class="mode-btn" data-select-visible="${esc(scope)}">Выбрать видимые (${visIds.length})</button>
          <button class="mode-btn" data-clear-sel="${esc(scope)}">Снять</button>
        </div>`;
    };

    const shadowRows = visibleShadow.map((d, idx) => {
      const id = d.signal_type;
      const mode = d.effective_mode || d.gate_status || "SHADOW";
      const checked = sUi.selected.has(id);
      const netVal = shadowMetricNum(d, "net_avg_bps");
      const netCls = netVal == null ? "" : netVal >= 0 ? "num-pos" : "num-neg";
      const rec = recalMap[id];
      const subParts = [];
      if (d.reason_ru) subParts.push(String(d.reason_ru));
      if (rec && rec.recalibrated_at) subParts.push(`калибр. ${shortTime(rec.recalibrated_at)}`);
      const subLine = subParts.length ? `<div class="det-sub" title="${esc(subParts.join(" · "))}">${esc(subParts.join(" · "))}</div>` : "";
      return `
        <tr class="${checked ? "is-selected" : ""}" data-row-scope="shadow" data-row-idx="${idx}" data-row-id="${esc(id)}">
          <td class="chk-col"><input type="checkbox" data-chk-scope="shadow" data-chk-idx="${idx}" data-chk-id="${esc(id)}" ${checked ? "checked" : ""} /></td>
          <td><code>${esc(id)}</code>${subLine}</td>
          <td class="num">${esc(d.n != null ? d.n : "-")}</td>
          <td class="num">${esc(d.active_days != null ? d.active_days : "-")}</td>
          <td class="num">${esc(d.horizon_minutes != null ? d.horizon_minutes + "м" : "-")}</td>
          <td class="num">${esc(fmtFixed(d.net_win_rate_pct != null ? d.net_win_rate_pct : d.positive_rate_pct, 1, "%"))}</td>
          <td class="num">${esc(fmtSignedFixed(d.gross_avg_bps, 1))}</td>
          <td class="num">${esc(fmtFixed(d.avg_cost_bps, 1))}</td>
          <td class="num ${netCls}"><b>${esc(fmtSignedFixed(netVal, 2))}</b></td>
          <td>${formatDetectorModeBadge(d)}</td>
          <td>
            <div class="det-actions">
              <button class="mode-btn ${mode === "LIVE" ? "is-live" : ""}" data-det="${esc(id)}" data-scope="shadow" data-mode="LIVE">LIVE</button>
              <button class="mode-btn ${mode === "SHADOW" ? "is-shadow" : ""}" data-det="${esc(id)}" data-scope="shadow" data-mode="SHADOW">SHADOW</button>
              <button class="mode-btn ${mode === "OFF" ? "is-off" : ""}" data-det="${esc(id)}" data-scope="shadow" data-mode="OFF">OFF</button>
              ${d.is_manual ? `<button class="mode-btn is-auto" title="Сбросить ручной override в AUTO" data-det="${esc(id)}" data-scope="shadow" data-mode="AUTO">AUTO</button>` : ""}
            </div>
          </td>
        </tr>`;
    }).join("");

    const liveRows = visibleLive.map((d, idx) => {
      const id = d.signal_type;
      const mode = d.effective_mode || "LIVE";
      const checked = lUi.selected.has(id);
      const avgVal = finiteNumberOrNull(d.avg_bps);
      const avgCls = avgVal == null ? "" : avgVal >= 0 ? "num-pos" : "num-neg";
      return `
        <tr class="${checked ? "is-selected" : ""}" data-row-scope="live" data-row-idx="${idx}" data-row-id="${esc(id)}">
          <td class="chk-col"><input type="checkbox" data-chk-scope="live" data-chk-idx="${idx}" data-chk-id="${esc(id)}" ${checked ? "checked" : ""} /></td>
          <td><code>${esc(id)}</code></td>
          <td class="num">${esc(d.delivered != null ? d.delivered : d.n != null ? d.n : "-")}</td>
          <td class="num">${d.win_rate_pct != null ? esc(fmtFixed(d.win_rate_pct, 1, "%")) : "-"}</td>
          <td class="num ${avgCls}"><b>${d.avg_bps != null ? esc(fmtSignedFixed(d.avg_bps, 2)) : "-"}</b></td>
          <td>${formatDetectorModeBadge(d)}</td>
          <td>
            <div class="det-actions">
              <button class="mode-btn ${mode === "LIVE" ? "is-live" : ""}" data-det="${esc(id)}" data-scope="live" data-mode="LIVE">LIVE</button>
              <button class="mode-btn ${mode === "SHADOW" ? "is-shadow" : ""}" data-det="${esc(id)}" data-scope="live" data-mode="SHADOW">SHADOW</button>
              <button class="mode-btn ${mode === "OFF" ? "is-off" : ""}" data-det="${esc(id)}" data-scope="live" data-mode="OFF">OFF</button>
              ${d.is_manual ? `<button class="mode-btn is-auto" title="Сбросить ручной override в AUTO" data-det="${esc(id)}" data-scope="live" data-mode="AUTO">AUTO</button>` : ""}
            </div>
          </td>
        </tr>`;
    }).join("");

    const lifecycleRows = (Array.isArray(data.lifecycle_transitions) ? data.lifecycle_transitions : []).map((t) => `
      <tr>
        <td class="mono">${esc(shortTime(t.at_iso || t.at))}</td>
        <td><code>${esc(t.signal_type)}</code></td>
        <td>${badge(t.action || "-", t.action && String(t.action).includes("DEMOT") ? "b-low" : String(t.action || "").includes("PROMOT") ? "b-delivered" : "b-medium")}</td>
        <td class="mono">${esc(t.previous_mode || "-")} → ${esc(t.new_mode || "-")}</td>
        <td class="muted">${esc(t.trigger_source || "-")}</td>
        <td class="clip" title="${esc(t.reason_ru || "")}">${esc(t.reason_ru || "-")}</td>
      </tr>`).join("");

    const auditRows = (Array.isArray(data.audit) ? data.audit : []).map((e) => `
      <tr>
        <td class="mono">${esc(shortTime(e.at || e.timestamp))}</td>
        <td><code>${esc(e.detector_id)}</code></td>
        <td>${esc(e.scope || "-")}</td>
        <td class="mono">${esc(e.old_mode ? `${e.old_mode} → ${e.new_mode || e.mode}` : (e.new_mode || e.mode || "-"))}</td>
        <td>${esc(e.actor || "-")}</td>
        <td class="clip" title="${esc(e.reason || "")}">${esc(e.reason || "-")}</td>
      </tr>`).join("");

    const toastHtml = state.shadowUi.toast
      ? `<div class="shadow-toast ${state.shadowUi.toast.isErr ? "is-err" : ""}" style="display:flex;justify-content:space-between;align-items:center;gap:0.6rem;"><span>${esc(state.shadowUi.toast.msg)}</span><button class="mode-btn" id="shadowToastClose">✕</button></div>`
      : "";

    view().innerHTML = `
      <div class="page-head">
        <div>
          <h1>Shadow Lab</h1>
          <p>Сортировка, фильтрация, массовый выбор (Shift+клик — диапазон) и горячее управление режимами без рестарта detector-1.</p>
        </div>
        <div class="row">
          <button id="shadowRefreshBtn" class="primary">Обновить</button>
        </div>
      </div>
      ${toastHtml}
      <div class="grid metrics">
        ${miniMetric("Статус", data.status || "-")}
        ${miniMetric("Окно (дней)", data.window_days || "-")}
        ${miniMetric("Обновлено", data.audited_at ? shortTime(data.audited_at) : "-")}
        ${miniMetric("Детекторов", `${allShadow.length}`, `LIVE ${sc.LIVE} · SH ${sc.SHADOW} · OFF ${sc.OFF}`)}
        ${miniMetric("Ручные overrides", ov.total_unique_overrides != null ? `${ov.total_unique_overrides}` : "-")}
      </div>
      ${criteriaText || ovHint ? `<section class="panel"><div class="panel-body muted">${esc([criteriaText, ovHint].filter(Boolean).join(" · "))}${unmatched.length ? `<div>Вне таблиц: <code>${esc(unmatched.join(", "))}</code></div>` : ""}${conflicts.length ? `<div>Конфликты shadow/live: <code>${esc(conflicts.join(", "))}</code></div>` : ""}</div></section>` : ""}
      <section class="panel">
        <div class="panel-head">
          <h2>Shadow Lab — детекторы (net после комиссий и спреда)</h2>
          <span class="row-meta">Показано: ${visibleShadow.length} / ${allShadow.length}</span>
        </div>
        <div class="shadow-toolbar">
          <input id="shSearch" type="search" placeholder="Поиск по названию или причине..." value="${esc(sUi.search)}" />
          <div class="chip-group">
            ${[["ALL", `Все (${allShadow.length})`], ["LIVE", `LIVE (${sc.LIVE})`], ["SHADOW", `SHADOW (${sc.SHADOW})`], ["OFF", `OFF (${sc.OFF})`]].map(([val, lbl]) => `<button class="chip ${sUi.mode === val ? "is-active" : ""}" data-sh-mode="${val}">${esc(lbl)}</button>`).join("")}
          </div>
          <select id="shSource" title="Источник режима">
            <option value="ALL" ${sUi.source === "ALL" ? "selected" : ""}>Любой источник</option>
            <option value="MANUAL" ${sUi.source === "MANUAL" ? "selected" : ""}>Только ручные</option>
            <option value="AUTO_PROMOTED" ${sUi.source === "AUTO_PROMOTED" ? "selected" : ""}>AUTO_PROMOTED</option>
            <option value="DISABLE_NEGATIVE" ${sUi.source === "DISABLE_NEGATIVE" ? "selected" : ""}>DISABLE_NEGATIVE</option>
            <option value="CONFIG" ${sUi.source === "CONFIG" ? "selected" : ""}>Config</option>
            <option value="QUIET" ${sUi.source === "QUIET" ? "selected" : ""}>Тихие часы</option>
          </select>
          <select id="shNet" title="Фильтр по Net б.п.">
            <option value="ALL" ${sUi.netFilter === "ALL" ? "selected" : ""}>Net: любой</option>
            <option value="POS" ${sUi.netFilter === "POS" ? "selected" : ""}>Net &gt; 0</option>
            <option value="GE15" ${sUi.netFilter === "GE15" ? "selected" : ""}>Net ≥ +15</option>
            <option value="NEG" ${sUi.netFilter === "NEG" ? "selected" : ""}>Net &lt; 0</option>
          </select>
          ${horizons.length > 1 ? `<select id="shHorizon" title="Горизонт"><option value="ALL" ${sUi.horizon === "ALL" ? "selected" : ""}>Гор.: все</option>${horizons.map((h) => `<option value="${esc(h)}" ${sUi.horizon === String(h) ? "selected" : ""}>${esc(h)}м</option>`).join("")}</select>` : ""}
          <label class="fld">N≥ <input id="shMinN" type="number" min="0" step="1" value="${esc(sUi.minN)}" placeholder="0" /></label>
          <label class="fld">Win%≥ <input id="shMinWin" type="number" min="0" max="100" step="1" value="${esc(sUi.minWin)}" placeholder="0" /></label>
          <div class="chip-group">
            <button class="chip" data-sh-preset="candidates">★ Кандидаты в LIVE</button>
            <button class="chip is-warn" data-sh-preset="losing_live">⚠ Убыточные в LIVE</button>
            <button class="chip" data-sh-preset="manual">🔧 Только ручные</button>
            <button class="chip" data-sh-preset="reset">Сбросить</button>
          </div>
        </div>
        ${renderBulkBar("shadow", sUi, visibleShadow)}
        <div class="panel-body" style="padding:0;">${wrapTable(`<div class="table-scroll"><table><thead><tr>
          <th class="chk-col"><input type="checkbox" id="chkAll-shadow" title="Выбрать все видимые" /></th>
          ${sortableTh("shadow", "signal_type", "Детектор", sUi)}
          ${sortableTh("shadow", "n", "n", sUi, "num")}
          ${sortableTh("shadow", "active_days", "Дн.", sUi, "num")}
          ${sortableTh("shadow", "horizon_minutes", "Гор.", sUi, "num")}
          ${sortableTh("shadow", "net_win_rate_pct", "Win%", sUi, "num")}
          ${sortableTh("shadow", "gross_avg_bps", "Gross б.п.", sUi, "num")}
          ${sortableTh("shadow", "avg_cost_bps", "Издержки", sUi, "num")}
          ${sortableTh("shadow", "net_avg_bps", "Net б.п.", sUi, "num")}
          ${sortableTh("shadow", "effective_mode", "Режим", sUi)}
          <th>Управление</th>
        </tr></thead><tbody>${shadowRows || "<tr><td colspan='11' class='muted'>По текущим фильтрам детекторов нет</td></tr>"}</tbody></table></div>`)}</div>
      </section>
      ${allLive.length ? `<section class="panel">
        <div class="panel-head">
          <h2>Боевые детекторы</h2>
          <span class="row-meta">Показано: ${visibleLive.length} / ${allLive.length} (LIVE ${lc.LIVE} · SH ${lc.SHADOW} · OFF ${lc.OFF})</span>
        </div>
        <div class="shadow-toolbar">
          <input id="lvSearch" type="search" placeholder="Поиск боевого детектора..." value="${esc(lUi.search)}" />
          <div class="chip-group">
            ${[["ALL", `Все (${allLive.length})`], ["LIVE", `LIVE (${lc.LIVE})`], ["SHADOW", `SHADOW (${lc.SHADOW})`], ["OFF", `OFF (${lc.OFF})`]].map(([val, lbl]) => `<button class="chip ${lUi.mode === val ? "is-active" : ""}" data-lv-mode="${val}">${esc(lbl)}</button>`).join("")}
          </div>
        </div>
        ${renderBulkBar("live", lUi, visibleLive)}
        <div class="panel-body" style="padding:0;">${wrapTable(`<div class="table-scroll"><table><thead><tr>
          <th class="chk-col"><input type="checkbox" id="chkAll-live" title="Выбрать все видимые" /></th>
          ${sortableTh("live", "signal_type", "Детектор", lUi)}
          ${sortableTh("live", "delivered", "Доставки", lUi, "num")}
          ${sortableTh("live", "win_rate_pct", "Win%", lUi, "num")}
          ${sortableTh("live", "avg_bps", "Avg б.п.", lUi, "num")}
          ${sortableTh("live", "effective_mode", "Режим", lUi)}
          <th>Управление</th>
        </tr></thead><tbody>${liveRows || "<tr><td colspan='7' class='muted'>По текущим фильтрам детекторов нет</td></tr>"}</tbody></table></div>`)}</div>
      </section>` : ""}
      <div class="detail-grid">
        <section class="panel">
          <div class="panel-head"><h2>Последние авто-переходы (Lifecycle)</h2></div>
          <div class="panel-body" style="padding:0;">${wrapTable(`<table><thead><tr><th>Время</th><th>Детектор</th><th>Действие</th><th>Переход</th><th>Источник</th><th>Причина</th></tr></thead><tbody>${lifecycleRows || "<tr><td colspan='6' class='muted'>Переходов пока нет</td></tr>"}</tbody></table>`)}</div>
        </section>
        <section class="panel">
          <div class="panel-head"><h2>Журнал ручных переключений</h2></div>
          <div class="panel-body" style="padding:0;">${wrapTable(`<table><thead><tr><th>Время</th><th>Детектор</th><th>Scope</th><th>Переход</th><th>Кто</th><th>Причина</th></tr></thead><tbody>${auditRows || "<tr><td colspan='6' class='muted'>Переключений пока нет</td></tr>"}</tbody></table>`)}</div>
        </section>
      </div>
    `;

    const setHeaderChkState = (scope, ui, visList) => {
      const el = document.getElementById(`chkAll-${scope}`);
      if (!el) return;
      const visIds = visList.map((d) => d.signal_type);
      const selCount = visIds.filter((id) => ui.selected.has(id)).length;
      el.checked = visIds.length > 0 && selCount === visIds.length;
      el.indeterminate = selCount > 0 && selCount < visIds.length;
      el.addEventListener("change", () => {
        if (el.checked) visIds.forEach((id) => ui.selected.add(id));
        else visIds.forEach((id) => ui.selected.delete(id));
        ui.lastIdx = null;
        renderShadowContent();
      });
    };
    setHeaderChkState("shadow", sUi, visibleShadow);
    setHeaderChkState("live", lUi, visibleLive);

    const refBtn = document.getElementById("shadowRefreshBtn");
    if (refBtn) refBtn.addEventListener("click", () => pageShadow());
    const toastClose = document.getElementById("shadowToastClose");
    if (toastClose) toastClose.addEventListener("click", () => { setShadowToast(null); renderShadowContent(); });

    const bindInput = (id, ui, key) => {
      const el = document.getElementById(id);
      if (!el) return;
      el.addEventListener("input", () => {
        ui[key] = el.value;
        renderShadowContent();
      });
    };
    bindInput("shSearch", sUi, "search");
    bindInput("shMinN", sUi, "minN");
    bindInput("shMinWin", sUi, "minWin");
    bindInput("lvSearch", lUi, "search");
    const bindSelect = (id, ui, key) => {
      const el = document.getElementById(id);
      if (!el) return;
      el.addEventListener("change", () => {
        ui[key] = el.value;
        renderShadowContent();
      });
    };
    bindSelect("shSource", sUi, "source");
    bindSelect("shNet", sUi, "netFilter");
    bindSelect("shHorizon", sUi, "horizon");
    ["shadow", "live"].forEach((sc) => {
      const rEl = document.getElementById(`bulkReason-${sc}`);
      if (rEl) rEl.addEventListener("input", () => { state.shadowUi[sc].reason = rEl.value; });
    });

    view().querySelectorAll("[data-sh-mode]").forEach((btn) => {
      btn.addEventListener("click", () => { sUi.mode = btn.dataset.shMode; renderShadowContent(); });
    });
    view().querySelectorAll("[data-lv-mode]").forEach((btn) => {
      btn.addEventListener("click", () => { lUi.mode = btn.dataset.lvMode; renderShadowContent(); });
    });
    view().querySelectorAll("[data-sh-preset]").forEach((btn) => {
      btn.addEventListener("click", () => {
        const p = btn.dataset.shPreset;
        if (p === "candidates") {
          Object.assign(sUi, { mode: "SHADOW", source: "ALL", netFilter: "GE15", minN: "20", minWin: "55", sortBy: "net_avg_bps", sortDir: "desc" });
        } else if (p === "losing_live") {
          Object.assign(sUi, { mode: "LIVE", source: "ALL", netFilter: "NEG", minN: "", minWin: "", sortBy: "net_avg_bps", sortDir: "asc" });
        } else if (p === "manual") {
          Object.assign(sUi, { mode: "ALL", source: "MANUAL", netFilter: "ALL", minN: "", minWin: "" });
        } else {
          Object.assign(sUi, { search: "", mode: "ALL", source: "ALL", netFilter: "ALL", horizon: "ALL", minN: "", minWin: "", sortBy: "net_avg_bps", sortDir: "desc" });
        }
        renderShadowContent();
      });
    });

    view().querySelectorAll("th[data-sort-field]").forEach((th) => {
      th.addEventListener("click", () => {
        const sc = th.dataset.sortScope;
        const field = th.dataset.sortField;
        const ui = state.shadowUi[sc];
        if (ui.sortBy === field) {
          ui.sortDir = ui.sortDir === "asc" ? "desc" : "asc";
        } else {
          ui.sortBy = field;
          ui.sortDir = field === "signal_type" || field === "effective_mode" ? "asc" : "desc";
        }
        renderShadowContent();
      });
    });

    view().querySelectorAll("input[data-chk-id]").forEach((chk) => {
      chk.addEventListener("click", (ev) => {
        const sc = chk.dataset.chkScope;
        const idx = Number(chk.dataset.chkIdx);
        const id = chk.dataset.chkId;
        const ui = state.shadowUi[sc];
        const visList = sc === "shadow" ? visibleShadow : visibleLive;
        if (ev.shiftKey && ui.lastIdx != null && ui.lastIdx !== idx) {
          const lo = Math.min(ui.lastIdx, idx);
          const hi = Math.max(ui.lastIdx, idx);
          for (let i = lo; i <= hi; i += 1) {
            if (visList[i]) {
              if (chk.checked) ui.selected.add(visList[i].signal_type);
              else ui.selected.delete(visList[i].signal_type);
            }
          }
        } else if (chk.checked) {
          ui.selected.add(id);
        } else {
          ui.selected.delete(id);
        }
        ui.lastIdx = idx;
        renderShadowContent();
      });
    });

    view().querySelectorAll("[data-select-visible]").forEach((btn) => {
      btn.addEventListener("click", () => {
        const sc = btn.dataset.selectVisible;
        const visList = sc === "shadow" ? visibleShadow : visibleLive;
        visList.forEach((d) => state.shadowUi[sc].selected.add(d.signal_type));
        renderShadowContent();
      });
    });
    view().querySelectorAll("[data-clear-sel]").forEach((btn) => {
      btn.addEventListener("click", () => {
        const sc = btn.dataset.clearSel;
        state.shadowUi[sc].selected.clear();
        state.shadowUi[sc].lastIdx = null;
        renderShadowContent();
      });
    });
    view().querySelectorAll("[data-bulk-action]").forEach((btn) => {
      btn.addEventListener("click", async () => {
        const sc = btn.dataset.scope;
        const action = btn.dataset.bulkAction;
        const ids = Array.from(state.shadowUi[sc].selected);
        btn.disabled = true;
        await applyBulkShadowAction(sc, action, ids);
      });
    });
    view().querySelectorAll("button[data-det]").forEach((btn) => {
      btn.addEventListener("click", async () => {
        const detId = btn.dataset.det;
        const sc = btn.dataset.scope || "shadow";
        const mode = btn.dataset.mode;
        btn.disabled = true;
        try {
          if (mode === "AUTO") {
            await api("/admin/api/detectors/bulk-toggle", {
              method: "POST",
              headers: { "Content-Type": "application/json" },
              body: JSON.stringify({ detector_ids: [detId], scope: sc, action: "AUTO" }),
            });
          } else {
            await api("/admin/api/detectors/toggle", {
              method: "POST",
              headers: { "Content-Type": "application/json" },
              body: JSON.stringify({ detector_id: detId, mode, scope: sc }),
            });
          }
          setShadowToast(`${detId} → ${mode}`, false);
          await pageShadow();
        } catch (err) {
          btn.disabled = false;
          setShadowToast("Ошибка переключения: " + (err && err.message ? err.message : String(err)), true);
          renderShadowContent();
        }
      });
    });

    if (activeId) {
      const next = document.getElementById(activeId);
      if (next && typeof next.focus === "function") {
        next.focus();
        if (activeSel && typeof next.setSelectionRange === "function" && next.type !== "number") {
          try { next.setSelectionRange(activeSel[0], activeSel[1]); } catch (_) {}
        }
      }
    }
  }

  async function pageShadow() {
    if (!state.shadowUi.data) showLoading("Shadow Lab");
    const data = await api("/admin/api/shadow-lab");
    state.shadowUi.data = data;
    renderShadowContent();
  }

  function renderSwingLabContent() {
    const data = state.swingLabUi.data;
    if (!data) return;
    const ui = state.swingLabUi;
    const allRows = Array.isArray(data.verdicts) ? data.verdicts : [];
    const dir = ui.sortDir === "asc" ? 1 : -1;
    const rows = allRows.slice().sort((a, b) => {
      const f = ui.sortBy;
      const isText = f === "key" || f === "class_code" || f === "effective_mode" || f === "gate_status";
      if (isText) {
        return String(a[f] || "").localeCompare(String(b[f] || "")) * dir;
      }
      const av = finiteNumberOrNull(a[f]);
      const bv = finiteNumberOrNull(b[f]);
      if (av == null && bv == null) return 0;
      if (av == null) return 1;
      if (bv == null) return -1;
      return (av - bv) * dir;
    });
    const counts = { LIVE: 0, SHADOW: 0, OFF: 0 };
    allRows.forEach((r) => {
      if (counts[r.effective_mode] != null) counts[r.effective_mode] += 1;
    });
    const th = (field, label, cls) => {
      const active = ui.sortBy === field;
      const ind = active ? (ui.sortDir === "asc" ? "▲" : "▼") : "⇅";
      return `<th class="sortable ${active ? "is-sorted" : ""} ${cls || ""}" data-sw-sort="${esc(field)}">${esc(label)}<span class="sort-ind">${ind}</span></th>`;
    };
    const tbody = rows.map((r) => {
      const mode = r.effective_mode || "SHADOW";
      const avg = finiteNumberOrNull(r.avg_net_pct);
      const cls = avg == null ? "" : avg >= 0 ? "num-pos" : "num-neg";
      const mCls = mode === "LIVE" ? "b-delivered" : mode === "OFF" ? "b-low" : "b-medium";
      return `
        <tr>
          <td><code>${esc(r.signal_type)}</code>${r.reason_ru ? `<div class="det-sub" title="${esc(r.reason_ru)}">${esc(r.reason_ru)}</div>` : ""}</td>
          <td>${esc(r.class_code || "-")}</td>
          <td class="num">${esc(r.n != null ? r.n : "-")}</td>
          <td class="num">${esc(fmtFixed(r.win_rate_pct, 1, "%"))}</td>
          <td class="num ${cls}"><b>${esc(fmtSignedFixed(r.avg_net_pct, 2, "%"))}</b></td>
          <td class="num">${esc(fmtFixed(r.profit_factor, 2))}</td>
          <td class="num">${r.wf_stable ? "✓" : "—"}</td>
          <td>${badge(mode, mCls)}${r.is_manual ? ` <span class="muted">(manual)</span>` : r.is_baseline ? ` <span class="muted">(base)</span>` : ""}</td>
          <td>
            <div class="det-actions">
              <button class="mode-btn ${mode === "LIVE" ? "is-live" : ""}" data-sw-key="${esc(r.key)}" data-sw-mode="LIVE">LIVE</button>
              <button class="mode-btn ${mode === "SHADOW" ? "is-shadow" : ""}" data-sw-key="${esc(r.key)}" data-sw-mode="SHADOW">SHADOW</button>
              <button class="mode-btn ${mode === "OFF" ? "is-off" : ""}" data-sw-key="${esc(r.key)}" data-sw-mode="OFF">OFF</button>
              ${r.is_manual ? `<button class="mode-btn is-auto" data-sw-key="${esc(r.key)}" data-sw-mode="AUTO">AUTO</button>` : ""}
            </div>
          </td>
        </tr>`;
    }).join("");
    const trRows = (Array.isArray(data.transitions) ? data.transitions : []).map((t) => `
      <tr>
        <td class="mono">${esc(shortTime(t.at_iso || t.at))}</td>
        <td><code>${esc(t.signal_type)}</code></td>
        <td>${esc(t.action || "-")}</td>
        <td class="mono">${esc(t.previous_mode || "-")} → ${esc(t.new_mode || "-")}</td>
        <td class="clip" title="${esc(t.reason_ru || "")}">${esc(t.reason_ru || "-")}</td>
      </tr>`).join("");
    const toast = ui.toast ? `<div class="shadow-toast ${ui.toast.isErr ? "is-err" : ""}">${esc(ui.toast.msg)}</div>` : "";
    view().innerHTML = `
      <div class="page-head">
        <div>
          <h1>Swing Lab</h1>
          <p>Автономная ротация среднесрочных сетапов (Shadow → SWING, ежесуточно в 23:40 МСК).</p>
        </div>
        <button id="swRefreshBtn" class="primary">Обновить</button>
      </div>
      ${toast}
      <div class="grid metrics">
        ${miniMetric("Статус", data.status || "-")}
        ${miniMetric("Наблюдений", data.observations_count || 0)}
        ${miniMetric("Обновлено", data.audited_at ? shortTime(data.audited_at) : "-")}
        ${miniMetric("Режимы", `${allRows.length}`, `LIVE ${counts.LIVE} · SH ${counts.SHADOW} · OFF ${counts.OFF}`)}
        ${miniMetric("Ручные overrides", Object.keys(data.manual_overrides || {}).length)}
      </div>
      <section class="panel">
        <div class="panel-head"><h2>Сетапы SWING по классам активов</h2></div>
        <div class="panel-body" style="padding:0;">${wrapTable(`<div class="table-scroll"><table><thead><tr>
          ${th("key", "Сетап")}
          ${th("class_code", "Класс")}
          ${th("n", "N", "num")}
          ${th("win_rate_pct", "Win%", "num")}
          ${th("avg_net_pct", "Ср. net%", "num")}
          ${th("profit_factor", "PF", "num")}
          ${th("wf_stable", "WF", "num")}
          ${th("effective_mode", "Режим")}
          <th>Управление</th>
        </tr></thead><tbody>${tbody || "<tr><td colspan='9' class='muted'>Нет данных</td></tr>"}</tbody></table></div>`)}</div>
      </section>
      <section class="panel">
        <div class="panel-head"><h2>Последние переходы SWING Lab</h2></div>
        <div class="panel-body" style="padding:0;">${wrapTable(`<table><thead><tr><th>Время</th><th>Ключ</th><th>Действие</th><th>Переход</th><th>Причина</th></tr></thead><tbody>${trRows || "<tr><td colspan='5' class='muted'>Переходов пока нет</td></tr>"}</tbody></table>`)}</div>
      </section>
    `;
    const refBtn = document.getElementById("swRefreshBtn");
    if (refBtn) refBtn.addEventListener("click", () => pageSwingLab());
    view().querySelectorAll("th[data-sw-sort]").forEach((el) => {
      el.addEventListener("click", () => {
        const f = el.dataset.swSort;
        if (ui.sortBy === f) ui.sortDir = ui.sortDir === "asc" ? "desc" : "asc";
        else {
          ui.sortBy = f;
          ui.sortDir = f === "key" || f === "class_code" || f === "effective_mode" ? "asc" : "desc";
        }
        renderSwingLabContent();
      });
    });
    view().querySelectorAll("button[data-sw-key]").forEach((btn) => {
      btn.addEventListener("click", async () => {
        btn.disabled = true;
        try {
          await api("/admin/api/swing-lab/toggle", {
            method: "POST",
            headers: { "Content-Type": "application/json" },
            body: JSON.stringify({ key: btn.dataset.swKey, mode: btn.dataset.swMode }),
          });
          ui.toast = { msg: `${btn.dataset.swKey} → ${btn.dataset.swMode}`, isErr: false };
          await pageSwingLab();
        } catch (err) {
          btn.disabled = false;
          ui.toast = { msg: "Ошибка: " + (err && err.message ? err.message : String(err)), isErr: true };
          renderSwingLabContent();
        }
      });
    });
  }

  async function pageSwingLab() {
    if (!state.swingLabUi.data) showLoading("Swing Lab");
    const data = await api("/admin/api/swing-lab");
    state.swingLabUi.data = data;
    renderSwingLabContent();
  }

  async function pagePulse() {
    showLoading("Пульс системы");
    const d = await api("/admin/api/pulse");
    const b = d.llm_budget;
    const br = d.breadth;
    const feeds = d.feed_health || {};
    const brRows = (d.top_breakouts || []).map((it) => `
      <tr>
        <td><code>${esc(it.ticker)}</code></td>
        <td>${esc(it.dir === "up" ? "▲ Вверх" : "▼ Вниз")}</td>
        <td>${esc(it.level)}</td>
        <td>${esc(fmtSignedFixed(it.pct, 2, "%"))}</td>
      </tr>
    `).join("");
    view().innerHTML = `
      <div class="grid metrics">
        ${miniMetric("Фаза MOEX", d.session_phase || "-")}
        ${miniMetric("Цены / PDH-PDL", `${d.moex_prices_count || 0} / ${d.moex_levels_count || 0}`)}
        ${miniMetric("Ширина MOEX (A/D)", br ? `▲ ${br.advancing} / ▼ ${br.declining} · ${br.regime_label_ru}` : "-")}
        ${miniMetric("Медиана / Заметки", br ? `${fmtSignedFixed(br.median_change_pct, 2, "%")} · ${d.notes_count || 0} зам.` : `${d.notes_count || 0} зам.`)}
        ${miniMetric("Ленты / Кластеры", `${d.feeds_ok || 0}/${d.feeds_total || 0} · ${d.news_clusters_count || 0}`)}
        ${miniMetric("LLM бюджет", fmtLlmBudget(b), b && b.day_utc ? String(b.day_utc) : "")}
        ${miniMetric("Алерты / Позиции", `${d.active_alerts || 0} / ${d.open_positions || 0}`)}
        ${miniMetric("Журнал / Избр.", `${d.journal_trades || 0} / ${d.watchlist_count || 0}`)}
        ${miniMetric("Shadow кандидаты", d.shadow_candidates || 0)}
        ${miniMetric("Пробои PDH / PDL", `▲ ${d.volatility_breakouts_up || 0} / ▼ ${d.volatility_breakouts_down || 0}`)}
      </div>
      <section class="panel">
        <div class="panel-head"><h2>Топ пробоев PDH / PDL</h2></div>
        <div class="panel-body">${wrapTable(`<table><thead><tr><th>Тикер</th><th>Направление</th><th>Уровень</th><th>Отклонение %</th></tr></thead><tbody>${brRows || "<tr><td colspan='4' class='muted'>Сейчас нет активных пробоев</td></tr>"}</tbody></table>`)}</div>
      </section>
      <section class="panel">
        <div class="panel-head"><h2>Статус новостных лент</h2></div>
        <div class="panel-body"><pre class="json">${esc(JSON.stringify(feeds, null, 2))}</pre></div>
      </section>
    `;
  }

  function renderPresenceSvg(series) {
    const pts = (series || []).filter((p) => p && Number.isFinite(Number(p.members)));
    if (pts.length === 0) {
      return `<div class="muted" style="padding:1rem 0;">Пока нет точек — данные собираются каждые 15 мин.</div>`;
    }
    const W = 680;
    const H = 200;
    const padL = 42;
    const padR = 42;
    const padT = 18;
    const padB = 28;
    const iw = W - padL - padR;
    const ih = H - padT - padB;
    const membersVals = pts.map((p) => Number(p.members));
    const onlinePts = pts.map((p, i) => ({ i, v: p.online == null ? null : Number(p.online) })).filter((x) => x.v != null && Number.isFinite(x.v));
    const mMin = Math.min(...membersVals);
    const mMax = Math.max(...membersVals);
    const mLo = Math.max(0, mMin - Math.max(1, Math.round((mMax - mMin) * 0.2)));
    const mHi = Math.max(mLo + 2, mMax + Math.max(1, Math.round((mMax - mMin) * 0.2)));
    const oVals = onlinePts.map((x) => x.v);
    const oHi = oVals.length ? Math.max(1, ...oVals) * 1.15 : 10;
    const xPos = (idx) => (pts.length === 1 ? padL + iw / 2 : padL + (idx / (pts.length - 1)) * iw);
    const yMem = (v) => padT + ih - ((v - mLo) / (mHi - mLo)) * ih;
    const yOnl = (v) => padT + ih - (v / oHi) * ih;
    const memLine = pts.map((p, i) => `${xPos(i).toFixed(1)},${yMem(Number(p.members)).toFixed(1)}`).join(" ");
    const onlLine = onlinePts.map((x) => `${xPos(x.i).toFixed(1)},${yOnl(x.v).toFixed(1)}`).join(" ");
    const onlArea = onlinePts.length > 1
      ? `${xPos(onlinePts[0].i).toFixed(1)},${(padT + ih).toFixed(1)} ${onlLine} ${xPos(onlinePts[onlinePts.length - 1].i).toFixed(1)},${(padT + ih).toFixed(1)}`
      : "";
    const gridYs = [0, 0.5, 1].map((f) => padT + ih * f);
    const firstAt = shortTime(pts[0].at);
    const lastAt = shortTime(pts[pts.length - 1].at);
    return `
      <svg viewBox="0 0 ${W} ${H}" style="width:100%;height:auto;display:block;background:#090b0e;border:1px solid var(--border);border-radius:var(--r);">
        ${gridYs.map((y) => `<line x1="${padL}" y1="${y.toFixed(1)}" x2="${W - padR}" y2="${y.toFixed(1)}" stroke="#1f2630" stroke-width="1"/>`).join("")}
        ${onlArea ? `<polygon points="${onlArea}" fill="rgba(53,194,164,0.14)"/>` : ""}
        <polyline points="${memLine}" fill="none" stroke="var(--accent-2)" stroke-width="2" stroke-dasharray="4,3"/>
        ${onlinePts.length > 1 ? `<polyline points="${onlLine}" fill="none" stroke="var(--accent)" stroke-width="2.2"/>` : ""}
        ${onlinePts.length === 1 ? `<circle cx="${xPos(onlinePts[0].i).toFixed(1)}" cy="${yOnl(onlinePts[0].v).toFixed(1)}" r="4" fill="var(--accent)"/>` : ""}
        ${pts.length === 1 ? `<circle cx="${xPos(0).toFixed(1)}" cy="${yMem(Number(pts[0].members)).toFixed(1)}" r="4" fill="var(--accent-2)"/>` : ""}
        <text x="${padL - 6}" y="${padT + 4}" fill="var(--accent)" font-size="10" text-anchor="end">${Math.round(oHi)}</text>
        <text x="${padL - 6}" y="${padT + ih}" fill="var(--muted)" font-size="10" text-anchor="end">0</text>
        <text x="${W - padR + 6}" y="${padT + 4}" fill="var(--accent-2)" font-size="10">${Math.round(mHi)}</text>
        <text x="${W - padR + 6}" y="${padT + ih}" fill="var(--muted)" font-size="10">${Math.round(mLo)}</text>
        <text x="${padL}" y="${H - 8}" fill="var(--muted)" font-size="10">${esc(firstAt)}</text>
        <text x="${W - padR}" y="${H - 8}" fill="var(--muted)" font-size="10" text-anchor="end">${esc(lastAt)}</text>
      </svg>
      <div class="muted" style="display:flex;gap:1rem;margin-top:0.45rem;font-size:0.78rem;">
        <span><span style="color:var(--accent);">●</span> Онлайн (левая ось)</span>
        <span><span style="color:var(--accent-2);">┄</span> Участники (правая ось)</span>
      </div>`;
  }

  function renderHourlyOnlineSvg(hourly) {
    const items = hourly || [];
    const maxVal = Math.max(1, ...items.map((x) => Number(x.avg_online || 0)));
    const W = 680;
    const H = 180;
    const padL = 34;
    const padR = 12;
    const padT = 18;
    const padB = 26;
    const iw = W - padL - padR;
    const ih = H - padT - padB;
    const slot = iw / 24;
    const bw = Math.max(6, slot - 5);
    const bars = items.map((item, idx) => {
      const val = item.avg_online == null ? 0 : Number(item.avg_online);
      const bh = item.samples > 0 ? Math.max(2, (val / maxVal) * ih) : 1;
      const x = padL + idx * slot + (slot - bw) / 2;
      const y = padT + ih - bh;
      const fill = item.samples > 0 ? "var(--accent)" : "#252c35";
      const label = idx % 3 === 0 ? `<text x="${(x + bw / 2).toFixed(1)}" y="${H - 8}" fill="var(--muted)" font-size="10" text-anchor="middle">${esc(item.label || String(idx).padStart(2, "0"))}</text>` : "";
      const title = item.samples > 0 ? `${item.label}:00 МСК · ср. онлайн ${val} (n=${item.samples})` : `${item.label}:00 МСК · нет данных`;
      return `<rect x="${x.toFixed(1)}" y="${y.toFixed(1)}" width="${bw.toFixed(1)}" height="${bh.toFixed(1)}" rx="2" fill="${fill}"><title>${esc(title)}</title></rect>${label}`;
    }).join("");
    return `
      <svg viewBox="0 0 ${W} ${H}" style="width:100%;height:auto;display:block;background:#090b0e;border:1px solid var(--border);border-radius:var(--r);">
        <line x1="${padL}" y1="${padT + ih}" x2="${W - padR}" y2="${padT + ih}" stroke="#252c35" stroke-width="1"/>
        <text x="${padL - 6}" y="${padT + 4}" fill="var(--muted)" font-size="10" text-anchor="end">${Math.round(maxVal)}</text>
        <text x="${padL - 6}" y="${padT + ih}" fill="var(--muted)" font-size="10" text-anchor="end">0</text>
        ${bars}
      </svg>`;
  }

  function renderSimpleCountTable(rows, colName, emptyText) {
    const body = (rows || []).map((r) => `
      <tr>
        <td><code>${esc(r.name)}</code></td>
        <td style="text-align:right;"><b>${esc(r.count)}</b></td>
      </tr>`).join("");
    return wrapTable(`<table><thead><tr><th>${esc(colName)}</th><th style="text-align:right;">Событий</th></tr></thead><tbody>${body || `<tr><td colspan="2" class="muted">${esc(emptyText)}</td></tr>`}</tbody></table>`);
  }

  function renderAudienceView(d) {
    if (!d || d.status === "redis_unavailable") {
      view().innerHTML = `<div class="error">Redis недоступен — аналитика аудитории временно не загружается.</div>`;
      return;
    }
    const pv = d.post_views_summary || {};
    const chVal = pv.channel || "";
    const bannerColor = d.views_supported ? "rgba(53,194,164,0.45)" : "rgba(245,184,75,0.45)";
    const topicRows = (d.by_topic || []).map((t) => `
      <tr>
        <td><b>${esc(t.label)}</b>${t.thread_id != null ? ` <span class="muted">(#${esc(t.thread_id)})</span>` : ""}</td>
        <td style="text-align:right;">${esc(t.events)}</td>
        <td style="text-align:right;">${esc(t.unique_users)}</td>
      </tr>`).join("");
    const topicImpactRows = (d.topic_impact_summary || []).map((t) => `
      <tr>
        <td><b>${esc(t.label)}</b>${t.thread_id != null ? ` <span class="muted">(#${esc(t.thread_id)})</span>` : ""}</td>
        <td style="text-align:right;">${esc(t.posts_measured)}/${esc(t.posts_tracked)}</td>
        <td style="text-align:right;">${t.avg_delta_3m == null ? "-" : (t.avg_delta_3m > 0 ? "+" : "") + n(t.avg_delta_3m, 1)}</td>
        <td style="text-align:right;">${t.avg_delta_10m == null ? "-" : (t.avg_delta_10m > 0 ? "+" : "") + n(t.avg_delta_10m, 1)}</td>
        <td style="text-align:right;"><b>${t.avg_peak_delta == null ? "-" : (t.avg_peak_delta > 0 ? "+" : "") + n(t.avg_peak_delta, 1)}</b></td>
        <td style="text-align:right;">${t.positive_spike_pct == null ? "-" : n(t.positive_spike_pct, 0) + "%"}</td>
      </tr>`).join("");
    const catImpactRows = (d.category_impact_summary || []).map((c) => `
      <tr>
        <td><b>${esc(c.label)}</b></td>
        <td style="text-align:right;">${esc(c.posts_measured)}/${esc(c.posts_tracked)}</td>
        <td style="text-align:right;">${c.avg_delta_3m == null ? "-" : (c.avg_delta_3m > 0 ? "+" : "") + n(c.avg_delta_3m, 1)}</td>
        <td style="text-align:right;">${c.avg_delta_10m == null ? "-" : (c.avg_delta_10m > 0 ? "+" : "") + n(c.avg_delta_10m, 1)}</td>
        <td style="text-align:right;"><b>${c.avg_peak_delta == null ? "-" : (c.avg_peak_delta > 0 ? "+" : "") + n(c.avg_peak_delta, 1)}</b></td>
        <td style="text-align:right;">${c.positive_spike_pct == null ? "-" : n(c.positive_spike_pct, 0) + "%"}</td>
      </tr>`).join("");
    const recentImpactRows = (d.recent_post_impacts || []).map((p) => `
      <tr>
        <td>${esc(shortTime(p.at))}</td>
        <td><b>${esc(p.topic_label || "-")}</b></td>
        <td>${esc(p.category_label || p.category)}</td>
        <td class="clip">${esc(p.label || p.ticker || "-")}</td>
        <td style="text-align:right;">${p.baseline_online == null ? "-" : esc(p.baseline_online)}</td>
        <td style="text-align:right;">${p.delta_3m == null ? (p.status === "pending" ? "…" : "-") : (p.delta_3m > 0 ? "+" : "") + esc(p.delta_3m)}</td>
        <td style="text-align:right;">${p.delta_10m == null ? (p.status === "pending" ? "…" : "-") : (p.delta_10m > 0 ? "+" : "") + esc(p.delta_10m)}</td>
        <td style="text-align:right;"><b>${p.peak_delta == null ? "-" : (p.peak_delta > 0 ? "+" : "") + esc(p.peak_delta)}</b></td>
      </tr>`).join("");
    const memRows = (d.recent_membership_events || []).map((e) => `
      <tr>
        <td>${esc(shortTime(e.at))}</td>
        <td>${badge(e.event_type === "join" ? "Вступил" : "Вышел", e.event_type === "join" ? "b-high" : "b-low")}</td>
        <td><code>${esc(e.user_hash || "-")}</code></td>
      </tr>`).join("");
    const postRows = (pv.posts || []).map((p) => {
      const safeUrl = typeof p.url === "string" && p.url.startsWith("https://t.me/") ? p.url : "";
      const link = safeUrl ? `<a href="${esc(safeUrl)}" target="_blank" rel="noopener noreferrer">${esc(p.post_id)}</a>` : esc(p.post_id);
      return `
        <tr>
          <td>${link}</td>
          <td>${esc(shortTime(p.published_at))}</td>
          <td style="text-align:right;"><b>${esc(p.views)}</b></td>
          <td class="clip">${esc(p.preview || "-")}</td>
        </tr>`;
    }).join("");
    const headerTitle = d.chat_title ? `${d.chat_title}${d.chat_username ? ` (@${d.chat_username})` : ""}` : (d.chat_username ? `@${d.chat_username}` : "Telegram-чат");
    const net24 = Number(d.net_24h || 0);
    const net7 = Number(d.net_7d || 0);
    view().innerHTML = `
      <div class="page-head">
        <div>
          <h1 style="margin:0;">Аудитория TG · ${esc(headerTitle)}</h1>
          <div class="muted" style="margin-top:0.2rem;">Тип: ${esc(d.chat_type || "-")}${d.is_forum ? " (форум с топиками)" : ""} · Обновлено: ${d.updated_at ? esc(shortTime(d.updated_at)) : "-"}</div>
        </div>
        <div style="display:flex;gap:0.5rem;align-items:center;flex-wrap:wrap;">
          <input id="audChannel" placeholder="@broadcast_channel" value="${esc(chVal)}" style="min-width:190px;" />
          <button id="audRefreshBtn" class="primary">Обновить сейчас</button>
        </div>
      </div>
      <section class="panel" style="border-color:${bannerColor};">
        <div class="panel-body">${esc(d.views_note_ru || "")} <span id="audStatus" class="muted"></span></div>
      </section>
      <div class="grid metrics">
        ${miniMetric("Участники", d.members != null ? d.members : "-")}
        ${miniMetric("Онлайн сейчас", d.online != null ? `${d.online}${d.online_pct != null ? ` (${d.online_pct}%)` : ""}` : "-")}
        ${miniMetric("Пик / ср. онлайн 24ч", d.peak_online_24h != null ? `${d.peak_online_24h} / ${n(d.avg_online_24h, 1)}` : "-")}
        ${miniMetric("Δ участников 24ч", `${net24 > 0 ? "+" : ""}${net24} (+${d.joined_24h || 0}/-${d.left_24h || 0})`)}
        ${miniMetric("Δ участников 7д", `${net7 > 0 ? "+" : ""}${net7} (+${d.joined_7d || 0}/-${d.left_7d || 0})`)}
        ${miniMetric("DAU / WAU / MAU", `${d.dau || 0} / ${d.wau || 0} / ${d.mau || 0}`)}
        ${miniMetric("Реакции 24ч / 7д", `${d.reactions_24h || 0} / ${d.reactions_7d || 0}`)}
        ${miniMetric("Клики / команды / сообщ. 24ч", `${d.buttons_24h || 0} / ${d.commands_24h || 0} / ${d.messages_24h || 0}`)}
        ${miniMetric("Профили / Брокер-токены", `${d.trader_profiles || 0} / ${d.connected_broker_users || 0}`)}
        ${miniMetric("Ср. просмотры / ERR%", pv.avg_views != null ? `${n(pv.avg_views, 0)}${pv.err_pct != null ? ` (${n(pv.err_pct, 1)}%)` : ""}` : "Нет канала")}
      </div>
      <div class="detail-grid">
        <section class="panel">
          <div class="panel-head"><h2>Онлайн и число участников (динамика)</h2></div>
          <div class="panel-body">${renderPresenceSvg(d.presence_series)}</div>
        </section>
        <section class="panel">
          <div class="panel-head"><h2>Профиль онлайна по часам (МСК, 30д)</h2></div>
          <div class="panel-body">${renderHourlyOnlineSvg(d.hourly_online_msk)}</div>
        </section>
      </div>
      <div class="grid grid-3">
        <section class="panel">
          <div class="panel-head"><h2>Топ кнопок (7д)</h2></div>
          <div class="panel-body">${d.feedback_buttons?.window_7d ? `<div class="muted" style="font-size:12px;margin-bottom:8px;">Фидбек 7д: 👍 Взял ${n(d.feedback_buttons.window_7d.take || 0, 0)} · 👀 Слежу ${n(d.feedback_buttons.window_7d.watch || 0, 0)} · 👎 Шум ${n(d.feedback_buttons.window_7d.noise || 0, 0)} (уник. ${n(d.feedback_buttons.window_7d.unique_users || 0, 0)})</div>` : ""}${renderSimpleCountTable(d.top_buttons, "Кнопка", "Пока нет кликов")}</div>
        </section>
        <section class="panel">
          <div class="panel-head"><h2>Топ команд (7д)</h2></div>
          <div class="panel-body">${renderSimpleCountTable(d.top_commands, "Команда", "Пока нет команд")}</div>
        </section>
        <section class="panel">
          <div class="panel-head"><h2>Топ тикеров (7д)</h2></div>
          <div class="panel-body">${renderSimpleCountTable(d.top_tickers, "Тикер", "Пока нет запросов")}</div>
        </section>
      </div>
      <div class="detail-grid">
        <section class="panel">
          <div class="panel-head"><h2>Реакция «тихой» аудитории по топикам (+3м / +10м, 14д)</h2></div>
          <div class="panel-body">${wrapTable(`<table><thead><tr><th>Топик</th><th style="text-align:right;">Замер/Всего</th><th style="text-align:right;">Δ +3м</th><th style="text-align:right;">Δ +10м</th><th style="text-align:right;">Пик Δ</th><th style="text-align:right;">В плюс</th></tr></thead><tbody>${topicImpactRows || `<tr><td colspan="6" class="muted">Копим первые замеры после публикаций…</td></tr>`}</tbody></table>`)}</div>
        </section>
        <section class="panel">
          <div class="panel-head"><h2>Реакция по типу поста (+3м / +10м, 14д)</h2></div>
          <div class="panel-body">${wrapTable(`<table><thead><tr><th>Тип поста</th><th style="text-align:right;">Замер/Всего</th><th style="text-align:right;">Δ +3м</th><th style="text-align:right;">Δ +10м</th><th style="text-align:right;">Пик Δ</th><th style="text-align:right;">В плюс</th></tr></thead><tbody>${catImpactRows || `<tr><td colspan="6" class="muted">Копим первые замеры после публикаций…</td></tr>`}</tbody></table>`)}</div>
        </section>
      </div>
      <section class="panel">
        <div class="panel-head"><h2>Последние публикации и всплеск онлайна</h2></div>
        <div class="panel-body">${wrapTable(`<table><thead><tr><th>Время</th><th>Топик</th><th>Тип</th><th>Пост</th><th style="text-align:right;">База</th><th style="text-align:right;">Δ +3м</th><th style="text-align:right;">Δ +10м</th><th style="text-align:right;">Пик Δ</th></tr></thead><tbody>${recentImpactRows || `<tr><td colspan="8" class="muted">Замеров после публикаций пока нет — они появятся автоматически через 3–10 мин после следующего поста бота.</td></tr>`}</tbody></table>`)}</div>
      </section>
      <div class="detail-grid">
        <section class="panel">
          <div class="panel-head"><h2>Активность по топикам (7д)</h2></div>
          <div class="panel-body">${wrapTable(`<table><thead><tr><th>Топик</th><th style="text-align:right;">Событий</th><th style="text-align:right;">Уник.</th></tr></thead><tbody>${topicRows || `<tr><td colspan="3" class="muted">Пока нет событий</td></tr>`}</tbody></table>`)}</div>
        </section>
        <section class="panel">
          <div class="panel-head"><h2>Последние входы / выходы</h2></div>
          <div class="panel-body">${wrapTable(`<table><thead><tr><th>Время</th><th>Событие</th><th>Пользователь (hash)</th></tr></thead><tbody>${memRows || `<tr><td colspan="3" class="muted">Пока нет переходов</td></tr>`}</tbody></table>`)}</div>
        </section>
      </div>
      <section class="panel">
        <div class="panel-head"><h2>Просмотры постов broadcast-канала${chVal ? ` (@${esc(chVal)})` : ""}</h2></div>
        <div class="panel-body">
          ${pv.posts_count ? `<div class="muted" style="margin-bottom:0.5rem;">Постов: ${esc(pv.posts_count)} · Ср.: ${n(pv.avg_views, 1)} · Медиана: ${n(pv.median_views, 1)} · Макс.: ${esc(pv.max_views)} · ERR: ${pv.err_pct != null ? `${n(pv.err_pct, 1)}%` : "-"}</div>` : ""}
          ${wrapTable(`<table><thead><tr><th>Пост</th><th>Опубликовано</th><th style="text-align:right;">Просмотры</th><th>Превью</th></tr></thead><tbody>${postRows || `<tr><td colspan="4" class="muted">Укажите публичный @broadcast_channel выше и нажмите «Обновить сейчас», чтобы подтянуть просмотры постов.</td></tr>`}</tbody></table>`)}
        </div>
      </section>
    `;
    const btn = document.getElementById("audRefreshBtn");
    if (btn) {
      btn.addEventListener("click", async () => {
        const chInput = document.getElementById("audChannel");
        const statusEl = document.getElementById("audStatus");
        btn.disabled = true;
        if (statusEl) statusEl.textContent = "· Обновление…";
        try {
          const fresh = await api("/admin/api/audience/refresh", {
            method: "POST",
            headers: { "Content-Type": "application/json" },
            body: JSON.stringify({ broadcast_channel: chInput ? chInput.value.trim() : "" }),
          });
          renderAudienceView(fresh);
        } catch (err) {
          btn.disabled = false;
          if (statusEl) statusEl.textContent = `· Ошибка: ${err.message || err}`;
        }
      });
    }
  }

  async function pageAudience() {
    showLoading("Аудитория TG");
    const hours = Math.max(1, Math.round(Number(state.minutes || 10080) / 60));
    const data = await api("/admin/api/audience" + params({ hours }));
    renderAudienceView(data);
  }

  async function loadCurrent() {
    const r = route();
    const active = r.name === "signal" ? "signals" : r.name === "instrument" ? "instruments" : (
      nav.some((x) => x[0] === r.name) ? r.name : "triage"
    );
    renderShell(active);
    if (!state.token) {
      authEmpty();
      return;
    }
    try {
      if (r.name === "signals") await pageSignals();
      else if (r.name === "radar") await pageRadar();
      else if (r.name === "shadow") await pageShadow();
      else if (r.name === "swing-lab") await pageSwingLab();
      else if (r.name === "pulse") await pagePulse();
      else if (r.name === "audience") await pageAudience();
      else if (r.name === "status") await pageStatus();
      else if (r.name === "delivery") await pageDelivery();
      else if (r.name === "calibration") await pageCalibration();
      else if (r.name === "feedback") await pageFeedback();
      else if (r.name === "instruments") await pageInstruments();
      else if (r.name === "accuracy") await pageAccuracy();
      else if (r.name === "settings") await pageSettings();
      else if (r.name === "signal") await pageSignal(r.params.get("id"));
      else if (r.name === "instrument") await pageInstrument(r.params.get("id"));
      else await pageTriage();
    } catch (err) {
      showError(err);
    }
  }

  window.addEventListener("hashchange", () => {
    state.offset = 0;
    loadCurrent();
  });
  setInterval(() => {
    if (!state.auto || !state.token) return;
    const rn = route().name;
    if (rn === "signal") return;
    if (rn === "shadow") {
      const ae = document.activeElement;
      const typing = ae && view() && view().contains(ae) && (ae.tagName === "INPUT" || ae.tagName === "SELECT" || ae.tagName === "TEXTAREA");
      if (typing || state.shadowUi.shadow.selected.size > 0 || state.shadowUi.live.selected.size > 0) return;
    }
    loadCurrent();
  }, 30000);
  loadCurrent();
})();
