// 告警解除演练台前端：轮询 /api/state 渲染，操作走 POST JSON 接口。
const $ = (id) => document.getElementById(id);

async function api(path, body) {
  const opts = { method: "POST", headers: { "Content-Type": "application/json" } };
  if (body !== undefined) opts.body = JSON.stringify(body);
  const resp = await fetch(path, opts);
  const data = await resp.json().catch(() => ({}));
  if (!resp.ok) {
    alert(data.error || `请求失败：${resp.status}`);
    throw new Error(data.error || resp.status);
  }
  return data;
}

function verdictText(v) {
  return { alarm: "告警中", ok: "正常 / 已解除", pending: "待判断" }[v] || v;
}

function render(state) {
  // 顶部与判定卡
  $("hdr-instance").textContent = state.active_instance;
  $("round-id").textContent = state.current_round_id;
  $("round-instance").textContent = state.round.instance;
  $("round-reason").textContent = `（${state.round.reason}，${state.round.started_at} 开始）`;
  $("verdict").textContent = verdictText(state.round.verdict);

  const badge = $("alarm-badge");
  badge.className = "badge " + (state.alarm_active ? "alarm" : "ok");
  badge.textContent = state.alarm_active ? "告警中" : "无告警";

  if (state.round.last_rate !== null) {
    const pct = (state.round.last_rate * 100).toFixed(2);
    $("rate-line").textContent =
      `（最近增量错误率 ${pct}%，阈值 ${(state.threshold * 100).toFixed(0)}%）`;
  } else {
    $("rate-line").textContent = "（本轮尚无有效增量判定）";
  }
  $("inflight-line").textContent = state.in_flight
    ? `抓取 #${state.round.in_flight_id} 在途，本轮不能再发起抓取`
    : "无在途抓取，可发起抓取";
  $("btn-scrape").disabled = state.in_flight;

  // 诊断摘要（只读 /diagnostics，不触发抓取）
  const diag = state.diagnostics;
  if (diag) {
    let txt = `已受理 ${diag.accepted} · 成功 ${diag.success} · 失败 ${diag.failure}`
      + ` · 过期 ${diag.expired} · 在途（当前轮 ${diag.in_flight_current}`
      + ` / 旧轮 ${diag.in_flight_stale}）`;
    if (!diag.identity_ok) txt += " ⚠ 计数不闭合";
    $("diag-summary").textContent = txt;
  }

  // 实例计数面板
  const panels = $("instance-panels");
  panels.innerHTML = "";
  for (const inst of ["A", "B"]) {
    const d = state.instances[inst];
    const active = inst === state.active_instance;
    const div = document.createElement("div");
    div.className = "instance-panel" + (active ? " active" : "");
    div.innerHTML = `
      <h3>实例 ${inst} ${active ? '<span class="tag">当前占用 /metrics</span>' : ""}</h3>
      <div class="counters">requests_total = <strong>${d.requests_total}</strong>
        ，failures_total = <strong>${d.failures_total}</strong></div>
      <div class="incr-row">
        <label>请求 +<input type="number" min="1" value="100" id="req-${inst}"></label>
        <label>失败 +<input type="number" min="0" value="0" id="fail-${inst}"></label>
        <button data-inst="${inst}" class="btn-incr">增加计数</button>
      </div>`;
    panels.appendChild(div);
  }
  document.querySelectorAll(".btn-incr").forEach((btn) => {
    btn.addEventListener("click", async () => {
      const inst = btn.dataset.inst;
      const requests = parseInt($(`req-${inst}`).value, 10) || 0;
      const failures = parseInt($(`fail-${inst}`).value, 10) || 0;
      await api("/api/incr", { instance: inst, requests, failures: failures });
      refresh();
    });
  });

  // 故障开关状态
  const parts = [];
  if (state.pending_delay > 0) parts.push(`延迟 ${state.pending_delay}s`);
  if (state.pending_fail) parts.push("回包 500");
  $("fault-state").textContent = parts.length ? `待生效：${parts.join("，")}` : "无待生效开关";

  // 抓取记录表
  const tbody = $("scrape-tbody");
  tbody.innerHTML = "";
  for (const s of state.scrapes) {
    const tr = document.createElement("tr");
    let pillClass = s.status;
    let pillText = { in_flight: "在途", success: "成功", failed: "失败" }[s.status];
    if (s.stale) { pillClass = "stale"; pillText = "已丢弃（迟到回包）"; }
    const m = s.metrics || {};
    tr.innerHTML = `
      <td>${s.scrape_id}</td>
      <td>${s.round_id}${s.round_id === state.current_round_id ? "" : "（旧轮）"}</td>
      <td>${s.instance}${m.instance_label ? ` / 标签${m.instance_label}` : ""}</td>
      <td><span class="pill ${pillClass}">${pillText}</span></td>
      <td>${s.http_status ?? "—"}</td>
      <td>${m.requests_total ?? "—"}</td>
      <td>${m.failures_total ?? "—"}</td>
      <td>${s.elapsed_ms !== null ? s.elapsed_ms + " ms" : "—"}</td>
      <td>${s.started_at} → ${s.finished_at || "…"}${s.error ? `<br><span class="muted">${s.error}</span>` : ""}</td>`;
    if (s.stale) tr.classList.add("stale");
    tbody.appendChild(tr);
  }

  // 日志
  $("log-list").innerHTML = state.logs
    .map((l) => `<li><span class="t">${l.time}</span><span class="lv ${l.level}">${
      { info: "信息", warn: "注意", error: "告警" }[l.level] || l.level
    }</span><span>${l.message}</span></li>`)
    .join("");
}

async function refresh() {
  try {
    const state = await (await fetch("/api/state")).json();
    render(state);
  } catch (err) {
    console.error(err);
  }
}

$("btn-scrape").addEventListener("click", async () => {
  await api("/api/scrape");
  refresh();
});
$("btn-switch").addEventListener("click", async () => {
  await api("/api/switch", {});
  refresh();
});
$("btn-reset").addEventListener("click", async () => {
  if (!confirm("确认清零计数、清除告警并回到实例 A？")) return;
  await api("/api/reset");
  refresh();
});
$("btn-delay").addEventListener("click", async () => {
  const seconds = parseFloat($("delay-seconds").value);
  await api("/api/delay", { seconds });
  refresh();
});
$("btn-fail").addEventListener("click", async () => {
  await api("/api/fail");
  refresh();
});
$("btn-clear-faults").addEventListener("click", async () => {
  await api("/api/clear-faults");
  refresh();
});

// 在途抓取时加快轮询，平时 2s 一次
setInterval(refresh, 2000);
refresh();
