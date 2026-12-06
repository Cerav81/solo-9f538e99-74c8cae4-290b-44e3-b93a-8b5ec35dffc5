const $ = (id) => document.getElementById(id);

const PHASE_TEXT = {
  idle: "初始（未开始）",
  migrating: "迁槽进行中",
  committed: "已提交切换",
  verifying: "待核对",
};

let verifyPollTimer = null;

function renderVerification(status) {
  const banner = $("verify-banner");
  const detail = $("verify-detail");
  const v = status.verification || {};
  const pending = v.state === "pending";
  const unchecked = v.state === "unchecked" || !v.state;

  banner.classList.remove("hidden", "ok", "pending", "checking");
  detail.classList.add("hidden");
  detail.innerHTML = "";

  if (pending) {
    banner.classList.add("pending");
    const problems = (v.blocking || []).map((p) => `<li>${escapeHtml(p)}</li>`).join("");
    banner.innerHTML =
      `<strong>⚠ 待核对：</strong>${escapeHtml(v.reason_text || "集群状态无法核对")}` +
      `<span class="dim">　搬键与提交已临时拒绝；批量 GET 不受影响，仍按输入时限逐键返回。</span>` +
      (problems ? `<ul class="verify-problems">${problems}</ul>` : "");
    if (problems) {
      detail.classList.remove("hidden");
      detail.innerHTML = `<div class="dim">各节点报告：</div>` + renderNodeReports(v);
    }
    scheduleVerifyPolling(true);
  } else if (unchecked) {
    banner.classList.add("checking");
    banner.innerHTML = `<strong>正在只读核对 Redis 槽归属与样例键位置…</strong>`;
    scheduleVerifyPolling(false);
  } else {
    banner.classList.add("ok");
    const owner = status.owner && status.owner !== "unknown" ? status.owner : "?";
    const at = v.checked_at ? new Date(v.checked_at * 1000).toLocaleTimeString() : "";
    banner.innerHTML =
      `<strong>✓ 核对一致</strong>　槽 ${status.slot} 归属 <b>${escapeHtml(owner)}</b>` +
      `　<span class="dim">两个样例键位置已按 Redis 实际状态恢复进度${at ? " · " + at : ""}</span>`;
    const rows = renderNodeReports(v);
    if (rows) {
      detail.classList.remove("hidden");
      detail.innerHTML = rows;
    }
    scheduleVerifyPolling(false);
  }
}

function renderNodeReports(v) {
  const nodes = v.nodes || {};
  const names = Object.keys(nodes);
  if (!names.length) return "";
  const items = names.map((name) => {
    const r = nodes[name] || {};
    const owner = r.owner_id
      ? (v.id_to_name && v.id_to_name[r.owner_id]) || r.owner_addr || r.owner_id.slice(0, 8)
      : "—";
    const keyStateText = { present: "在本节点", absent: "不在本节点", redirect: "重定向", error: "探测错误" };
    const keys = Object.entries(r.key_checks || {})
      .map(([k, c]) => `${escapeHtml(k)}:${keyStateText[c.state] || c.state}`)
      .join("，");
    const state = r.reachable
      ? `<span class="verify-ok">可达</span>`
      : `<span class="verify-bad">不可达</span>`;
    const err = r.error ? ` <span class="error-text">${escapeHtml(r.error)}</span>` : "";
    return `<div class="verify-node"><b>${escapeHtml(name)}</b> ${state} ` +
      `<span class="dim">${escapeHtml(r.endpoint || "")}</span> · 归属 ${escapeHtml(String(owner))}` +
      (keys ? ` · <span class="dim">${keys}</span>` : "") + err + `</div>`;
  }).join("");
  return `<div class="verify-nodes">${items}</div>`;
}

function escapeHtml(s) {
  return String(s == null ? "" : s).replace(/[&<>"']/g, (c) => ({
    "&": "&amp;", "<": "&lt;", ">": "&gt;", '"': "&quot;", "'": "&#39;",
  }[c]));
}

function scheduleVerifyPolling(active) {
  if (verifyPollTimer) {
    clearInterval(verifyPollTimer);
    verifyPollTimer = null;
  }
  if (active) {
    // While the cluster cannot be verified, retry the read-only check so the
    // page recovers by itself once the node is back; the button also retries.
    verifyPollTimer = setInterval(() => refresh({ quiet: true }), 4000);
  }
}

function renderStatus(status) {
  $("phase").textContent = PHASE_TEXT[status.phase] || status.phase;
  $("phase").className = "pill " + status.phase;
  $("slot").textContent = status.slot;
  $("owner").textContent = status.owner;
  $("timeout").textContent = status.read_timeout_ms + " ms";

  renderVerification(status);

  const nodes = $("nodes");
  nodes.innerHTML = "";
  const pending = (status.verification || {}).state === "pending";
  for (const [name, addr] of Object.entries(status.nodes)) {
    const div = document.createElement("div");
    div.className = "node" + (status.owner === name && !pending ? " owner" : "");
    div.innerHTML = `<strong>${name}</strong> <span class="dim">${addr}</span>`;
    nodes.appendChild(div);
  }

  const positions = (status.verification && status.verification.key_positions) || {};
  const nodesReport = (status.verification && status.verification.nodes) || {};
  const keys = $("keys");
  keys.innerHTML = "";
  for (const key of status.sample_keys) {
    const li = document.createElement("li");
    const copied = status.copied.includes(key);
    let label = key;
    if (pending) {
      label += "  · 位置待核对";
    } else if (copied) {
      const pos = positions[key];
      let where = status.target;
      if (pos && pos.present_on) {
        where = pos.present_on;
      } else {
        const rep = Object.values(nodesReport).find((r) =>
          (r.key_checks || {})[key] && r.key_checks[key].state === "present");
        if (rep) where = rep.name;
      }
      label += `  ✔ 已搬至 ${where}`;
    } else {
      label += "  · 未搬（在 " + status.source + "）";
    }
    li.textContent = label;
    if (copied) li.classList.add("copied");
    if (pending) li.classList.add("pending-key");
    keys.appendChild(li);
  }

  const log = $("log");
  log.innerHTML = "";
  for (const line of status.migration_log.slice().reverse()) {
    const li = document.createElement("li");
    li.textContent = line;
    log.appendChild(li);
  }

  // Server-derived gates: pending verification blocks every mutation.
  $("btn-commit").disabled = !status.can_commit;
  $("btn-migrate").disabled = !status.can_migrate;
  $("btn-verify").disabled = false;
  // Keep whatever budget the user typed; only adopt the server default on first load.
  if (!$("timeout-input").dataset.touched) {
    $("timeout-input").value = status.read_timeout_ms;
  }
}

async function refresh(options = {}) {
  if (!options.quiet) {
    const btn = $("btn-verify");
    if (btn) { btn.disabled = true; btn.textContent = "核对中…"; }
  }
  try {
    const res = await fetch("/api/status");
    renderStatus(await res.json());
  } catch (err) {
    const banner = $("verify-banner");
    banner.classList.remove("hidden", "ok");
    banner.classList.add("pending");
    banner.innerHTML = `<strong>⚠ 待核对：</strong>无法连接 Web 状态接口（${escapeHtml(err.message)}）`;
  } finally {
    if (!options.quiet) {
      const btn = $("btn-verify");
      if (btn) { btn.disabled = false; btn.textContent = "重新核对"; }
    }
  }
}

async function postJSON(url, body) {
  const res = await fetch(url, {
    method: "POST",
    headers: { "Content-Type": "application/json" },
    body: JSON.stringify(body || {}),
  });
  return res.json();
}

function hopsCell(hops, servedBy) {
  const wrap = document.createElement("div");
  wrap.className = "hops";
  if (!hops.length) {
    const tag = document.createElement("span");
    tag.className = "hop direct";
    tag.textContent = "直达 " + (servedBy || "?");
    wrap.appendChild(tag);
  }
  for (const hop of hops) {
    const kind = hop.split(" ")[0];
    const tag = document.createElement("span");
    tag.className = "hop " + (kind === "ASK" || kind === "ASKING" || kind === "MOVED" ? kind : "direct");
    tag.textContent = hop;
    wrap.appendChild(tag);
  }
  if (hops.length && servedBy) {
    const tag = document.createElement("span");
    tag.className = "hop direct";
    tag.textContent = "读于 " + servedBy;
    wrap.appendChild(tag);
  }
  return wrap;
}

function renderRead(payload) {
  const summary = $("summary");
  summary.classList.remove("hidden");
  if (!payload.ok) {
    summary.innerHTML = `<span class="error-text">${payload.error || "请求失败"}</span>`;
    $("results").classList.add("hidden");
    return;
  }
  const s = payload.summary;
  summary.innerHTML = [
    `共 <b>${s.requested}</b> 键`,
    `命中 <b>${s.hit}</b>`,
    `不存在 <b>${s.miss}</b>`,
    `超时 <b>${s.timeout}</b>`,
    `错误 <b>${s.error}</b>`,
    `新开连接 <b>${s.connections}</b>`,
    `同槽 <b>${s.distinct_slots.map((v) => "slot " + v).join(" / ")}</b>`,
    `耗时 <b>${s.elapsed_ms}</b> ms`,
    `时限 <b>${s.timeout_ms}</b> ms`,
  ].join(" | ");

  const tbody = $("results").querySelector("tbody");
  tbody.innerHTML = "";
  for (const r of payload.results) {
    const tr = document.createElement("tr");

    const keyTd = document.createElement("td");
    keyTd.textContent = r.key;

    const slotTd = document.createElement("td");
    slotTd.textContent = r.slot;

    const statusTd = document.createElement("td");
    const badge = document.createElement("span");
    badge.className = "badge " + r.status;
    badge.textContent = { hit: "命中", miss: "不存在", timeout: "超时", error: "错误" }[r.status] || r.status;
    statusTd.appendChild(badge);

    const valueTd = document.createElement("td");
    if (r.status === "hit") {
      valueTd.innerHTML = `<span class="value">${String(r.value).replace(/[<&]/g, (c) => ({ "<": "&lt;", "&": "&amp;" }[c]))}</span>`;
    } else if (r.status === "miss") {
      valueTd.innerHTML = '<span class="dim">(nil)</span>';
    } else {
      valueTd.innerHTML = `<span class="error-text">${r.error || "已超过总时限"}</span>`;
    }

    const hopsTd = document.createElement("td");
    hopsTd.appendChild(hopsCell(r.hops, r.served_by));

    const connTd = document.createElement("td");
    connTd.textContent = r.connections;

    tr.append(keyTd, slotTd, statusTd, valueTd, hopsTd, connTd);
    tbody.appendChild(tr);
  }
  $("results").classList.remove("hidden");
  if (payload.status) renderStatus(payload.status);
}

$("read-form").addEventListener("submit", async (event) => {
  event.preventDefault();
  const raw = $("keys-input").value;
  const keys = raw.split(/[\n,]/).map((k) => k.trim()).filter(Boolean);
  const timeout = Number($("timeout-input").value) || 1500;
  renderRead(await postJSON("/api/read", { keys, timeout_ms: timeout }));
});

$("timeout-input").addEventListener("input", (event) => {
  event.target.dataset.touched = "1";
});

$("btn-verify").addEventListener("click", () => refresh());

$("btn-migrate").addEventListener("click", async () => {
  try {
    const payload = await postJSON("/api/migrate-next");
    if (payload.status) renderStatus(payload.status);
    if (!payload.ok) {
      if (payload.blocked) {
        // Banner already explains the pending verification; draw attention.
        $("verify-banner").scrollIntoView({ behavior: "smooth", block: "center" });
      } else {
        alert("迁移失败: " + payload.error);
      }
    }
  } catch (err) {
    alert("迁移请求失败: " + err.message);
    $("btn-migrate").disabled = false;
  }
});

$("btn-commit").addEventListener("click", async () => {
  try {
    const payload = await postJSON("/api/commit-slot");
    if (payload.status) renderStatus(payload.status);
    if (!payload.ok) {
      if (payload.blocked) {
        $("verify-banner").scrollIntoView({ behavior: "smooth", block: "center" });
      } else {
        alert("提交失败: " + payload.error);
      }
    } else if (payload.warning) {
      alert("提交已执行，但集群核对仍有问题：" + payload.warning);
      refresh();
    }
  } catch (err) {
    alert("提交请求失败: " + err.message);
    $("btn-commit").disabled = false;
  }
});

$("btn-reset").addEventListener("click", async () => {
  const payload = await postJSON("/api/reset");
  if (payload.status) renderStatus(payload.status);
  if (!payload.ok) alert("重置失败: " + payload.error);
});

refresh();
