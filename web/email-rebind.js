(() => {
  const byId = (id) => document.getElementById(id);
  const escapeHtml = (value) => String(value ?? "").replace(/[&<>"']/g, (char) => ({"&":"&amp;","<":"&lt;",">":"&gt;","\"":"&quot;","'":"&#39;"})[char]);
  const labels = {
    queued: "排队中", running: "进行中", stopped: "已停止", done: "换绑成功",
    changed_no_at: "已换绑，AT 待刷新", failed: "失败", needs_review: "需核对",
  };
  const stages = {
    queued: "排队", account: "读取账号", eligibility: "资格检查", mailbox: "预留邮箱",
    begin: "发送验证码", otp: "等待验证码", verify: "提交验证", database: "同步数据库",
    relogin: "重新登录", begin_pending: "发码待核对", verified: "成功待同步", done: "完成",
  };
  const displayTime = (value) => {
    const date = new Date(value || "");
    return Number.isNaN(date.getTime()) ? "—" : date.toLocaleString("zh-CN", {timeZone:"Asia/Shanghai", hour12:false});
  };
  let busy = false;
  let timer = null;
  let stockAvailable = null;

  async function loadStock() {
    try {
      const pool = await request("/api/pool?mail_type=icloud_api");
      const primary = Number(pool.primary_available || 0);
      const split = Number(pool.split_available || 0);
      stockAvailable = pool.capacity_loading ? null : primary + split;
      byId("email-rebind-stock").textContent = pool.capacity_loading
        ? "新邮箱库存刷新中"
        : `未使用新邮箱 ${stockAvailable} 个`;
      byId("email-rebind-start").disabled = stockAvailable === 0;
    } catch (error) {
      stockAvailable = null;
      byId("email-rebind-stock").textContent = `库存读取失败：${error.message}`;
    }
  }

  async function request(path, options = {}) {
    const response = await fetch(path, {
      ...options,
      headers: {"Content-Type":"application/json", ...(options.headers || {})},
      cache: "no-store",
    });
    const data = await response.json().catch(() => ({}));
    if (!response.ok) throw new Error(data.detail || `HTTP ${response.status}`);
    return data;
  }

  async function refresh() {
    if (busy) return;
    busy = true;
    try {
      const state = await request("/api/email-rebind/status");
      const rows = Array.isArray(state.rows) ? state.rows : [];
      const prior = (Array.isArray(state.pending) ? state.pending : []).filter((row) => !rows.some((active) => active.old_email === row.old_email));
      const live = rows.concat(prior.map((row) => ({...row, status: "needs_review", message: row.stage === "verified" ? "上游已确认成功，可点击重试索引同步恢复数据库" : "发码或验证结果待人工核对"})));
      byId("email-rebind-log").innerHTML = live.length
        ? live.map((row) => `<article class="email-rebind-log-entry ${escapeHtml(row.status)}"><div class="email-rebind-log-entry-head"><span>${escapeHtml(displayTime(row.updated_at))}</span><b>${escapeHtml(stages[row.stage] || row.stage || "状态更新")}</b></div><strong>${escapeHtml(row.old_email)} → ${escapeHtml(row.new_email || "尚未分配新邮箱")}</strong><p>${escapeHtml(row.message || labels[row.status] || row.status)}</p></article>`).join("")
        : '<p class="empty">尚无换绑日志</p>';
      const history = Array.isArray(state.history) ? state.history : [];
      const pendingHistory = prior.filter((row) => !history.some((item) => item.old_email === row.old_email && item.new_email === row.new_email))
        .map((row) => ({...row, status:"needs_review", finished_at:row.updated_at, message:row.stage === "verified" ? "上游已确认成功，等待索引同步" : "发码或验证结果待人工核对"}));
      const records = pendingHistory.concat(history);
      byId("email-rebind-rows").innerHTML = records.length
        ? records.map((row) => `<tr><td>${escapeHtml(displayTime(row.finished_at))}</td><td>${escapeHtml(row.old_email)}</td><td>${escapeHtml(row.new_email || "—")}</td><td>${escapeHtml(labels[row.status] || row.status)}</td><td>${escapeHtml(row.message)}</td></tr>`).join("")
        : '<tr><td colspan="5" class="empty">尚无换绑记录</td></tr>';
      byId("email-rebind-start").disabled = !!state.running || stockAvailable === 0;
      byId("email-rebind-stop").disabled = !state.running || !!state.stopping;
      if (state.running && !timer) timer = setInterval(refresh, 2000);
      if (!state.running && timer) { clearInterval(timer); timer = null; }
    } catch (error) {
      byId("email-rebind-message").textContent = `状态读取失败：${error.message}`;
    } finally { busy = false; }
  }

  async function action(path, body) {
    const message = byId("email-rebind-message");
    message.textContent = "提交中…";
    try {
      const result = await request(path, {method:"POST", body: JSON.stringify(body || {})});
      message.textContent = result.message || (path.endsWith("reconcile") ? `已同步 ${result.completed} 条索引` : "已提交");
      await refresh();
    } catch (error) { message.textContent = error.message; }
  }

  byId("email-rebind-start").addEventListener("click", () => action("/api/email-rebind/start", {emails: byId("email-rebind-input").value}));
  byId("email-rebind-refresh-stock").addEventListener("click", loadStock);
  byId("email-rebind-stop").addEventListener("click", () => action("/api/email-rebind/stop"));
  byId("email-rebind-reconcile").addEventListener("click", () => action("/api/email-rebind/reconcile"));
  window.emailRebindPage = {activate: async () => { await loadStock(); await refresh(); }};
})();
