(() => {
  "use strict";
  let page = 1, total = 0, messageTarget = null, searchTimer, state = "available";
  let loadPending, activeLoadKey = "", loadQueued = false;
  let cdkSupply = {}, cdkBusy = false;
  let checkJob = {}, checkBusy = false, checkPoll = 0;
  function stateTag(slot) {
    if (slot.registration_blocked) return '<span class="pill bad">正在永久删除</span>';
    if (slot.registered && slot.registration_state !== "complete") return '<span class="pill warn">待处理账号</span>';
    if (slot.issue_kind === "supplier_unavailable") return '<span class="pill warn">取件站暂不可用</span>';
    if (slot.pickup_status === "replacement_pending") return '<span class="pill warn">等待售后换新</span>';
    if (slot.issue_kind === "pending_check") return '<span class="pill warn">待复查</span>';
    if (slot.issue_kind === "unavailable") return '<span class="pill bad">凭据失效或停用</span>';
    if (slot.pickup_status === "timeout") return '<span class="pill warn">接码超时</span>';
    if (slot.pickup_quarantined) return '<span class="pill bad">取件不可用</span>';
    const labels = { available: "可用", used: "已使用", in_use: "占用中", failed: "失败", cooldown: "冷却", token_invalid: "凭据失效" };
    return `<span class="pill ${slot.state === "available" ? "ok" : slot.state === "failed" ? "bad" : ""}">${esc(labels[slot.state] || slot.state)}</span>`;
  }
  function slotHTML(slot, primary) {
    const kind = primary && !slot.is_alias ? "主邮箱" : slot.has_usage_record ? "别名邮箱" : "预留别名";
    const time = slot.updated_at ? `更新于 ${esc(timeText(slot.updated_at))}` : "尚无办理记录";
    const reason = slot.reason || slot.pickup_reason || "";
    const autoDeleting = Boolean(slot.registration_blocked || slot.issue_kind === "pending_check" || slot.pickup_status === "timeout");
    const recoveryActions = `${slot.account_saved ? `<button class="btn" data-recovery-action="accounts" data-email="${esc(slot.email)}">查看账号记录</button>` : ""}`;
    return `<div class="mailbox-side ${primary ? "mailbox-primary" : "mailbox-alias"}"><div class="mailbox-kind">${kind}<span>${primary ? "iCloud · " + time : slot.has_usage_record ? "" : "尚未使用"}</span></div><div class="mailbox-email">${esc(slot.email)}</div>${reason ? `<div class="mailbox-reason">${esc(reason)}</div>` : ""}${slot.recovery_hint ? `<div class="mailbox-recovery-hint">${esc(slot.recovery_hint)}</div>` : ""}<div class="mailbox-footer"><div class="mailbox-tags">${stateTag(slot)}${slot.pickup_status === "received" ? '<span class="pill info">已确认收信</span>' : ""}<span class="pill ${slot.registered && slot.registration_state === "complete" ? "ok" : ""}">${esc(slot.registration_label)}</span>${slot.enabled ? "" : '<span class="pill warn">已停用</span>'}</div><div class="mailbox-actions">${recoveryActions}${!autoDeleting && slot.pickup_quarantined ? `<button class="btn mailbox-action" data-action="check" data-email="${esc(slot.email)}" data-ref="${esc(slot.provider_ref)}">直连复查</button>` : ""}${!autoDeleting && slot.can_restore ? `<button class="btn mailbox-action" data-action="restore" data-email="${esc(slot.email)}" data-ref="${esc(slot.provider_ref)}">移回可用</button>` : ""}<button class="btn mailbox-action" data-action="messages" data-email="${esc(slot.email)}" data-ref="${esc(slot.provider_ref)}" aria-label="查看${primary && !slot.is_alias ? "主邮箱" : "别名"}邮件 ${esc(slot.email)}">查看邮件</button></div></div></div>`;
  }
  function isAvailableSlot(slot) {
    return slot.state === "available" && slot.enabled && !slot.registered
      && !slot.registration_blocked && !slot.pickup_quarantined;
  }
  function visibleItem(item) {
    if (state !== "available") return item;
    const slots = [item, ...(item.aliases || [])].filter(isAvailableSlot);
    if (!slots.length) return null;
    const [first, ...rest] = slots;
    return {...first, is_alias: Boolean(first.is_alias || first.email !== item.email), aliases: rest};
  }
  function loadKey() {
    return JSON.stringify([$("mailbox-search").value.trim(), state, page]);
  }
  function load() {
    const key = loadKey();
    if (loadPending) {
      if (key !== activeLoadKey) loadQueued = true;
      return loadPending;
    }
    activeLoadKey = key;
    loadPending = (async () => {
      try {
      const query = new URLSearchParams({ q: $("mailbox-search").value.trim(), state, page: String(page), page_size: "10" });
      const data = await api(`/api/mailboxes/list?${query}`);
      if (key !== loadKey()) { loadQueued = true; return; }
      for (const button of document.querySelectorAll("[data-mailbox-state]")) {
        button.querySelector(".status-count").textContent = data.state_counts?.[button.dataset.mailboxState] ?? "—";
      }
      total = data.total || 0;
      if (page > 1 && (page - 1) * 10 >= total) { page = Math.max(1, Math.ceil(total / 10)); return load(); }
      $("mailbox-count").textContent = state === "available" ? `${total} 组可用未使用邮箱` : `${total} 个 iCloud 邮箱组`;
      const emptyText = !$("mailbox-search").value.trim() && state === "all" ? '暂无邮箱，点击「导入邮箱」添加。' : '没有匹配的邮箱，请调整搜索或状态筛选。';
      $("mailbox-providers").innerHTML = (data.items || []).map(visibleItem).filter(Boolean).map(item => `<article class="mailbox-pair">${slotHTML(item, true)}<div class="mailbox-aliases">${item.aliases?.length ? item.aliases.map(alias => slotHTML(alias, false)).join("") : '<div class="mailbox-no-alias">当前组没有其他可用未使用地址</div>'}</div></article>`).join("") || `<p class="empty">${emptyText}</p>`;
      $("mailbox-pager").hidden = total <= 10;
      $("mailbox-page").textContent = `${page} / ${Math.max(1, Math.ceil(total / 10))}`;
      $("mailbox-prev").disabled = page <= 1;
      $("mailbox-next").disabled = page * 10 >= total;
      } catch (error) {
        if (key === loadKey()) $("mailbox-providers").innerHTML = `<p class="form-error">${esc(error.message)}</p>`;
      } finally {
        loadPending = undefined;
        activeLoadKey = "";
        if (loadQueued) {
          loadQueued = false;
          void load();
        }
      }
    })();
    return loadPending;
  }
  async function messages() {
    if (!messageTarget) return;
    $("mail-message-body").innerHTML = '<p class="empty">正在读取邮件…</p>';
    $("mail-message-note").textContent = "";
    const target = messageTarget;
    $("mail-message-refresh").disabled = true;
    try {
      const data = await api("/api/mailbox/messages", { method: "POST", body: target });
      if (target !== messageTarget) return;
      $("mail-message-note").textContent = data.note || "仅展示取件服务返回的当前邮件，别名邮件按收件人匹配。";
      $("mail-message-body").innerHTML = (data.items || []).map(item => `<article class="message-card"><h3>${esc(item.subject)}</h3><div class="message-meta">${esc(item.sender || "发件人未提供")} · ${esc(item.received_at ? timeText(item.received_at) : "时间未提供")}</div>${item.code ? `<div class="message-code">${esc(item.code)}</div>` : ""}<div class="message-text">${esc(item.text || "暂无邮件正文")}</div></article>`).join("") || '<p class="empty">取件服务当前没有返回可展示的新邮件。</p>';
    } catch (error) { $("mail-message-body").innerHTML = `<p class="form-error">${esc(error.message)}</p>`; }
    finally { $("mail-message-refresh").disabled = false; }
  }
  function renderCdkSupply() {
    $("mailbox-cdk-enabled").checked = Boolean(cdkSupply.enabled);
    $("mailbox-cdk-enabled").disabled = cdkBusy;
    $("btn-mailbox-cdk").disabled = cdkBusy;
    $("mailbox-cdk-save").disabled = cdkBusy;
    $("mailbox-cdk-save").textContent = cdkBusy ? "保存中…" : "保存 CDK";
    const ready = Number(cdkSupply.ready || 0);
    $("mailbox-cdk-toolbar-status").textContent = cdkSupply.running
      ? "正在提取邮箱…"
      : `可用 CDK ${ready}`;
    $("mailbox-cdk-stats").innerHTML = `<span>可用 CDK<strong>${ready}</strong></span>`;
    if (cdkSupply.message && !$("mailbox-cdk-result").textContent) $("mailbox-cdk-result").textContent = cdkSupply.message;
  }
  function renderCheckJob() {
    const running = checkJob.status === "running";
    checkBusy = running;
    $("btn-mailbox-check").disabled = running;
    $("btn-mailbox-check").textContent = running ? "检测中…" : "检测邮箱";
    $("btn-mailbox-delete-unavailable").disabled = running;
    const panel = $("mailbox-check-summary");
    if (!checkJob.status || checkJob.status === "idle") {
      panel.hidden = true;
      return;
    }
    panel.hidden = false;
    const labels = { running: "正在检测", completed: "检测完成", stopped: "检测已停止", failed: "检测失败" };
    panel.innerHTML = `<span class="mailbox-check-stage">${esc(labels[checkJob.status] || checkJob.status)}</span><span>未使用邮箱<strong>${Number(checkJob.done || 0)}/${Number(checkJob.total || 0)}</strong></span><span>物理取件源<strong>${Number(checkJob.source_done || 0)}/${Number(checkJob.source_total || 0)}</strong></span><span>链接可用<strong>${Number(checkJob.available || 0)}</strong></span><span>待换新<strong>${Number(checkJob.replacement_pending || 0)}</strong></span><span>永久不可用<strong>${Number(checkJob.unavailable || 0)}</strong></span><span>暂时异常<strong>${Number(checkJob.temporary || 0)}</strong></span><span>跳过<strong>${Number(checkJob.skipped || 0)}</strong></span>${checkJob.failure_message ? `<span class="form-error">${esc(checkJob.failure_message)}</span>` : ""}`;
  }
  async function loadCheckJob(refresh = false) {
    const previous = checkJob.status;
    const data = await api("/api/mailboxes/check/status");
    checkJob = data.job || {};
    renderCheckJob();
    if (checkJob.status === "running") {
      clearTimeout(checkPoll);
      checkPoll = setTimeout(() => loadCheckJob(true).catch(() => {}), 1500);
    } else if (refresh && previous === "running") {
      await Promise.all([load(), loadPool(), refreshStatus()]);
    }
    return checkJob;
  }
  async function startMailboxCheck() {
    if (checkBusy) return;
    $("btn-mailbox-check").disabled = true;
    try {
      const data = await api("/api/mailboxes/check/start", { method: "POST", body: {} });
      checkJob = data.job || {};
      renderCheckJob();
      await loadCheckJob(true);
    } catch (error) {
      alert(error.message);
      await loadCheckJob().catch(() => {});
    }
  }
  async function loadCdkSupply() {
    const data = await api("/api/mailboxes/cdk");
    cdkSupply = data.supply || {};
    renderCdkSupply();
    return cdkSupply;
  }
  async function saveCdkSupply(codes = "", enabled = $("mailbox-cdk-enabled").checked) {
    if (cdkBusy) return;
    cdkSupply = {...cdkSupply, enabled};
    cdkBusy = true;
    $("mailbox-cdk-error").hidden = true;
    $("mailbox-cdk-result").textContent = "";
    renderCdkSupply();
    try {
      const data = await api("/api/mailboxes/cdk", {method: "PUT", body: {
        enabled,
        codes,
      }});
      cdkSupply = data.supply || {};
      $("mailbox-cdk-codes").value = "";
      $("mailbox-cdk-result").textContent = `已保存，新增 ${cdkSupply.added || 0} 张卡密。`;
      renderCdkSupply();
    } catch (error) {
      $("mailbox-cdk-error").textContent = error.message;
      $("mailbox-cdk-error").hidden = false;
      await loadCdkSupply().catch(() => {});
    } finally {
      cdkBusy = false;
      renderCdkSupply();
    }
  }
  $("mailbox-search").addEventListener("input", () => { clearTimeout(searchTimer); searchTimer = setTimeout(() => { page = 1; load(); }, 250); });
  $("mailbox-status-filters").addEventListener("click", event => {
    const button = event.target.closest("[data-mailbox-state]");
    if (!button) return;
    state = button.dataset.mailboxState;
    for (const item of document.querySelectorAll("[data-mailbox-state]")) item.setAttribute("aria-pressed", String(item === button));
    page = 1;
    load();
  });
  $("mailbox-prev").addEventListener("click", () => { page = Math.max(1, page - 1); load(); });
  $("mailbox-next").addEventListener("click", () => { page++; load(); });
  $("mail-message-refresh").addEventListener("click", messages);
  $("mail-message-dialog").addEventListener("close", () => { messageTarget = null; });
  $("mailbox-cdk-enabled").addEventListener("change", event => saveCdkSupply("", event.target.checked));
  $("btn-mailbox-check").addEventListener("click", startMailboxCheck);
  $("btn-mailbox-export-unavailable").addEventListener("click", () => {
    const link = document.createElement("a");
    link.href = "/api/mailboxes/issues/export?scope=pickup_unavailable";
    link.download = "unavailable-mailboxes.txt";
    document.body.appendChild(link);
    link.click();
    link.remove();
  });
  $("btn-mailbox-delete-unavailable").addEventListener("click", async () => {
    if (!confirm("只会删除检测确认永久不可用、且没有账号绑定或活动占用的邮箱。临时超时、429、5xx 不会删除。继续吗？")) return;
    const button = $("btn-mailbox-delete-unavailable");
    button.disabled = true;
    try {
      const result = await api("/api/mailboxes/issues/action", { method: "POST", body: { action: "delete", scope: "pickup_unavailable" } });
      alert(result.message);
      page = 1;
      await Promise.all([load(), loadPool(), refreshStatus()]);
    } catch (error) { alert(error.message); }
    finally { button.disabled = checkJob.status === "running"; }
  });
  $("btn-mailbox-cdk").addEventListener("click", async () => {
    $("mailbox-cdk-codes").value = "";
    $("mailbox-cdk-error").hidden = true;
    $("mailbox-cdk-result").textContent = "";
    $("mailbox-cdk-dialog").showModal();
    try { await loadCdkSupply(); } catch (error) {
      $("mailbox-cdk-error").textContent = error.message;
      $("mailbox-cdk-error").hidden = false;
    }
    $("mailbox-cdk-codes").focus();
  });
  $("mailbox-cdk-save").addEventListener("click", () => saveCdkSupply($("mailbox-cdk-codes").value));
  document.addEventListener("click", async event => {
    const button = event.target.closest(".mailbox-action");
    if (!button) return;
    const body = { email: button.dataset.email, provider_ref: button.dataset.ref };
    if (button.dataset.action === "messages") {
      messageTarget = body;
      $("mail-message-title").textContent = `查看邮件 · ${body.email}`;
      $("mail-message-dialog").showModal();
      return messages();
    }
    button.disabled = true;
    try {
      const result = await api(`/api/mailbox/${button.dataset.action}`, { method: "POST", body });
      alert(result.message);
      await Promise.all([load(), loadPool(), refreshStatus()]);
    } catch (error) { alert(error.message); }
    finally { button.disabled = false; }
  });
  async function loadWorkspace() { await Promise.all([load(), loadCdkSupply(), loadCheckJob()]); }
  window.mailboxUI = { load: loadWorkspace };
  loadCdkSupply().catch(() => {});
  loadCheckJob().catch(() => {});
  setInterval(() => { if (currentTab === "pool" && !document.hidden && !$("mail-message-dialog").open) { load(); loadCdkSupply(); loadCheckJob(); loadPool(); } }, 10000);
})();
