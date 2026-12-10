(() => {
  "use strict";

  const byId = (id) => document.getElementById(id);
  const state = {
    page: 1,
    pageSize: 50,
    total: 0,
    query: "",
    loading: false,
    reloadPending: false,
    actionBusy: false,
    sequence: 0,
    timer: 0,
    planJobId: "",
    planJob: null,
    planBusy: false,
    planTimer: 0,
    selected: new Set(),
    pageKeys: [],
  };

  const ACTIVE_PLAN_STATES = new Set(["preparing", "queued", "running", "stopping"]);

  const escapeHTML = (value) => String(value ?? "").replace(
    /[&<>"]/g,
    (char) => ({"&":"&amp;","<":"&lt;",">":"&gt;",'"':"&quot;"})[char],
  );
  const sleep = (milliseconds) => new Promise((resolve) => window.setTimeout(resolve, milliseconds));

  async function request(url, options = {}) {
    const settings = {...options};
    if (settings.body && typeof settings.body !== "string") settings.body = JSON.stringify(settings.body);
    const response = await fetch(url, {
      cache: "no-store",
      ...settings,
      headers: {"Content-Type": "application/json", ...(settings.headers || {})},
    });
    const data = await response.json().catch(() => ({}));
    if (!response.ok) throw new Error(data.detail || data.message || `请求失败（${response.status}）`);
    return data;
  }

  const timeText = (value) => {
    if (!value) return "—";
    const date = new Date(value);
    return Number.isNaN(date.getTime()) ? "—" : date.toLocaleString("zh-CN", {hour12:false});
  };
  const percentValue = (value) => {
    if (value === null || value === undefined || value === "") return null;
    const number = Number(value);
    return Number.isFinite(number) ? Math.max(0, Math.min(100, number)) : null;
  };
  const quotaCell = (value, checkedAt) => {
    const percent = percentValue(value);
    if (percent === null) return `<span class="plus-quota-unknown">${checkedAt ? "官方未返回" : "未获取"}</span>`;
    const label = Number.isInteger(percent) ? String(percent) : percent.toFixed(1);
    const tone = percent <= 20 ? "low" : percent <= 50 ? "medium" : "good";
    return `<div class="plus-quota-cell ${tone}"><strong>${label}%</strong><span><i style="width:${percent}%"></i></span></div>`;
  };
  const quotaRefreshCell = (item) => {
    const five = timeText(item?.codex_5h_reset_at);
    const seven = timeText(item?.codex_7d_reset_at);
    const checked = timeText(item?.codex_usage_checked_at);
    const error = String(item?.codex_usage_error || "").trim();
    if (five === "—" && seven === "—" && checked === "—") {
      return `<span class="plus-quota-unknown"${error ? ` title="${escapeHTML(error)}"` : ""}>${error ? "更新失败" : "未获取"}</span>`;
    }
    return `<div class="plus-quota-refresh"${error ? ` title="${escapeHTML(error)}"` : ""}>
      <span>5H ${escapeHTML(five)}</span><span>7D ${escapeHTML(seven)}</span>
      <small>${error ? "上次结果（本次更新失败）" : "检测"} ${escapeHTML(checked)}</small>
    </div>`;
  };
  const planText = (value) => {
    const raw = String(value || "").trim();
    const normalized = raw.toLowerCase().replace(/[^a-z0-9]/g, "");
    if (normalized.includes("plus")) return "PLUS";
    if (normalized.includes("free")) return "FREE";
    return raw ? raw.toUpperCase() : "未知套餐";
  };
  const healthText = (item) => {
    if (!item.account_present) return ["账号已删除", "bad"];
    const plan = planText(item.plan_type);
    const planError = String(item.plan_check_error || "").trim();
    if (planError) return [`套餐检测失败:${plan}`, "bad", planError];
    const value = String(item.health_status || "unknown").toLowerCase();
    if (item.is_deactivated) return [`封号:${plan}`, "bad"];
    if (value === "invalid") return [`失效:${plan}`, "bad"];
    if (value === "reauth_required") return [`需重登:${plan}`, "warn"];
    if (value === "error") return [`异常:${plan}`, "warn"];
    if (value === "limited") return [`受限:${plan}`, "warn"];
    if (value === "registration_incomplete") return [`未完成:${plan}`, "warn"];
    if (value === "alive") {
      return [`正常:${plan}`, plan === "PLUS" ? "ok" : plan === "FREE" ? "warn" : "info"];
    }
    return [`未检测:${plan}`, "info"];
  };

  async function copyText(value) {
    if (navigator.clipboard?.writeText) {
      try {
        await navigator.clipboard.writeText(value);
        return;
      } catch (_) { /* fall through to the local selection fallback */ }
    }
    const textarea = document.createElement("textarea");
    textarea.value = value;
    textarea.setAttribute("readonly", "");
    textarea.style.position = "fixed";
    textarea.style.opacity = "0";
    document.body.appendChild(textarea);
    textarea.select();
    const copied = document.execCommand("copy");
    textarea.remove();
    if (!copied) throw new Error("浏览器未允许访问剪贴板");
  }

  async function waitForJob(path, jobId, label) {
    const deadline = Date.now() + 4 * 60 * 1000;
    while (Date.now() < deadline) {
      const data = await request(path);
      const job = data.job || null;
      if (!job || String(job.job_id || "") !== jobId) throw new Error(`${label}任务状态已丢失`);
      if (["completed", "failed", "stopped"].includes(String(job.status || ""))) return job;
      await sleep(1000);
    }
    throw new Error(`${label}等待超时`);
  }

  function syncSelectionUI() {
    const count = state.selected.size;
    byId("plus-library-selected-count").textContent = `已选 ${count.toLocaleString("zh-CN")} 个`;
    byId("plus-library-export-at").disabled = count === 0;
    byId("plus-library-export-security").disabled = count === 0;
    const pageSelected = state.pageKeys.filter((key) => state.selected.has(key)).length;
    const all = state.pageKeys.length > 0 && pageSelected === state.pageKeys.length;
    const checkbox = byId("plus-library-select-page");
    checkbox.checked = all;
    checkbox.indeterminate = pageSelected > 0 && !all;
  }

  async function exportSelected(format) {
    const keys = [...state.selected];
    if (!keys.length) return;
    const response = await fetch("/api/one-stop/library/export", {
      method: "POST", cache: "no-store",
      headers: {"Content-Type":"application/json"},
      body: JSON.stringify({keys, format, library:"plus"}),
    });
    if (!response.ok) {
      const data = await response.json().catch(() => ({}));
      throw new Error(data.detail || `导出失败（${response.status}）`);
    }
    const blob = await response.blob();
    const disposition = response.headers.get("Content-Disposition") || "";
    const matched = disposition.match(/filename="?([^";]+)"?/i);
    const link = document.createElement("a");
    link.href = URL.createObjectURL(blob);
    link.download = matched?.[1] || (format === "at" ? "plus-access-tokens.txt" : "plus-accounts-password-2fa.txt");
    document.body.appendChild(link); link.click(); link.remove();
    URL.revokeObjectURL(link.href);
  }

  function planIsActive(job = state.planJob) {
    return Boolean(job && ACTIVE_PLAN_STATES.has(String(job.status || "").toLowerCase()));
  }

  function setPlanStatus(message, kind = "") {
    const node = byId("plus-library-plan-status");
    node.textContent = message;
    node.classList.toggle("form-error", kind === "bad");
    node.classList.toggle("ok-text", kind === "ok");
  }

  function updatePlanButton(job = state.planJob) {
    state.planJob = job && typeof job === "object" ? job : null;
    const button = byId("plus-library-plan-check");
    const active = planIsActive();
    if (!active) {
      button.textContent = "全测套餐";
      button.classList.remove("danger");
      button.disabled = state.planBusy;
      return;
    }
    const done = Math.max(0, Number(state.planJob.done || 0));
    const total = Math.max(0, Number(state.planJob.total || 0));
    const progress = total > 0 ? ` ${done.toLocaleString("zh-CN")}/${total.toLocaleString("zh-CN")}` : " · 读取中";
    button.textContent = `停止检测${progress}`;
    button.classList.add("danger");
    button.disabled = state.planBusy;
  }

  function clearPlanTimer() {
    if (state.planTimer) window.clearTimeout(state.planTimer);
    state.planTimer = 0;
  }

  function schedulePlanPoll(delay = 1000) {
    clearPlanTimer();
    if (state.planJobId) state.planTimer = window.setTimeout(refreshPlanJob, delay);
  }

  function finishPlanJob(job) {
    clearPlanTimer();
    state.planJobId = "";
    const status = String(job?.status || "").toLowerCase();
    const done = Math.max(0, Number(job?.done || 0));
    const total = Math.max(0, Number(job?.total || 0));
    if (status === "completed") {
      const failedDetails = (Array.isArray(job?.items) ? job.items : [])
        .filter(item => String(item?.status || "") === "failed")
        .slice(0, 3)
        .map(item => `${String(item?.email || "未知账号")}：${String(item?.error || "未分类异常")}`)
        .join("；");
      setPlanStatus(
        `检测完成 ${done.toLocaleString("zh-CN")}/${total.toLocaleString("zh-CN")} · PLUS ${Number(job?.plus || 0).toLocaleString("zh-CN")} · FREE ${Number(job?.free || 0).toLocaleString("zh-CN")} · 失败 ${Number(job?.failed || 0).toLocaleString("zh-CN")}${failedDetails ? ` · 失败明细：${failedDetails}` : ""}`,
        Number(job?.failed || 0) > 0 ? "bad" : "ok",
      );
    } else if (["stopped", "cancelled"].includes(status)) {
      setPlanStatus(`已停止 · 已检测 ${done.toLocaleString("zh-CN")}/${total.toLocaleString("zh-CN")}`);
    } else {
      setPlanStatus(String(job?.error || job?.stage || "全库套餐检测失败"), "bad");
    }
    updatePlanButton(null);
    load();
  }

  async function refreshPlanJob() {
    if (!state.planJobId) return;
    try {
      const data = await request("/api/accounts/plan-check/progress");
      const job = data.job || null;
      if (!job || String(job.job_id || "") !== state.planJobId) throw new Error("全库套餐检测任务状态已丢失");
      updatePlanButton(job);
      if (planIsActive(job)) {
        setPlanStatus(String(job.stage || "正在检测整个 PLUS 库…"));
        schedulePlanPoll();
      } else {
        finishPlanJob(job);
      }
    } catch (error) {
      clearPlanTimer();
      state.planJobId = "";
      state.planJob = null;
      updatePlanButton(null);
      setPlanStatus(error.message || String(error), "bad");
    }
  }

  async function toggleFullPlanCheck() {
    if (state.planBusy) return;
    state.planBusy = true;
    updatePlanButton();
    try {
      if (state.planJobId && planIsActive()) {
        setPlanStatus("正在停止全库套餐检测…");
        const data = await request(`/api/accounts/plan-check/${encodeURIComponent(state.planJobId)}/stop`, {
          method: "POST", body: {},
        });
        updatePlanButton(data.job || state.planJob);
        schedulePlanPoll(400);
        return;
      }
      setPlanStatus("正在读取整个 PLUS 库…");
      const data = await request("/api/one-stop/plus-library/plan-check", {
        method: "POST", body: {},
      });
      const job = data.job || null;
      const jobId = String(job?.job_id || "");
      if (!jobId) throw new Error("全库套餐检测任务未创建");
      state.planJobId = jobId;
      updatePlanButton(job);
      schedulePlanPoll(300);
    } catch (error) {
      setPlanStatus(error.message || String(error), "bad");
    } finally {
      state.planBusy = false;
      updatePlanButton();
    }
  }

  async function load() {
    if (state.loading) { state.reloadPending = true; return; }
    if (byId("tab-plus-library").hidden) return;
    state.loading = true;
    const sequence = ++state.sequence;
    byId("plus-library-refresh").disabled = true;
    try {
      const params = new URLSearchParams({page:String(state.page), page_size:String(state.pageSize)});
      if (state.query) params.set("q", state.query);
      const data = await request(`/api/one-stop/plus-library?${params}`);
      if (sequence !== state.sequence) return;
      render(data);
      byId("plus-library-error").hidden = true;
    } catch (error) {
      if (sequence !== state.sequence) return;
      byId("plus-library-error").textContent = error.message || String(error);
      byId("plus-library-error").hidden = false;
    } finally {
      state.loading = false;
      byId("plus-library-refresh").disabled = false;
      if (state.reloadPending) { state.reloadPending = false; void load(); }
    }
  }

  function render(data) {
    const counts = data.counts || {};
    state.total = Number(data.total || 0);
    for (const [id, key] of [
      ["plus-library-total","total"], ["plus-library-checkout","checkout_success"],
      ["plus-library-confirmed","confirmed_plus"], ["plus-library-both","both"],
    ]) {
      byId(id).textContent = Number(counts[key] || 0).toLocaleString("zh-CN");
    }
    byId("plus-library-count").textContent = `${state.total.toLocaleString("zh-CN")} 个账号`;
    const rows = Array.isArray(data.items) ? data.items : [];
    state.pageKeys = rows.map((item) => String(item.delete_key || "")).filter(Boolean);
    const start = (state.page - 1) * state.pageSize;
    byId("plus-library-rows").innerHTML = rows.length ? rows.map((item, index) => {
      const health = healthText(item);
      const sourceClass = item.checkout_success && item.confirmed_plus ? "both" : item.confirmed_plus ? "confirmed" : "";
      const key = escapeHTML(item.delete_key || "");
      const email = escapeHTML(item.email || "");
      const accountDisabled = !item.account_present || !item.delete_key;
      const copyDisabled = accountDisabled || !item.has_password || !item.has_totp;
      const smsRecorded = item.sms_recorded === true;
      return `<tr>
        <td><input type="checkbox" data-plus-select="${key}" aria-label="勾选 ${email}" ${state.selected.has(String(item.delete_key || "")) ? "checked" : ""}></td>
        <td>${start + index + 1}</td>
        <td><span class="plus-library-email">${email}</span></td>
        <td><span class="plus-library-source ${sourceClass}">${escapeHTML(item.source_label)}</span></td>
        <td><span class="plus-library-status ${health[1]}"${health[2] ? ` title="${escapeHTML(health[2])}"` : ""}>${escapeHTML(health[0])}</span></td>
        <td>${escapeHTML(timeText(item.registered_at))}</td>
        <td>${escapeHTML(timeText(item.added_at))}</td>
        <td>${quotaCell(item.codex_5h_remaining_percent, item.codex_usage_checked_at)}</td>
        <td>${quotaCell(item.codex_7d_remaining_percent, item.codex_usage_checked_at)}</td>
        <td>${quotaRefreshCell(item)}</td>
        <td><div class="plus-library-actions">
          <button class="btn ${smsRecorded ? "ok" : ""}" type="button" data-plus-action="sms-status" data-account-key="${key}" data-account-email="${email}" data-sms-recorded="${smsRecorded ? "1" : "0"}" title="仅作为手工记录，不会调用接码服务">${smsRecorded ? "已接码" : "未接码"}</button>
          <button class="btn" type="button" data-plus-action="sold" data-account-key="${key}" data-account-email="${email}" title="移动到已售账号库，不删除账号凭据">加入已售</button>
          <button class="btn" type="button" data-plus-action="copy" data-account-key="${key}" data-account-email="${email}" ${copyDisabled ? "disabled" : ""} title="复制账号----密码----2FA">复制</button>
          <button class="btn" type="button" data-plus-action="check" data-account-key="${key}" data-account-email="${email}" ${accountDisabled ? "disabled" : ""} title="依次测活并检测当前套餐">测套餐</button>
          <button class="btn danger" type="button" data-plus-action="delete" data-account-key="${key}" data-account-email="${email}" ${!item.delete_key ? "disabled" : ""} title="永久删除这个账号并从 PLUS 库移除">删除</button>
        </div></td>
      </tr>`;
    }).join("") : `<tr><td colspan="11" class="empty">${state.query ? "没有匹配的 PLUS 账号" : "PLUS库目前为空"}</td></tr>`;
    const pages = Math.max(1, Math.ceil(state.total / state.pageSize));
    byId("plus-library-page-info").textContent = `第 ${state.page} / ${pages} 页 · 共 ${state.total.toLocaleString("zh-CN")} 个`;
    byId("plus-library-prev").disabled = state.page <= 1;
    byId("plus-library-next").disabled = state.page >= pages;
    syncSelectionUI();
  }

  async function copyCredentials(button, key) {
    button.textContent = "读取中…";
    const data = await request("/api/accounts/credential-field", {
      method: "POST",
      body: {key, field:"security_line"},
    });
    const value = String(data.value || "");
    if (!value) throw new Error("该账号缺少账号、密码或 2FA");
    await copyText(value);
    button.textContent = "已复制";
    await sleep(1200);
  }

  async function toggleSmsStatus(button, key) {
    const checked = button.dataset.smsRecorded !== "1";
    button.textContent = "保存中…";
    await request("/api/one-stop/plus-library/sms-status", {
      method: "POST", body: {key, checked},
    });
    button.dataset.smsRecorded = checked ? "1" : "0";
    button.textContent = checked ? "已接码" : "未接码";
    button.classList.toggle("ok", checked);
  }

  async function markSold(button, key, email) {
    button.textContent = "正在加入…";
    await request("/api/one-stop/plus-library/sold", {
      method: "POST", body: {key},
    });
    state.selected.delete(key);
    if (state.page > 1 && state.total - 1 <= (state.page - 1) * state.pageSize) state.page -= 1;
    await load();
    return true;
  }

  async function checkAccount(button, key) {
    button.textContent = "正在测活…";
    const healthStart = await request("/api/accounts/health-check/one", {
      method: "POST", body: {key},
    });
    const healthJobId = String(healthStart.job?.job_id || "");
    if (!healthJobId) throw new Error("测活任务未创建");
    await waitForJob("/api/accounts/health-check/progress", healthJobId, "测活");

    button.textContent = "正在测套餐…";
    const planStart = await request("/api/accounts/plan-check/one", {
      method: "POST", body: {key},
    });
    const planJobId = String(planStart.job?.job_id || "");
    if (!planJobId) throw new Error("套餐检测任务未创建");
    const planJob = await waitForJob("/api/accounts/plan-check/progress", planJobId, "套餐检测");
    if (Number(planJob.failed || 0) > 0) {
      const failed = [...(Array.isArray(planJob.items) ? planJob.items : [])]
        .reverse().find((item) => item?.status === "failed");
      throw new Error(failed?.error || "套餐检测失败");
    }
    button.textContent = "检测完成";
    await load();
    await sleep(1000);
  }

  async function deleteAccount(button, key, email) {
    if (!window.confirm(`确定永久删除 ${email || "这个账号"}？\n\n账号、密码、2FA、Token 会从账号库删除，并从 PLUS 库移除；此操作不可恢复。`)) return false;
    button.textContent = "正在删除…";
    await request("/api/one-stop/plus-library/delete", {
      method: "POST", body: {key},
    });
    if (state.page > 1 && state.total - 1 <= (state.page - 1) * state.pageSize) state.page -= 1;
    await load();
    return true;
  }

  byId("plus-library-rows").addEventListener("click", async (event) => {
    const selection = event.target.closest("[data-plus-select]");
    if (selection) {
      const selectedKey = String(selection.dataset.plusSelect || "");
      if (selection.checked) state.selected.add(selectedKey); else state.selected.delete(selectedKey);
      syncSelectionUI();
      return;
    }
    const button = event.target.closest("[data-plus-action]");
    if (!button || button.disabled) return;
    const action = button.dataset.plusAction;
    const key = String(button.dataset.accountKey || "");
    const email = String(button.dataset.accountEmail || "");
    const isQuickToggle = action === "sms-status";
    if (!key || !["sms-status", "sold", "copy", "check", "delete"].includes(action) || (state.actionBusy && !isQuickToggle)) return;
    const original = button.textContent;
    if (!isQuickToggle) state.actionBusy = true;
    button.disabled = true;
    try {
      if (action === "sms-status") await toggleSmsStatus(button, key);
      else if (action === "sold") await markSold(button, key, email);
      else if (action === "copy") await copyCredentials(button, key);
      else if (action === "check") await checkAccount(button, key);
      else if (!await deleteAccount(button, key, email)) return;
    } catch (error) {
      button.dataset.loading = "0";
      const label = action === "sms-status" ? "接码记录" : action === "sold" ? "加入已售" : action === "copy" ? "复制" : action === "check" ? "检测" : "删除";
      window.alert(`${label}失败：${error.message || String(error)}`);
      if (!isQuickToggle && action !== "copy") await load();
    } finally {
      if (!isQuickToggle) state.actionBusy = false;
      if (button.isConnected) {
        button.dataset.loading = "0";
        if (isQuickToggle) {
          button.disabled = false;
        } else {
          button.textContent = original;
          button.disabled = false;
        }
      }
    }
  });

  byId("plus-library-search-form").addEventListener("submit", (event) => {
    event.preventDefault();
    const parsed = window.parseLibrarySearch(byId("plus-library-search").value);
    if (parsed.error) {
      byId("plus-library-error").textContent = parsed.error;
      byId("plus-library-error").hidden = false;
      return;
    }
    state.query = parsed.query;
    state.page = 1;
    load();
  });
  byId("plus-library-refresh").addEventListener("click", load);
  byId("plus-library-plan-check").addEventListener("click", toggleFullPlanCheck);
  byId("plus-library-select-page").addEventListener("change", (event) => {
    for (const key of state.pageKeys) {
      if (event.target.checked) state.selected.add(key); else state.selected.delete(key);
    }
    for (const input of document.querySelectorAll("[data-plus-select]")) input.checked = event.target.checked;
    syncSelectionUI();
  });
  byId("plus-library-export-at").addEventListener("click", () => exportSelected("at").catch((error) => window.alert(`导出失败：${error.message || error}`)));
  byId("plus-library-export-security").addEventListener("click", () => exportSelected("security").catch((error) => window.alert(`导出失败：${error.message || error}`)));
  byId("plus-library-prev").addEventListener("click", () => {
    if (state.page > 1) { state.page -= 1; load(); }
  });
  byId("plus-library-next").addEventListener("click", () => {
    if (state.page * state.pageSize < state.total) { state.page += 1; load(); }
  });

  window.plusLibraryPage = {
    activate() {
      load();
      syncSelectionUI();
      if (!state.timer) state.timer = window.setInterval(load, 10000);
    },
    refresh: load,
  };
})();
