(() => {
  "use strict";

  const $ = (id) => document.getElementById(id);
  const endpoint = "/api/one-stop/platform";
  const platformUrl = "https://saobao.lol/";
  const activeStates = new Set(["preparing", "submitting", "running", "stopping", "recovering"]);
  const labels = {
    queued: "排队", extracting: "提链中", paying: "支付中", zero_offer: "0 元待支付",
    no_offer: "无优惠", at_expired: "AT 过期", at_invalid: "AT 无效", paid: "支付完成", plus: "PLUS 到账",
    failed: "失败", cancelled: "已停止", stale: "AT 已更新",
  };
  let busy = false;
  let initialized = false;
  let timer = 0;
  let selectionReady = false;
  let selectionCount = 0;
  let selectionBatchSize = 200;
  let savedDate = "";
  let dateRequest = 0;
  const filterIds = [
    ["registration_status", "platform-checkout-registration-filter"],
    ["status", "platform-checkout-health-filter"],
    ["registered_age", "platform-checkout-age-filter"],
    ["registered_date", "platform-checkout-date-filter"],
    ["offer_status", "platform-checkout-offer-filter"],
    ["exit_country", "platform-checkout-country-filter"],
  ];
  const filters = () => Object.fromEntries(filterIds.map(([name, id]) => [name, $(id).value]));
  const filterParams = (includeDate = true) => new URLSearchParams(Object.entries(filters())
    .filter(([name]) => includeDate || name !== "registered_date"));

  const escape = (value) => String(value ?? "").replace(/[&<>"']/g,
    (char) => ({"&":"&amp;","<":"&lt;",">":"&gt;",'"':"&quot;","'":"&#39;"})[char]);

  async function api(path, options = {}) {
    const response = await fetch(endpoint + path, {
      cache: "no-store",
      ...options,
      headers: {"Content-Type":"application/json", ...(options.headers || {})},
    });
    const data = await response.json().catch(() => ({}));
    if (!response.ok) throw new Error(data.detail || data.message || `请求失败（${response.status}）`);
    return data;
  }

  function message(value, bad = false) {
    const node = $("platform-checkout-message");
    node.textContent = value || "";
    node.classList.toggle("bad", bad);
  }

  function render(payload) {
    const config = payload.config || {};
    const job = payload.job || {};
    if (!initialized) {
      if (typeof config.cdk === "string" && config.cdk) {
        $("platform-checkout-cdk").value = config.cdk;
      }
      if (job.filters && job.total > 0) {
        for (const [name, id] of filterIds) {
          if (name !== "registered_date" && job.filters[name]) $(id).value = job.filters[name];
        }
        savedDate = job.filters.registered_date || "";
      }
      initialized = true;
    }
    const ready = Boolean(config.cdk_saved && config.cdk_valid &&
      String(config.base_url || "").replace(/\/$/, "") === platformUrl.replace(/\/$/, ""));
    $("platform-checkout-concurrency").max = String(Math.min(200, Number(config.maximum_concurrency) || 200));
    const points = config.cdk_remaining == null ? NaN : Number(config.cdk_remaining);
    const reserved = config.cdk_reserved == null ? NaN : Number(config.cdk_reserved);
    const priceMillis = config.gopay_cost_millis == null ? NaN : Number(config.gopay_cost_millis);
    const pool = config.payment_pool_available == null ? NaN : Number(config.payment_pool_available);
    $("platform-checkout-points").textContent = Number.isFinite(points) ? `${points.toLocaleString("zh-CN")} 点` : "—";
    $("platform-checkout-reserved").textContent = Number.isFinite(reserved) ? `预占 ${reserved.toLocaleString("zh-CN")} 点` : "预占 —";
    $("platform-checkout-price").textContent = Number.isFinite(priceMillis) ? `${(priceMillis / 1000).toLocaleString("zh-CN", {maximumFractionDigits: 3})} 点` : "—";
    $("platform-checkout-payment-pool").textContent = Number.isFinite(pool) ? pool.toLocaleString("zh-CN") : "—";
    $("platform-checkout-payment-state").textContent = config.payment_accepting === true ? "接单中" : config.payment_accepting === false ? "暂停接单" : "等待验证";
    $("platform-checkout-auto-payment").checked = config.automatic_payment !== false;
    $("platform-checkout-auto-retry").checked = config.payment_auto_retry !== false;

    const running = activeStates.has(job.status);
    const resumable = Boolean(job.can_resume && (job.done || 0) < (job.total || 0));
    $("platform-checkout-start").disabled = busy || running || resumable || !ready || !selectionReady || selectionCount < 1;
    $("platform-checkout-resume").disabled = busy || running || !resumable || !ready;
    $("platform-checkout-stop").disabled = busy || !running;
    $("platform-checkout-save").disabled = busy || running;
    $("platform-checkout-query").disabled = busy || running;
    $("platform-checkout-stage").textContent = job.stage || "等待开始";
    $("platform-checkout-progress").textContent = `${job.done || 0} / ${job.total || 0}` +
      (job.rounds ? ` · 第 ${job.round || 1} / ${job.rounds} 轮` : "");
    if (!busy && job.message) message(job.message, job.status === "failed");

    const stats = [
      ["总数", "total"], ["提链中", "extracting"], ["支付中", "paying"],
      ["0 元", "zero_offer"], ["无优惠", "no_offer"], ["AT 过期", "at_expired"], ["AT 无效", "at_invalid"],
      ["已支付", "paid"], ["PLUS", "plus"], ["失败", "failed"],
    ];
    $("platform-checkout-stats").innerHTML = stats.map(([label, key]) =>
      `<div><span>${label}</span><strong>${Number(job[key]) || 0}</strong></div>`).join("");
    const rows = Array.isArray(job.items) ? job.items : [];
    $("platform-checkout-results").innerHTML = rows.length
      ? `<table><thead><tr><th>邮箱</th><th>状态</th><th>阶段</th><th>结果</th><th>平台任务</th></tr></thead><tbody>${rows.map((row) =>
        `<tr><td>${escape(row.email)}</td><td><span class="platform-checkout-state ${escape(row.status)}">${escape(labels[row.status] || row.status)}</span></td><td>${escape(row.stage)}</td><td title="${escape(row.error)}">${escape(row.result || row.error)}</td><td>${escape(row.task_id || "—")}</td></tr>`
      ).join("")}</tbody></table>`
      : '<p class="empty">尚无本批结果。</p>';
  }

  async function refresh() {
    try { render(await api("/status")); }
    catch (error) { message(error.message, true); }
  }

  async function act(callback) {
    if (busy) return;
    busy = true;
    $("platform-checkout-save").disabled = true;
    $("platform-checkout-start").disabled = true;
    $("platform-checkout-resume").disabled = true;
    $("platform-checkout-stop").disabled = true;
    $("platform-checkout-query").disabled = true;
    try { await callback(); await refresh(); }
    catch (error) { message(error.message, true); await refresh(); message(error.message, true); }
    finally { busy = false; await refresh(); }
  }

  async function refreshDates() {
    const select = $("platform-checkout-date-filter");
    const selected = savedDate || select.value;
    const request = ++dateRequest;
    try {
      const response = await fetch(`/api/accounts/available-dates?${filterParams(false)}`, {cache:"no-store"});
      if (!response.ok) return;
      const data = await response.json();
      if (request !== dateRequest) return;
      const dates = (data.dates || []).filter((row) => /^\d{4}-\d{2}-\d{2}$/.test(row.date) && Number(row.count) > 0);
      select.replaceChildren(new Option("全部日期", ""), ...dates.map((row) =>
        new Option(`${row.date}（${Number(row.count).toLocaleString("zh-CN")}）`, row.date)));
      if (dates.some((row) => row.date === selected)) select.value = selected;
      savedDate = "";
    } catch { /* The filter still works without a populated date list. */ }
  }

  for (const [, id] of filterIds) {
    $(id).addEventListener("change", () => {
      selectionReady = false;
      selectionCount = 0;
      if (id === "platform-checkout-date-filter") {
        savedDate = "";
        dateRequest += 1;
      }
      $("platform-checkout-start").disabled = true;
      $("platform-checkout-query-feedback").textContent = "筛选已改变，请点击“查询”";
      if (id !== "platform-checkout-date-filter") refreshDates();
    });
  }

  $("platform-checkout-query").addEventListener("click", () => act(async () => {
    const data = await api(`/selection?${filterParams()}`);
    selectionCount = Number(data.total) || 0;
    selectionBatchSize = Math.max(1, Number(data.batch_size) || 200);
    selectionReady = selectionCount > 0;
    $("platform-checkout-query-feedback").textContent = selectionReady
      ? `筛选出 ${selectionCount.toLocaleString("zh-CN")} 个可提链账号，共 ${Math.ceil(selectionCount / selectionBatchSize)} 批（每批最多 ${selectionBatchSize} 个）`
      : "当前条件下没有可提链的 FREE 账号";
  }));

  $("platform-checkout-save").addEventListener("click", () => act(async () => {
    const result = await api("/config", {method:"PUT", body:JSON.stringify({
      base_url: platformUrl,
      cdk: $("platform-checkout-cdk").value.trim(),
    })});
    if (!result.config?.cdk_valid) throw new Error("平台 CDK 未通过验证，请检查状态");
    if (typeof result.config.cdk === "string" && result.config.cdk) {
      $("platform-checkout-cdk").value = result.config.cdk;
    }
    message("平台与 CDK 验证通过");
  }));

  $("platform-checkout-start").addEventListener("click", () => act(async () => {
    const concurrency = Number($("platform-checkout-concurrency").value);
    if (!selectionReady || selectionCount < 1 || !Number.isInteger(concurrency) || concurrency < 1 || concurrency > 200 ||
        concurrency > Number($("platform-checkout-concurrency").max)) {
      throw new Error("请先查询筛选结果，并填写 1–200 的有效并发");
    }
    await api("/start", {method:"POST", body:JSON.stringify({
      filters: filters(),
      max_concurrency: concurrency,
    })});
    selectionReady = false;
    message(`已固定当前筛选账号，每批最多 ${selectionBatchSize} 个，完成后继续下一批`);
  }));

  $("platform-checkout-stop").addEventListener("click", () => act(async () => {
    await api("/stop", {method:"POST", body:"{}"});
    message("正在停止并请求取消上游任务");
  }));

  $("platform-checkout-resume").addEventListener("click", () => act(async () => {
    await api("/resume", {method:"POST", body:"{}"});
    message("已恢复查询原平台任务");
  }));

  window.platformCheckoutPage = {
    activate() {
      refresh().then(refreshDates);
      if (!timer) timer = window.setInterval(() => {
        if (!document.getElementById("tab-one-stop").hidden && !busy) refresh();
      }, 5000);
    },
  };
})();
