(() => {
  "use strict";

  const $ = (id) => document.getElementById(id);
  const endpoint = "/api/one-stop/platform";
  const platformUrl = "https://saobao.lol/";
  const platformConcurrency = 200;
  const platformBatchSize = 1000;
  const activeStates = new Set(["preparing", "submitting", "running", "pausing", "terminating", "stopping", "recovering"]);
  const labels = {
    queued: "排队", extracting: "提链中", paying: "支付中", zero_offer: "0 元待支付",
    no_offer: "无优惠", at_expired: "AT 过期", at_invalid: "AT 无效", at_limit_skipped: "AT 次数上限，已跳过", paid: "支付完成", plus: "PLUS 到账",
    failed: "失败", cancelled: "已停止", stale: "AT 已更新",
  };
  let busy = false;
  let initialized = false;
  let timer = 0;
  let selectionReady = false;
  let selectionCount = 0;
  let selectionBatchSize = platformBatchSize;
  let savedDate = "";
  let dateRequest = 0;
  let settingsDirty = false;
  let sharedActivityBusy = false;
  let lastSharedActivityRefresh = 0;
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

  const selectionFeedback = () => {
    if (!selectionReady) return "当前条件下没有可提链的 FREE 账号";
    const entered = Number($("platform-checkout-attempt-limit").value);
    const requested = Number.isInteger(entered) && entered > 0 ? Math.min(entered, selectionCount) : selectionCount;
    return `筛选出 ${selectionCount.toLocaleString("zh-CN")} 个可提链账号；本次将处理 ${requested.toLocaleString("zh-CN")} 个，共 ${Math.ceil(requested / selectionBatchSize)} 包（每包最多 ${selectionBatchSize.toLocaleString("zh-CN")} 个，平台处理并发固定 ${platformConcurrency}，当前包结束后再发下一包）`;
  };

  const escape = (value) => String(value ?? "").replace(/[&<>"']/g,
    (char) => ({"&":"&amp;","<":"&lt;",">":"&gt;",'"':"&quot;","'":"&#39;"})[char]);

  const countText = (value, suffix = "") => {
    const number = value == null ? NaN : Number(value);
    return Number.isFinite(number) && number >= 0
      ? `${number.toLocaleString("zh-CN")}${suffix}`
      : "—";
  };

  const shanghaiDateKey = (value) => {
    const parts = new Intl.DateTimeFormat("en-US", {
      timeZone: "Asia/Shanghai", year: "numeric", month: "2-digit", day: "2-digit",
    }).formatToParts(value);
    const fields = Object.fromEntries(parts.map((part) => [part.type, part.value]));
    return `${fields.year}-${fields.month}-${fields.day}`;
  };

  const returnDateLabel = (date, today) => {
    const offset = (Date.parse(`${date}T00:00:00Z`) - Date.parse(`${today}T00:00:00Z`)) / 86400000;
    return offset === 0 ? "今天" : offset === 1 ? "明天" : offset === 2 ? "后天" : date.slice(5).replace("-", "/");
  };

  function renderReturnSchedule(schedule, progress) {
    const earliest = $("platform-checkout-return-earliest");
    const daysNode = $("platform-checkout-return-days");
    const progressDays = Array.isArray(progress) ? progress.filter((day) =>
      /^\d{4}-\d{2}-\d{2}$/.test(day?.date || "") && Number(day?.expected) > 0) : [];
    const scheduleDays = schedule && schedule.timezone === "Asia/Shanghai" && Array.isArray(schedule.days)
      ? schedule.days.filter((day) => /^\d{4}-\d{2}-\d{2}$/.test(day?.date || "") && Number(day?.count) > 0)
      : [];
    const liveSchedule = new Map(scheduleDays.map((day) => [day.date, day]));
    const days = (progressDays.length ? progressDays.map((day) => ({
      ...day,
      next_return_at: liveSchedule.get(day.date)?.earliest_at || day.earliest_at,
    })) : scheduleDays.map((day) => ({
      date: day.date, earliest_at: day.earliest_at, next_return_at: day.earliest_at,
      expected: day.count, remaining: day.count, returned: 0,
    }))).sort((left, right) => left.date.localeCompare(right.date));
    if (!days.length) {
      earliest.textContent = "最早回池 —";
      daysNode.innerHTML = "";
      return;
    }
    const today = shanghaiDateKey(new Date());
    const nextDay = days.find((day) => Number(day.remaining) > 0) || days[0];
    const firstAt = new Date(nextDay.next_return_at);
    const firstTime = Number.isNaN(firstAt.getTime()) ? "—" : new Intl.DateTimeFormat("zh-CN", {
      timeZone: "Asia/Shanghai", hour: "2-digit", minute: "2-digit", hour12: false,
    }).format(firstAt);
    earliest.textContent = `下一次预计 ${returnDateLabel(nextDay.date, today)} ${firstTime} 后陆续回池 · 实际可用数大于 0 才恢复提链`;
    daysNode.innerHTML = days.map((day) => {
      const time = new Date(day.next_return_at);
      const timeText = Number.isNaN(time.getTime()) ? "—" : new Intl.DateTimeFormat("zh-CN", {
        timeZone: "Asia/Shanghai", hour: "2-digit", minute: "2-digit", hour12: false,
      }).format(time);
      const label = returnDateLabel(day.date, today);
      return `<article class="platform-checkout-return-day">
        <div class="platform-checkout-return-day-head">
          <span><b>${escape(label)}</b><time>${escape(day.date.slice(5).replace("-", "/"))}</time></span>
          <small>下次回池 <strong>${escape(timeText)}</strong></small>
        </div>
        <div class="platform-checkout-return-counts">
          <span><small>全天预计</small><strong>${countText(day.expected)}</strong></span>
          <span><small>已回池</small><strong>${countText(day.returned)}</strong></span>
          <span><small>当前待回</small><strong>${countText(day.remaining)}</strong></span>
        </div>
      </article>`;
    }).join("");
  }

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
      $("platform-checkout-target-mode").value = "attempt";
      if (job.target_mode === "attempt" && Number(job.target_count) > 0) {
        $("platform-checkout-attempt-limit").value = String(job.target_count);
      }
      $("platform-checkout-target-label").textContent = "提链数量";
      initialized = true;
    }
    const ready = Boolean(config.cdk_saved && config.cdk_valid &&
      String(config.base_url || "").replace(/\/$/, "") === platformUrl.replace(/\/$/, ""));
    const concurrencySupported = Number(config.minimum_concurrency) <= platformConcurrency &&
      Number(config.maximum_concurrency) >= platformConcurrency;
    const concurrencyInput = $("platform-checkout-concurrency");
    concurrencyInput.value = String(platformConcurrency);
    concurrencyInput.title = ready && !concurrencySupported ? "平台当前不支持并发 200" : "单次提交最多 1,000 个，平台处理并发固定 200";
    const points = config.cdk_remaining == null ? NaN : Number(config.cdk_remaining);
    const reserved = config.cdk_reserved == null ? NaN : Number(config.cdk_reserved);
    const priceMillis = config.gopay_cost_millis == null ? NaN : Number(config.gopay_cost_millis);
    const pool = config.payment_pool_available == null ? NaN : Number(config.payment_pool_available);
    $("platform-checkout-points").textContent = Number.isFinite(points) ? `${points.toLocaleString("zh-CN")} 点` : "—";
    $("platform-checkout-reserved").textContent = Number.isFinite(reserved) ? `预占 ${reserved.toLocaleString("zh-CN")} 点` : "预占 —";
    $("platform-checkout-price").textContent = Number.isFinite(priceMillis) ? `${(priceMillis / 1000).toLocaleString("zh-CN", {maximumFractionDigits: 3})} 点` : "—";
    $("platform-checkout-payment-pool").textContent = Number.isFinite(pool) ? pool.toLocaleString("zh-CN") : "—";
    const running = activeStates.has(job.status);
    const statusKnown = !config.payment_status_error && typeof config.payment_accepting === "boolean";
    const accepting = statusKnown ? config.payment_accepting : null;
    $("platform-checkout-payment-state").textContent = accepting === true ? "支持接单中" : accepting === false ? "暂停接单" : "状态待确认";
    const gopayCard = document.querySelector ? document.querySelector(".platform-checkout-gopay") : null;
    if (gopayCard) {
      gopayCard.classList.toggle("accepting", accepting === true);
      gopayCard.classList.toggle("paused", accepting === false);
    }
    $("platform-checkout-payment-success").textContent = countText(config.payment_succeeded);
    $("platform-checkout-payment-within-hour").textContent = countText(config.payment_cooldown_within_hour, " 个");
    $("platform-checkout-payment-next-hour").textContent = countText(config.payment_cooldown_next_hour, " 个");
    renderReturnSchedule(config.payment_return_schedule, config.payment_return_progress);
    $("platform-checkout-payment-note").textContent = config.payment_status_error
      ? "实时状态暂不可用，当前显示最近一次快照"
      : config.payment_observed_at ? `平台观察时间 ${new Date(config.payment_observed_at).toLocaleString("zh-CN", {timeZone:"Asia/Shanghai", hour12:false})}` : "";
    if (!settingsDirty) {
      $("platform-checkout-auto-payment").checked = config.automatic_payment !== false;
      $("platform-checkout-auto-retry").checked = config.payment_auto_retry === true;
    }
    $("platform-checkout-auto-payment").disabled = busy || running;
    $("platform-checkout-auto-retry").disabled = busy || running || config.payment_auto_retry_supported !== true;
    $("platform-checkout-attempt-limit").disabled = busy || running;
    $("platform-checkout-target-mode").disabled = busy || running;

    const resumable = Boolean(job.can_resume && (job.done || 0) < (job.total || 0));
    const unfinished = Boolean(job.can_terminate === true || resumable);
    const paymentBlocked = config.automatic_payment !== false && accepting !== true;
    const rateLimited = Number(job.submit_rejection?.http_status) === 429;
    const poolWaitRecoverable = Number(job.submit_rejection?.http_status) === 503 && job.can_resume === true;
    const rateCode = job.submit_rejection?.error_code;
    const canSkipPreviousLimit = rateCode === "AT_DAILY_LIMIT_REACHED" && resumable;
    const retryAt = Date.parse(job.submit_rejection?.retry_after_at || "");
    const waitingForPlatform = rateLimited && rateCode !== "AT_DAILY_LIMIT_REACHED" && retryAt > Date.now();
    $("platform-checkout-start").disabled = busy || running || unfinished || settingsDirty || !ready || !concurrencySupported || paymentBlocked || waitingForPlatform || !selectionReady || selectionCount < 1;
    $("platform-checkout-resume").disabled = busy || running || !resumable || !ready;
    $("platform-checkout-resume").textContent = canSkipPreviousLimit ? "跳过限额并继续" : poolWaitRecoverable ? "恢复并等待回池" : "继续查询原任务";
    $("platform-checkout-pause").disabled = busy || !running;
    $("platform-checkout-terminate").disabled = busy || (!running && !unfinished);
    $("platform-checkout-save").disabled = busy || running;
    $("platform-checkout-query").disabled = busy || running;
    const successSlotsFull = job.new_submissions_paused === true;
    $("platform-checkout-stage").textContent = running && successSlotsFull
      ? "目标名额已占满，已停止补位；继续查询在途结果" : job.stage || "等待开始";
    $("platform-checkout-progress").textContent = job.target_mode === "success"
      ? `已尝试 ${job.done || 0} / 候选 ${job.total || 0} · 在途 ${job.active_slots || 0} · 支付占位 ${job.payment_reserved || 0} / 目标 ${job.target_count || 0}`
      : `${job.done || 0} / ${job.total || 0}` + (job.rounds ? ` · 第 ${job.round || 1} / ${job.rounds} 轮` : "");
    const submissionUnavailable = Number(job.submit_rejection?.http_status) === 503;
    const retryText = Number.isFinite(retryAt)
      ? `。平台建议在北京时间 ${new Date(retryAt).toLocaleString("zh-CN", {timeZone:"Asia/Shanghai", hour12:false})} 后重试`
      : "。平台未提供可核实的恢复时间";
    const rateReason = rateCode === "AT_DAILY_LIMIT_REACHED" ? "本批 AT 达到当日尝试次数上限"
      : rateCode === "CDK_RATE_LIMITED" ? "平台限制了 CDK 的请求频率"
      : "平台限制了本次提交，具体原因待确认";
    const rateFeedback = `${rateReason}（HTTP 429${rateCode ? `，${rateCode}` : ""}）${retryText}`;
    if (!busy && rateLimited && job.status === "failed") {
      const next = canSkipPreviousLimit ? "可跳过本批并继续处理剩余候选。"
        : "本批没有平台操作 ID。点击“停止”可清理本地队列。";
      message(`${rateFeedback}。${next}`, true);
    } else if (!busy && rateLimited && job.status === "terminated") {
      message(`${rateFeedback}。本地队列已清理。`, true);
    } else if (!busy && submissionUnavailable && job.status === "failed") {
      message("提链平台提交接口暂不可用（HTTP 503）；本批未确认平台操作 ID，已停止自动重提。核对平台任务后点击“停止”清理本地队列。", true);
    } else if (!busy && submissionUnavailable && job.status === "terminated") {
      message("上次提链提交收到 HTTP 503，本地队列已清理。平台恢复后可重新查询并开始。", true);
    } else if (!busy && job.message) {
      message(job.message, job.status === "failed");
    }

    const stats = [
      [job.target_mode === "success" ? "候选池" : "总数", "total"], ["提链中", "extracting"], ["支付中", "paying"],
      ["0 元", "zero_offer"], ["无优惠", "no_offer"], ["AT 过期", "at_expired"], ["AT 无效", "at_invalid"],
      ["AT 限额跳过", "at_limit_skipped"], ["已支付", "paid"], ["PLUS", "plus"], ["失败", "failed"],
    ];
    $("platform-checkout-stats").innerHTML = stats.map(([label, key]) =>
      `<div><span>${label}</span><strong>${Number(job[key]) || 0}</strong></div>`).join("");
    const plusSuccesses = Array.isArray(job.plus_successes) ? job.plus_successes : [];
    const plusCount = Number(job.plus) || 0;
    $("platform-checkout-plus-successes").hidden = plusCount < 1;
    $("platform-checkout-plus-count").textContent = plusSuccesses.length < plusCount
      ? `显示 ${plusSuccesses.length} / ${plusCount} 个` : `共 ${plusCount} 个`;
    $("platform-checkout-plus-list").innerHTML = plusSuccesses.length
      ? plusSuccesses.map((item) => `<div class="platform-checkout-plus-item"><strong>${escape(item.email)}</strong><small>平台任务：${escape(item.task_id || "—")}</small></div>`).join("")
      : '<p class="empty">旧任务的成功账号明细未保留，请到 PLUS 库核对。</p>';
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

  async function refreshSharedActivity() {
    if (sharedActivityBusy) return;
    sharedActivityBusy = true;
    const summary = $("platform-shared-activity-summary");
    const operations = $("platform-shared-activity-operations");
    $("platform-shared-activity-refresh").disabled = true;
    summary.textContent = "正在读取当前 CDK 的平台活动…";
    try {
      const data = await api("/shared-activity");
      const counts = data.counts || {};
      const scope = data.complete ? "已分类全部活动" : `已扫描 ${countText(data.scanned)} 条，剩余 ${countText(data.unscanned)} 条未分类`;
      summary.textContent = `平台活动 ${countText(data.total)} · 排队 ${countText(counts.queued)} · 提链中 ${countText(counts.extracting)} · 支付中 ${countText(counts.paying)} · 本项目 ${countText(data.studio)} · 其他客户端 ${countText(data.other)} · 无法确认 ${countText(data.unknown)}（${scope}）`;
      const labels = {studio: "本项目", other: "其他客户端", unknown: "无法确认"};
      operations.innerHTML = (data.operations || []).map((item) =>
        `<span class="platform-shared-operation ${escape(item.source)}" title="${escape(item.created_at || "时间未知")}">${escape(labels[item.source] || labels.unknown)} · 操作 ${escape(item.ref)} · 活动 ${countText(item.active_count)} / 提交 ${countText(item.total_count)}</span>`
      ).join("") || '<span class="hint">当前没有可分组的活动任务。</span>';
      lastSharedActivityRefresh = Date.now();
    } catch (error) {
      summary.textContent = `平台活动读取失败：${error.message}`;
      operations.innerHTML = "";
    } finally {
      sharedActivityBusy = false;
      $("platform-shared-activity-refresh").disabled = false;
    }
  }

  async function act(callback) {
    if (busy) return;
    busy = true;
    $("platform-checkout-save").disabled = true;
    $("platform-checkout-start").disabled = true;
    $("platform-checkout-resume").disabled = true;
    $("platform-checkout-pause").disabled = true;
    $("platform-checkout-terminate").disabled = true;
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

  for (const id of ["platform-checkout-auto-payment", "platform-checkout-auto-retry"]) {
    $(id).addEventListener("change", () => {
      settingsDirty = true;
      $("platform-checkout-start").disabled = true;
      message("策略已修改，请点击“保存并验证”");
    });
  }

  $("platform-checkout-query").addEventListener("click", () => act(async () => {
    const data = await api(`/selection?${filterParams()}`);
    selectionCount = Number(data.total) || 0;
    selectionBatchSize = Math.max(1, Number(data.batch_size) || platformBatchSize);
    selectionReady = selectionCount > 0;
    const attemptInput = $("platform-checkout-attempt-limit");
    attemptInput.max = String(Math.max(1, Math.min(100000, selectionCount)));
    const currentAttempt = Number(attemptInput.value);
    if (!Number.isInteger(currentAttempt) || currentAttempt < 1 || currentAttempt > selectionCount) {
      attemptInput.value = String(Math.min(1000, selectionCount));
    }
    $("platform-checkout-query-feedback").textContent = selectionFeedback();
  }));

  $("platform-checkout-save").addEventListener("click", () => act(async () => {
    const result = await api("/config", {method:"PUT", body:JSON.stringify({
      base_url: platformUrl,
      cdk: $("platform-checkout-cdk").value.trim(),
      automatic_payment: $("platform-checkout-auto-payment").checked,
      payment_auto_retry: $("platform-checkout-auto-retry").checked,
    })});
    if (!result.config?.cdk_valid) throw new Error("平台 CDK 未通过验证，请检查状态");
    settingsDirty = false;
    if (typeof result.config.cdk === "string" && result.config.cdk) {
      $("platform-checkout-cdk").value = result.config.cdk;
    }
    message("平台与 CDK 验证通过");
  }));

  $("platform-checkout-start").addEventListener("click", () => act(async () => {
    const attemptLimit = Number($("platform-checkout-attempt-limit").value);
    const targetMode = "attempt";
    if (!selectionReady || selectionCount < 1 || !Number.isInteger(attemptLimit) ||
        attemptLimit < 1 || attemptLimit > Math.min(100000, selectionCount)) {
      throw new Error("请先查询筛选结果，并填写有效的提链数量");
    }
    await api("/start", {method:"POST", body:JSON.stringify({
      filters: filters(),
      max_concurrency: platformConcurrency,
      attempt_limit: attemptLimit,
      target_mode: targetMode,
    })});
    selectionReady = false;
    message(`本次提链 ${attemptLimit.toLocaleString("zh-CN")} 个，共 ${Math.ceil(attemptLimit / selectionBatchSize)} 包；每包最多 ${selectionBatchSize.toLocaleString("zh-CN")} 个，平台处理并发固定 ${platformConcurrency}`);
  }));

  $("platform-checkout-pause").addEventListener("click", () => act(async () => {
    await api("/pause", {method:"POST", body:"{}"});
    message("正在暂停并请求取消当前上游在途任务；稍后可继续剩余账号");
  }));

  $("platform-checkout-terminate").addEventListener("click", () => act(async () => {
    if (!window.confirm("确定彻底停止当前提链支付任务？\n\n将取消当前在途任务，剩余账号不再补位，且这个任务不能继续。")) return;
    await api("/terminate", {method:"POST", body:"{}"});
    selectionReady = false;
    message("正在彻底停止并取消上游在途任务；剩余账号不会继续");
  }));

  $("platform-checkout-resume").addEventListener("click", () => act(async () => {
    await api("/resume", {method:"POST", body:"{}"});
    message("已恢复查询原平台任务");
  }));

  $("platform-shared-activity-refresh").addEventListener("click", refreshSharedActivity);

  window.platformCheckoutPage = {
    activate() {
      refresh().then(refreshDates);
      refreshSharedActivity();
      if (!timer) timer = window.setInterval(() => {
        if (!document.getElementById("tab-one-stop").hidden && !busy) {
          refresh();
          if (Date.now() - lastSharedActivityRefresh >= 30000) refreshSharedActivity();
        }
      }, 5000);
    },
  };
})();
