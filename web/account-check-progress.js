(() => {
  "use strict";

  const ACTIVE_STATUSES = new Set(["preparing", "queued", "running", "stopping"]);
  const TERMINAL_STATUSES = new Set(["completed", "stopped", "failed", "interrupted"]);
  const POLL_INTERVAL_MS = 1200;
  const MAX_RETRY_INTERVAL_MS = 10000;
  const REQUEST_TIMEOUT_MS = 8000;

  function isActive(job) {
    return Boolean(job?.job_id && ACTIVE_STATUSES.has(job.status));
  }

  function isSnapshot(job) {
    return job === null || isActive(job)
      || Boolean(job?.job_id && TERMINAL_STATUSES.has(job.status));
  }

  async function withTimeout(request, controller = new AbortController()) {
    const deadline = setTimeout(() => controller.abort(), REQUEST_TIMEOUT_MS);
    try {
      return await request(controller.signal);
    } finally {
      clearTimeout(deadline);
    }
  }

  function createPoller({request, onSnapshot, onUnavailable}) {
    let timer = 0;
    let pending = null;
    let lastJob = null;
    let retryInterval = POLL_INTERVAL_MS;

    function pause() {
      clearTimeout(timer);
      timer = 0;
      const previous = pending;
      pending = null;
      previous?.abort();
    }

    function publish(job) {
      const previous = lastJob;
      lastJob = job;
      onSnapshot(job, previous);
    }

    async function refresh() {
      if (pending) return;
      clearTimeout(timer);
      timer = 0;
      const controller = new AbortController();
      pending = controller;
      let delay = 0;
      try {
        const reply = await withTimeout(request, controller);
        if (pending !== controller) return;
        if (!isSnapshot(reply?.job)) throw new Error("无效的检测进度响应");
        retryInterval = POLL_INTERVAL_MS;
        delay = isActive(reply.job) ? POLL_INTERVAL_MS : 0;
        publish(reply.job);
      } catch (_) {
        if (pending !== controller) return;
        delay = retryInterval;
        retryInterval = Math.min(MAX_RETRY_INTERVAL_MS, retryInterval * 2);
        onUnavailable(lastJob);
      } finally {
        if (pending === controller) {
          pending = null;
          if (delay) timer = setTimeout(refresh, delay);
        }
      }
    }

    function track(job) {
      if (!job || !isSnapshot(job)) throw new Error("未收到检测任务状态");
      pause();
      retryInterval = POLL_INTERVAL_MS;
      publish(job);
      if (isActive(job)) timer = setTimeout(refresh, POLL_INTERVAL_MS);
    }

    return {pause, refresh, track};
  }

  function formatDuration(seconds) {
    const value = Math.max(0, Math.round(Number(seconds) || 0));
    if (value < 60) return `${value} 秒`;
    const minutes = Math.ceil(value / 60);
    if (minutes < 60) return `${minutes} 分钟`;
    const hours = Math.floor(minutes / 60);
    const remainder = minutes % 60;
    return remainder ? `${hours} 小时 ${remainder} 分钟` : `${hours} 小时`;
  }

  function activityText(job) {
    if (typeof job.phase_inflight !== "number") return "";
    const parts = [
      `在途 ${job.phase_inflight}`,
      `${job.phase_saving ? "正在保存" : "待保存"} ${job.phase_pending_save || 0}`,
      `已保存 ${job.phase_saved || 0}`,
    ];
    if (job.phase_save_failed) parts.push(`未保存 ${job.phase_save_failed}`);
    if (Number.isFinite(job.phase_idle_seconds)) {
      parts.push(`最近进展 ${formatDuration(job.phase_idle_seconds)}前`);
    }
    return ` · ${parts.join(" · ")}`;
  }

  function describe(job) {
    if (!job) return "";
    if (job.status === "preparing") return job.stage || "正在读取当前筛选账号…";
    const done = Number(job.done || 0), total = Number(job.total || 0);
    if (job.status === "failed") {
      return `${job.stage || "智能测试失败"}${job.failure_message ? `：${job.failure_message}` : ""} · 已处理 ${done} / ${total} · 剩余 ${Math.max(0, total - done)} 个待处理`;
    }
    const healthErrors = Number(job.health_error || 0) + Number(job.health_failed || 0);
    const tokenErrors = Number(job.token_error || 0);
    const phaseLabels = {fast: "第1步 校验AT与存活", repair: "第2步 刷新AT或重登复验"};
    const phase = phaseLabels[job.phase] || "智能测试";
    const phaseProgress = isActive(job) && job.phase_total
      ? ` · 本阶段 ${Number(job.phase_done || 0)} / ${Number(job.phase_total)}`
      : "";
    const phaseRate = Number(job.phase_rate_per_second || 0);
    const phaseEta = Number(job.phase_eta_seconds || 0);
    const phaseTiming = job.status === "running" && phaseRate > 0 && (job.phase_idle_seconds ?? 0) < 30
      ? ` · ${phaseRate.toFixed(1)} 个/秒${phaseEta > 0 ? ` · 预计剩余 ${formatDuration(phaseEta)}` : ""}`
      : "";
    const adaptive = [];
    const concurrency = Number(job.effective_concurrency || job.concurrency || 0);
    if (concurrency) adaptive.push(`自适应并发 ${concurrency}`);
    if (Number.isFinite(job.adaptive_cpu_percent)) adaptive.push(`CPU ${job.adaptive_cpu_percent.toFixed(0)}%`);
    if (Number.isFinite(job.adaptive_memory_percent)) adaptive.push(`内存 ${job.adaptive_memory_percent.toFixed(0)}%`);
    if (Number(job.adaptive_rate_limited_percent) > 0) adaptive.push(`429 ${Number(job.adaptive_rate_limited_percent).toFixed(1)}%`);
    if (Number(job.adaptive_timeout_percent) > 0) adaptive.push(`超时 ${Number(job.adaptive_timeout_percent).toFixed(1)}%`);
    if (job.adaptive_reason) adaptive.push(String(job.adaptive_reason));
    const reauthRequired = Number(job.reauth_unresolved ?? job.health_reauth_required ?? job.token_reauth_required ?? 0);
    const reviewPending = Number(job.reauth_review_pending ?? 0);
    const manualReview = Number(job.manual_review ?? 0);
    const reviewDetail = job.manual_review == null ? "" : ` · 人工复核 ${manualReview}`;
    const pendingDetail = reviewPending > 0 ? ` · 登录请求待核实 ${reviewPending}` : "";
    const checkErrors = Number(job.infrastructure_error ?? Math.max(tokenErrors, healthErrors));
    const checkErrorLabel = job.infrastructure_error == null ? "未细分异常" : "检测未确认";
    const deactivated = Number(job.health_invalid ?? job.token_deactivated ?? 0);
    const unresolved = reauthRequired + reviewPending + manualReview + deactivated + checkErrors;
    const outcome = job.status === "stopping" ? "正在停止，等待在途任务和结果保存"
      : job.status === "stopped" ? "智能测试已停止"
      : job.status === "completed" ? (unresolved > 0 ? "处理完成，仍有账号待处理" : "智能测试完成")
      : phase;
    return `${outcome} · 已处理 ${done} / ${total}${phaseProgress}`
      + (isActive(job) ? activityText(job) : "")
      + phaseTiming
      + (adaptive.length ? ` · ${adaptive.join(" · ")}` : "")
      + ` · 今日正常跳过 ${job.today_skipped || 0}`
      + ` · AT 有效 ${job.token_valid || 0} · 查出 AT 失效 ${job.fast_token_invalid || 0}`
      + ` · 已修复 ${job.token_repaired || 0} · 仍需重登 ${reauthRequired}${pendingDetail}${reviewDetail}`
      + ` · 账号失效 ${deactivated} · 限流 ${job.health_limited || 0}`
      + ` · ${checkErrorLabel} ${checkErrors}`;
  }

  function describeOffer(job) {
    if (!job) return "";
    const done = Number(job.done || 0), total = Number(job.total || 0);
    const stages = {
      queued: "优惠检测排队中", stopping: "正在收尾", stopped: "优惠检测已停止",
      failed: "优惠检测失败", completed: "优惠检测完成",
    };
    const parts = [stages[job.status] || "优惠检测", `已处理 ${done} / ${total}`];
    if (Number.isSafeInteger(job.not_dispatched)) {
      if (isActive(job)) {
        parts.push(`在途 ${job.in_flight || 0}`, `${job.saving ? "正在保存" : "待保存"} ${job.pending_save || 0}`);
      }
      if (job.not_dispatched) parts.push(`未派发 ${job.not_dispatched}`);
    } else if (["stopping", "stopped", "failed"].includes(job.status)) {
      parts.push(`尚无结果 ${Math.max(0, total - done)}`);
    }
    if (job.stop_reason) parts.push(job.stop_reason);
    else if (job.status === "failed" && job.error) parts.push(job.error);
    if (job.status === "running") {
      if (job.concurrency) parts.push(`自适应并发 ${job.concurrency}`);
      const cpu = job.adaptive_cpu_percent, memory = job.adaptive_memory_percent;
      if (Number.isFinite(cpu)) parts.push(`CPU ${cpu.toFixed(0)}%`);
      if (Number.isFinite(memory)) parts.push(`内存 ${memory.toFixed(0)}%`);
      if (!Number.isFinite(cpu) && !Number.isFinite(memory)) parts.push("CPU／内存待采样");
      if (Number(job.adaptive_timeout_percent) > 0) {
        parts.push(`采样超时 ${Number(job.adaptive_timeout_percent).toFixed(1)}%`);
      }
      if (Number(job.adaptive_failure_percent) > 0) {
        parts.push(`代理／上游异常 ${Number(job.adaptive_failure_percent).toFixed(1)}%`);
      }
      if (job.adaptive_reason) parts.push(job.adaptive_reason);
    }
    if (job.mode === "plus_and_team") {
      parts.push(`PLUS 0 元 ${job.eligible || 0}`, `PLUS 半价 ${job.discount || 0}`,
        `TEAM 0 元 ${job.team_eligible || 0}`, `无优惠 ${job.no_offer || 0}`, `未检测 ${job.unchecked || 0}`);
    } else if (job.mode === "team_trial") {
      parts.push(`TEAM 0 元 ${job.eligible || 0}`, `Team 无优惠 ${job.ineligible || 0}`);
    } else {
      parts.push(`PLUS 0 元 ${job.eligible || 0}`, `PLUS 半价 ${job.discount || 0}`, `无优惠 ${job.ineligible || 0}`);
    }
    if (job.active) parts.push(`已订阅 ${job.active}`);
    if (job.unknown && job.mode !== "plus_and_team") parts.push(`待复测 ${job.unknown}`);
    if (job.team_failed) parts.push(`Team 检测失败 ${job.team_failed}`);
    if (job.at_renewed) parts.push(`AT 已续期 ${job.at_renewed}`);
    const labels = {
      proxy_connection: "代理连接失败", timeout: "请求超时", invalid_at: "AT 续期失败",
      needs_relogin: "需要重登", identity_mismatch: "账号身份不匹配", review_required: "需人工复核",
      account_info_timeout: "账号信息查询超时", account_timeout: "账号流程超时",
      subscription_timeout: "订阅查询超时", coupon_timeout: "优惠查询超时",
      offer_timeout: "优惠流程超时", rate_limited: "接口限流", forbidden: "接口拒绝",
      upstream_error: "上游故障", local_storage: "本地保存失败", invalid_response: "响应异常",
    };
    const reasons = Object.entries(job.failure_reasons || {})
      .filter(([, count]) => Number(count) > 0)
      .sort((a, b) => Number(b[1]) - Number(a[1]))
      .map(([name, count]) => `${labels[name] || "其他异常"} ${Number(count).toLocaleString("zh-CN")}`)
      .join("、");
    parts.push(`检测失败 ${job.failed || 0}${reasons ? `（${reasons}）` : ""}`);
    return parts.join(" · ");
  }

  window.accountCheckProgress = {createPoller, describe, describeOffer, isActive, withTimeout};
})();
