(() => {
  "use strict";
  const terminal = new Set(["success", "failed", "skipped", "cancelled"]);
  const MAX_CONCURRENCY = 300;
  const HALL_CAPACITY = 100;
  const DISPLAY_TASK_LIMIT = 500;
  const MAX_TASK_TOTAL = 100000;
  const pages = {
    register: ["注册大厅", "REGISTRATION STUDIO", "让每一步进度都看得见。"],
    accounts: ["FREE库", "FREE ACCOUNT LIBRARY", "查看账号总库并按状态检测、筛选和导出。"],
    "one-stop": ["一条龙", "GOPAY CHECKOUT", "提链、自动支付与账号状态同步。"],
    pool: ["邮箱池", "MAILBOX WORKSPACE", "主邮箱与别名，一行看清收码和注册进度。"],
    proxies: ["代理池", "PROXY WORKSPACE", "管理出口线路，让任务有序出发。"],
    trash: ["回收站", "MAILBOX RECYCLE BIN", "删除的邮箱先放在这里，需要时可以恢复。"],
    "plus-library": ["PLUS库", "PLUS ACCOUNT LIBRARY", "集中查看历史收录和已确认 PLUS 的账号。"],
    "sold-library": ["已售账号库", "SOLD ACCOUNT LIBRARY", "集中保存已售出的 PLUS 账号并按勾选结果导出。"],
    config: ["运行配置", "STUDIO SETTINGS", "检查运行环境，安排好每一个细节。"],
    "traffic-audit": ["流量审计", "NETWORK TRAFFIC AUDIT", "分清代理与直连，定位异常流量消耗。"],
  };
  let job = {}, tasks = [], backgroundTasks = [], recovery = {}, taskView = "main";
  let preview = true, touched = false, runKey = "", structure = 0;
  const laneByTask = new Map(), stageByTask = new Map();
  const animatedSuccesses = new Set(), successArrivalQueue = [];
  let successTrackingReady = false, userStartedRun = false, successArrivalTimer = 0;
  let accountCountInitialized = false, accountCountDisplayed = 0, accountCountTarget = 0, accountCountCatchupTimer = 0;
  const wallPanels = {
    heading: $("workspace-heading"),
    controls: $("task-control-panel"),
    results: $("result-panel"),
  };
  const hallSummary = {target: document.querySelector(".batch-target"), status: $("pipeline-summary")};
  const panelStorage = $("wall-panel-storage");

  function parkWallPanels() {
    for (const panel of Object.values(wallPanels)) panelStorage.appendChild(panel);
    for (const node of Object.values(hallSummary)) panelStorage.appendChild(node);
  }

  function mountWallPanels() {
    const controls = $("wall-control-content"), results = $("wall-result-content");
    if (!controls || !results) return;
    if (currentTab === "register") ($("wall-heading-content") || controls).appendChild(wallPanels.heading);
    controls.appendChild(wallPanels.controls);
    results.appendChild(wallPanels.results);
    const summary = $("hall-batch-summary");
    if (summary) for (const node of Object.values(hallSummary)) summary.appendChild(node);
  }
  const number = (value, max) => Math.max(1, Math.min(max, Math.trunc(Number(value) || 1)));

  function paintAccountCount(value) {
    const counter = $("pill-accounts");
    if (!counter) return;
    counter.textContent = String(Math.max(0, Math.trunc(value)));
  }

  function catchUpAccountCount(delay = 8000) {
    if (accountCountDisplayed >= accountCountTarget || accountCountCatchupTimer) return;
    accountCountCatchupTimer = setTimeout(() => {
      accountCountCatchupTimer = 0;
      if (successArrivalQueue.length) {
        catchUpAccountCount(2000);
        return;
      }
      if (accountCountDisplayed >= accountCountTarget) return;
      accountCountDisplayed += 1;
      paintAccountCount(accountCountDisplayed);
      animateAccountIncrement();
      if (accountCountDisplayed < accountCountTarget) catchUpAccountCount(90);
    }, delay);
  }

  function syncAccountCount(value) {
    const next = Math.max(0, Math.trunc(Number(value) || 0));
    accountCountTarget = next;
    if (!accountCountInitialized) {
      accountCountInitialized = true;
      accountCountDisplayed = next;
      paintAccountCount(next);
      return;
    }
    if (next <= accountCountDisplayed || (!job.running && !successArrivalQueue.length)) {
      accountCountDisplayed = next;
      paintAccountCount(next);
      clearTimeout(accountCountCatchupTimer);
      accountCountCatchupTimer = 0;
      return;
    }
    // The account row is committed slightly before the task status becomes
    // success. Hold the visible total briefly so the arrival animation can
    // perform the actual +1 instead of showing an already-incremented number.
    catchUpAccountCount();
  }

  function animateAccountIncrement() {
    const card = document.querySelector(".overview-accounts");
    if (!card) return;
    const badge = document.createElement("span");
    badge.className = "account-arrival-badge";
    badge.textContent = "+1";
    badge.setAttribute("aria-hidden", "true");
    card.appendChild(badge);
    setTimeout(() => badge.remove(), 1050);
  }

  function commitAccountArrival() {
    // A success card can be replayed by task-history polling.  Only a real
    // committed account-count increase owns a +1 animation.
    if (accountCountTarget <= accountCountDisplayed) return;
    accountCountDisplayed += 1;
    paintAccountCount(accountCountDisplayed);
    animateAccountIncrement();
    if (accountCountDisplayed >= accountCountTarget) {
      clearTimeout(accountCountCatchupTimer);
      accountCountCatchupTimer = 0;
    }
  }

  function drainSuccessArrivals() {
    clearTimeout(successArrivalTimer);
    successArrivalTimer = 0;
    const card = successArrivalQueue.shift();
    if (!card) return;
    commitAccountArrival();
    if (successArrivalQueue.length) successArrivalTimer = setTimeout(drainSuccessArrivals, 70);
  }

  function queueSuccessArrivals(cards) {
    if (!cards.length) return;
    successArrivalQueue.push(...cards);
    if (!successArrivalTimer) {
      successArrivalTimer = setTimeout(() => {
        successArrivalTimer = 0;
        drainSuccessArrivals();
      }, 60);
    }
  }

  function trackSuccessArrivals(incoming) {
    const successes = incoming.filter(card => card.status === "success");
    let arrivals = [];
    if (!successTrackingReady) {
      for (const card of successes) animatedSuccesses.add(`${runKey}:${card.index}`);
      successTrackingReady = true;
    } else {
      arrivals = successes.filter(card => !animatedSuccesses.has(`${runKey}:${card.index}`));
      for (const card of arrivals) animatedSuccesses.add(`${runKey}:${card.index}`);
    }
    if (arrivals.length && taskView === "main" && !preview) {
      requestAnimationFrame(() => queueSuccessArrivals(arrivals));
    }
  }

  function taskTicket(id, status) {
    return `<span class="queue-ticket" data-person-id="${id}" data-status="${status}" title="任务 ${id} · ${{ queued: "排队", success: "完成", failed: "失败", skipped: "跳过", cancelled: "已取消" }[status] || "办理中"}">${id}</span>`;
  }

  function stage(text) {
    if (/补密码|TOTP|MFA|二步|2FA|安全字段|会话验证完成|security_pending|enroll/i.test(text)) return 4;
    if (/账号资料|about-you|create_account/i.test(text)) return 3;
    if (/验证码|邮箱验证|email-verification|password|提交.*密码|设置.*密码/i.test(text)) return 2;
    if (/NextAuth|建立 ChatGPT 会话|授权|authorize|OAuth|PKCE/i.test(text)) return 1;
    if (/创建邮箱|邮箱创建|slot unavailable|pool is empty/i.test(text)) return 0;
    return null;
  }

  function failedOperation(card, position) {
    const detail = `${card?.error || ""} ${card?.step || ""}`;
    if (/验证码.*超时|otp.*timeout|code.*timeout|未返回.*验证码/i.test(detail)) return "验证码超时";
    if (/slot unavailable|pool is empty|无可用邮箱|邮箱.*不可用/i.test(detail)) return "邮箱不可用";
    if (/identity_verification_required|身份验证/i.test(detail)) return "身份验证受阻";
    if (/proxy|代理|curl:\s*\(/i.test(detail)) return "代理连接失败";
    return position >= 0 ? `注册失败 · ${["领取邮箱", "登录授权", "收码与设置密码", "填写账号资料", "密码与二步验证"][position]}` : "注册失败";
  }

  function compactOperation(card, position) {
    if (!card) return "";
    if (card.status === "queued") return "等待工位";
    if (card.status === "success") return "注册完成";
    if (card.status === "pending") return "已建号，待补全";
    if (card.status === "failed") return failedOperation(card, position).replace(/^注册失败 · /, "") || "注册失败";
    if (card.status === "skipped") return "已跳过";
    if (card.status === "cancelled") return "已取消";
    const detail = String(card.step || card.error || "");
    if (/Sentinel.*(完成|成功)/i.test(detail)) return "安全校验完成";
    if (/Sentinel/i.test(detail)) return "安全校验中";
    if (/已保存当前注册凭据|账号已建立|注册断点/i.test(detail)) return "补密码与 2FA";
    if (/等待.*验证码|收码|取码/i.test(detail)) return "等待邮箱验证码";
    if (/发送.*验证码|补发.*验证码/i.test(detail)) return "发送验证码";
    if (/校验.*验证码|验证.*验证码/i.test(detail)) return "校验验证码";
    if (/TOTP|MFA|2FA|二步/i.test(detail)) return "设置 2FA";
    if (/补密码|重置密码|设置密码/i.test(detail)) return "补设密码";
    if (/账号资料|姓名|出生日期|about-you/i.test(detail)) return "填写账号资料";
    if (/ChatGPT 会话|登录会话|授权|OAuth|PKCE/i.test(detail)) return "建立登录会话";
    if (/代理|proxy|curl:/i.test(detail)) return "连接代理";
    if (/邮箱|领取/i.test(detail)) return "领取邮箱";
    return ["领取邮箱", "登录授权", "邮箱验证", "账号资料", "密码与 2FA"][position] || "正在注册";
  }

  function rebuild() {
    const count = HALL_CAPACITY;
    if (!$("front-room")) {
      parkWallPanels();
      $("pipeline-lanes").innerHTML = `<div id="front-room" class="front-room">
        <section class="front-room-wall" aria-label="正面居中的大厅背景墙">
          <div class="front-wall-molding" aria-hidden="true"></div>
          <div id="wall-heading-content" class="front-board-status"></div>
          <section class="front-board front-task-board" aria-label="任务设置与办理进度">
            <div class="front-task-toolbar">
              <div id="wall-control-content" class="wall-board-content front-control-board" data-wall-board="control"></div>
            </div>
            <div id="wall-result-content" class="wall-board-content front-result-board" data-wall-board="result"></div>
          </section>
          <div class="front-wall-skirting" aria-hidden="true"></div>
        </section>
        <section class="front-room-floor" aria-label="窗口下方纵向排队办理">
          <svg class="front-floor-grid" viewBox="0 0 1200 500" preserveAspectRatio="none" aria-hidden="true"><g fill="none" stroke="#d1bd97" stroke-width="1.5">${Array.from({length:9},(_,i)=>`<path d="M${240+i*90} 0L${-600+i*300} 500"/>`).join("")}<path d="M0 65H1200M0 150H1200M0 255H1200M0 395H1200"/></g></svg>
          <div class="front-floor-caption">
            <div id="hall-batch-summary" class="hall-batch-summary" aria-label="办理目标与排队状态"></div>
            <div class="front-task-view-switch" role="tablist" aria-label="任务图卡界面">
              <button type="button" role="tab" data-task-view="main" aria-selected="${taskView === "main"}">主界面</button>
              <button type="button" role="tab" data-task-view="background" aria-selected="${taskView === "background"}">副界面</button>
            </div>
            <span class="front-direction-note">实时执行进度</span>
          </div>
          <div class="front-lanes-scroll" tabindex="0" role="group" aria-label="显示前 100 个工位的当前执行步骤"><div id="front-counters" class="front-counters"></div></div>
          <div class="front-finished" hidden><div class="front-zone-heading"><b>办理结束</b><span id="hall-end-count"></span></div><div id="hall-exit" class="hall-exit"></div></div>
        </section>
      </div>`;
      mountWallPanels();
    }
    structure = count;
    $("front-counters").innerHTML = Array.from({length:count},(_,i)=>`<div class="front-lane" data-lane="${i}">
      <article class="hall-counter front-counter" data-counter="${i}">
        <div class="front-counter-sign"><span class="counter-number">${String(i+1).padStart(2,"0")} 号</span><span class="counter-state">就绪</span></div>
        <div class="front-counter-stage"><span class="counter-phase"></span><b class="counter-operation"></b></div>
      </article>
      <div class="lane-queue-heading"><svg viewBox="0 0 20 12" aria-hidden="true"><path d="M4 9L10 3L16 9"/></svg><span class="lane-queue-count"></span></div>
      <div class="lane-queue" data-queue="${i}" aria-label="${i+1} 号工位排队任务号"></div>
    </div>`).join("");
  }

  function setHTML(element, value) {
    if (element._content !== value) { element.innerHTML = value; element._content = value; }
  }

  function render() {
    const backgroundView = taskView === "background";
    const unlimited = job.params?.quantity_mode === "unlimited";
    const successTarget = number(
      preview
        ? $("f-total").value
        : job.params?._success_target || job.params?._requested_total || job.total || job.params?.total || $("f-total").value,
      MAX_TASK_TOTAL,
    );
    const attemptCount = preview ? 0 : Math.max(0, Math.trunc(Number(job.params?.attempt_count) || 0));
    const total = unlimited
      ? number(job.total || job.params?.total || $("f-total").value, MAX_TASK_TOTAL)
      : Math.max(successTarget, attemptCount);
    const displayTotal = Math.min(total, DISPLAY_TASK_LIMIT);
    const targetConcurrency = backgroundView
      ? number(Math.max(Number(recovery.active_limit || 1), Number(recovery.active_count || 0)), MAX_CONCURRENCY)
      : number(preview ? $("f-concurrency").value : job.params?.concurrency || $("f-concurrency").value, MAX_CONCURRENCY);
    const count = Math.min(targetConcurrency, HALL_CAPACITY);
    const effectiveConcurrency = preview
      ? targetConcurrency
      : number(job.params?.effective_concurrency || targetConcurrency, MAX_CONCURRENCY);
    updateRegistrationProgress(preview ? {total: successTarget, params: {quantity_mode: "fixed", _success_target: successTarget, attempt_count: 0}} : job);
    if ($("tab-register").hidden || $("hall-panel").hidden) return;
    if (structure !== HALL_CAPACITY || !$("front-room")) rebuild();
    // Unlimited runs reuse the same 100 visible workstations forever.  Do not
    // hide task 101+ merely because its cumulative task number exceeds the
    // workstation count.
    const rows = backgroundView
      ? backgroundTasks
      : preview ? [] : unlimited
      ? tasks
      : tasks.filter(t => t.index >= 1 && t.index <= displayTotal);
    const byID = new Map(rows.map(t => [Number(t.index), t]));
    const activeRows = rows.filter(t => t.status === "running" || t.status === "queued");
    const busy = activeRows.filter(t => t.status === "running");
    const queuedRows = activeRows.filter(t => t.status === "queued");
    const liveSlots = Number(job.params?.registration_active_slots);
    const activeSlotCount = preview ? 0 : Number.isFinite(liveSlots) ? Math.max(0, liveSlots) : activeRows.length;
    const pickupWaitingSlots = preview ? 0 : Math.max(0, Number(job.params?.pickup_waiting_slots || 0));
    const occupied = new Set();
    for (const card of activeRows) {
      const old = laneByTask.get(card.index);
      const lane = old !== undefined && old < count && !occupied.has(old) ? old : Array.from({ length: count }, (_, i) => i).find(i => !occupied.has(i));
      if (lane !== undefined) { laneByTask.set(card.index, lane); occupied.add(lane); }
    }
    for (const card of rows) {
      if (!laneByTask.has(card.index) || laneByTask.get(card.index) >= count) laneByTask.set(card.index, (card.index - 1) % count);
      let lastStage = stageByTask.get(card.index) ?? 0;
      for (const step of [...(card.steps || []), { text: card.step || card.error || "" }]) {
        const value = stage(step.text || "");
        if (value !== null) lastStage = Math.max(lastStage, value);
      }
      if (card.status === "success" || card.status === "pending") lastStage = 4;
      stageByTask.set(card.index, lastStage);
    }
    const waiting = unlimited ? queuedRows.map(card => card.index) : [];
    const completed = rows.filter(card => terminal.has(card.status) || card.status === "pending");
    if (!backgroundView && !unlimited) {
      for (let id = 1; id <= displayTotal; id++) {
        const card = byID.get(id);
        if (!card || card.status === "queued") waiting.push(id);
      }
    }
    const draining = Boolean(job.running && job.drain_requested);
    $("pipeline-lanes").classList.toggle("pipeline-paused", !backgroundView && Boolean(job.paused) && !preview);
    $("pipeline-lanes").classList.toggle("background-task-view", backgroundView);
    $("pipeline-summary").textContent = backgroundView
      ? `${recovery.full_power ? "全力补全" : "注册共享"} · 配置目标 ${Number(recovery.target_concurrency || targetConcurrency)} · 实际工位 ${Number(recovery.scheduler_workers || targetConcurrency)} · 当前安全上限 ${Number(recovery.active_limit || targetConcurrency)} · 待处理 ${Number(recovery.pending_count || 0)}（可执行 ${Number(recovery.ready_count || 0)} / 冷却 ${Number(recovery.cooldown_count || 0)}） · 办理 ${busy.length} · ${recovery.enabled === false ? "已暂停" : busy.length ? "补全中" : "空闲中"}`
      : `显示前 ${HALL_CAPACITY} 个工位 · ${!unlimited ? `完整成功 ${Number(job.success || 0)}/${successTarget} · 已尝试 ${attemptCount}/${Number(job.params?._max_attempts || successTarget)} · ` : ""}目标并发 ${targetConcurrency} · 当前扩容上限 ${effectiveConcurrency} · 当前派发 ${activeSlotCount}${pickupWaitingSlots ? `（取件等待 ${pickupWaitingSlots}）` : ""} · ${!unlimited && total > displayTotal ? `展示前 ${displayTotal} 个 · ` : ""}排队 ${waiting.length} · 办理 ${busy.length} · ${preview ? "预览" : draining ? "正在停止" : job.paused ? "已暂停" : job.running ? "办理中" : job.pending ? "副线程补全队列" : "已结束"}`;
    const waitingByLane = Array.from({length:count}, () => []);
    if (!unlimited) for (const id of waiting) waitingByLane[laneByTask.get(id) ?? (id - 1) % count].push(id);
    const held = new Set();
    const operations = ["领取邮箱", "登录授权", "收码与设置密码", "填写账号资料", "密码与二步验证"];
    const activeByLane = new Map(activeRows.map(card => [laneByTask.get(card.index), card]));
    // Secondary history belongs below the workstations. Finished and cooldown
    // cards never reserve a live slot or mask an actually idle worker.
    const completedByLane = new Map(backgroundView ? [] : completed.map(card => [laneByTask.get(card.index), card]));
    // An account explicitly blocked by official identity verification is
    // discarded locally. Keep its failure in the task history, but leave its
    // registration workstation visually empty for the next account.
    if (!backgroundView) for (const [lane, card] of completedByLane) {
      if (card.status === "failed" && /identity_verification_required|官方.*身份验证/i.test(`${card.error || ""} ${card.step || ""}`)) {
        completedByLane.delete(lane);
      }
    }
    for (let windowIndex = 0; windowIndex < HALL_CAPACITY; windowIndex++) {
      const counter = document.querySelector(`[data-counter="${windowIndex}"]`);
      const active = activeByLane.get(windowIndex);
      const previous = completedByLane.get(windowIndex);
      const standby = windowIndex >= count;
      const laneElement = counter.closest(".front-lane");
      laneElement.classList.toggle("is-standby", standby);
      laneElement.hidden = backgroundView && standby;
      const agent = active || previous;
      const position = agent ? stageByTask.get(agent.index) || 0 : -1;
      counter.classList.toggle("is-busy", Boolean(active));
      counter.classList.toggle("is-failed", !active && agent?.status === "failed");
      counter.classList.toggle("is-success", !active && agent?.status === "success");
      counter.classList.toggle("is-pending", previous?.status === "pending");
      const outcome = backgroundView
        ? {success: "补全完成", failed: "补全失败", skipped: "已跳过", cancelled: "已取消", pending: "等待下次处理"}
        : {success: "注册完成", failed: failedOperation(agent, position), skipped: "已跳过", cancelled: "已取消", pending: "已转副线程补全"};
      const rawOperation = active
        ? (active.step || (active.status === "queued" ? "等待任务资源" : backgroundView ? "副线程正在处理" : operations[position]))
        : previous ? (previous.step || outcome[previous.status]) : "";
      const operation = backgroundView ? rawOperation : compactOperation(agent, position);
      counter.querySelector(".counter-phase").textContent = agent && !backgroundView && ["running", "success", "failed", "pending"].includes(agent.status)
        ? `第 ${position + 1}/5 步` : "";
      counter.querySelector(".counter-operation").textContent = operation || "";
      counter.dataset.stage = String(position);
      counter.querySelector(".counter-state").textContent = standby ? "未启用" : active?.status === "queued" ? "排队中" : active
        ? (!backgroundView && job.paused ? "已暂停" : "正在办理")
        : previous
          ? ({success: "已完成", failed: "失败", skipped: "已跳过", cancelled: "已取消", pending: backgroundView ? "待重试" : "转副线程"}[previous.status])
          : backgroundView ? "空闲" : preview ? "就绪" : draining ? "正在停止" : job.running ? "空闲" : "休息中";
      counter.querySelector(".counter-number").textContent = agent
        ? `${backgroundView ? "副" : ""}${String(windowIndex + 1).padStart(2, "0")}号 · #${agent.index}`
        : `${backgroundView ? "副" : ""}${String(windowIndex + 1).padStart(2, "0")}号`;
      if (agent) {
        if (terminal.has(agent.status) || agent.status === "pending") held.add(agent.index);
        counter.dataset.personId = String(agent.index);
        counter.dataset.status = agent.status;
        const note = `#${agent.index} · ${!backgroundView && ["running", "success", "failed", "pending"].includes(agent.status) ? `第 ${position + 1}/5 步 · ` : ""}${agent.error || agent.step || "等待下一步"}`;
        counter.title = `${agent.email || ""} ${note}`;
      } else {
        delete counter.dataset.personId;
        delete counter.dataset.status;
        counter.removeAttribute("title");
      }
      const lane = counter.closest(".front-lane"), queue = lane.querySelector(".lane-queue");
      const queued = waitingByLane[windowIndex] || [];
      lane.querySelector(".lane-queue-count").textContent = queued.length ? `排队 ${queued.length}` : "";
      queue.classList.toggle("is-empty", !queued.length);
      setHTML(queue, queued.map(id => taskTicket(id,"queued")).join(""));
    }
    const leaving = completed.filter(card => backgroundView || !held.has(card.index)).slice(-100);
    $("hall-end-count").textContent = backgroundView
      ? `最近 ${completed.length} 条副线程结果`
      : `${completed.length} 个注册任务已结束`;
    document.querySelector(".front-finished").hidden = !completed.length;
    setHTML($("hall-exit"), leaving.length ? leaving.map(card => taskTicket(card.index, card.status)).join("") : '<span class="hint">办理结束后，在这里领取结果。</span>');
  }

  window.pipelineUI = {
    updateJob(next) {
      if (next.started_at && next.started_at !== runKey) {
        runKey = next.started_at;
        laneByTask.clear(); stageByTask.clear(); animatedSuccesses.clear(); successArrivalQueue.length = 0;
        clearTimeout(successArrivalTimer); successArrivalTimer = 0;
        successTrackingReady = userStartedRun;
        userStartedRun = false;
        if (!touched || next.running) preview = false;
      }
      job = next;
      if (job.running) {
        preview = false; touched = false;
        if (job.params?.quantity_mode !== "unlimited" && (job.total || job.params?.total)) {
          $("f-total").value = number(job.params?._success_target || job.params?._requested_total || job.total || job.params.total, MAX_TASK_TOTAL);
        }
        if (job.params?.concurrency && !concurrencyInputDirty && document.activeElement !== $("f-concurrency")) {
          $("f-concurrency").value = number(job.params.concurrency, MAX_CONCURRENCY);
        }
        if (job.params?.quantity_mode) $("f-quantity-mode").value = job.params.quantity_mode;
      }
      $("f-quantity-mode").disabled = Boolean(job.running);
      $("f-total").disabled = Boolean(job.running) || $("f-quantity-mode").value === "unlimited";
      $("f-concurrency").disabled = Boolean(
        job.running && (job.drain_requested || job.params?.operation === "recovery")
      );
      if (typeof syncRegistrationQuantityMode === "function") syncRegistrationQuantityMode(false);
      render();
    },
    updateTasks(next) {
      const incoming = Array.isArray(next) ? next : [];
      trackSuccessArrivals(incoming);
      tasks = incoming;
      render();
    },
    updateTaskEvents(next) { trackSuccessArrivals(Array.isArray(next) ? next : []); },
    updateBackgroundTasks(next) { backgroundTasks = Array.isArray(next) ? next : []; render(); },
    updateRecovery(next) { recovery = next || {}; render(); },
    updateAccountCount(next) { syncAccountCount(next); },
    started() {
      preview = false; touched = false; tasks = []; laneByTask.clear(); stageByTask.clear();
      animatedSuccesses.clear(); successArrivalQueue.length = 0;
      clearTimeout(successArrivalTimer); successArrivalTimer = 0;
      successTrackingReady = true; userStartedRun = true;
    },
    render,
  };
  $("pipeline-lanes").addEventListener("click", event => {
    const button = event.target.closest("[data-task-view]");
    if (!button) return;
    taskView = button.dataset.taskView === "background" ? "background" : "main";
    laneByTask.clear();
    stageByTask.clear();
    document.querySelectorAll("[data-task-view]").forEach(item => {
      item.setAttribute("aria-selected", String(item.dataset.taskView === taskView));
    });
    render();
  });
  for (const id of ["f-total", "f-concurrency", "f-quantity-mode"]) $(id).addEventListener("input", () => { if (!job.running) { preview = true; touched = true; laneByTask.clear(); stageByTask.clear(); render(); } });
  for (const button of document.querySelectorAll("nav button[data-tab]")) button.addEventListener("click", () => {
    const [title, eyebrow, subtitle] = pages[button.dataset.tab];
    $("current-page-name").textContent = title;
    $("page-title").textContent = title;
    $("page-eyebrow").textContent = eyebrow; $("page-subtitle").textContent = subtitle;
    if (button.dataset.tab === "register") { mountWallPanels(); render(); }
    else panelStorage.appendChild(wallPanels.heading);
  });
  for (const id of ["view-hall", "view-log"]) $(id).addEventListener("click", () => {
    const hall = id === "view-hall";
    $("hall-panel").hidden = !hall; $("log-panel").hidden = hall;
    $("view-hall").setAttribute("aria-selected", String(hall));
    $("view-log").setAttribute("aria-selected", String(!hall));
    if (hall) render();
  });
  render();
})();
