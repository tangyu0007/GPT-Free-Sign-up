"use strict";

const assert = require("node:assert/strict");
const {readFileSync} = require("node:fs");
const {join} = require("node:path");
const {test} = require("node:test");
const vm = require("node:vm");

const page = readFileSync(join(__dirname, "../web/index.html"), "utf8");
const script = readFileSync(join(__dirname, "../web/account-check-progress.js"), "utf8");
const start = page.indexOf("const smartCheckProgress = window.accountCheckProgress;");
const end = page.indexOf("function planJobText(", start);
assert.ok(start > 0 && end > start);
assert.match(page, /<script src="\/assets\/account-check-progress\.js\?v=[^"]+"><\/script>/);
const integration = page.slice(start, end);
const offerStart = page.indexOf("const offerCheckProgress = window.accountCheckProgress;");
const offerEnd = page.indexOf("function healthJobText(", offerStart);
assert.ok(offerStart > 0 && offerEnd > offerStart);
const offerIntegration = page.slice(offerStart, offerEnd);

function setup(api, mode = "combined") {
  const timers = new Map();
  const renders = [];
  let nextTimer = 1;
  const feedback = {};
  const context = vm.createContext({
    window: {},
    AbortController,
    setTimeout(callback, delay) {
      const id = nextTimer++;
      timers.set(id, {callback, delay});
      return id;
    },
    clearTimeout(id) { timers.delete(id); },
    accountCombinedJobId: "",
    accountCombinedActionBusy: false,
    accountCombinedStopping: false,
    accountOfferJobId: "",
    accountOfferActionBusy: false,
    accountOfferStopping: false,
    accountAppliedParams: {},
    reloads: 0,
    savedRefreshes: 0,
    api,
    updateAccountActionAvailability() {},
    renderAccountTaskProgress(_kind, job, detail) { renders.push({job, detail}); },
    loadAccounts() { context.reloads++; },
    markAccountFiltersDirty() { context.savedRefreshes++; },
    $() { return feedback; },
  });
  vm.runInContext(script, context);
  vm.runInContext(mode === "offer" ? offerIntegration : integration, context);
  return {
    context,
    feedback,
    renders,
    delays: () => [...timers.values()].map(({delay}) => delay),
    async fire(delay) {
      const timer = [...timers].find(([, item]) => item.delay === delay);
      assert.ok(timer, `missing timer with delay ${delay}`);
      timers.delete(timer[0]);
      await timer[1].callback();
    },
    refresh: () => vm.runInContext(mode === "offer" ? "accountOfferProgress.refresh()" : "accountCombinedProgress.refresh()", context),
    stop: () => vm.runInContext(mode === "offer" ? "startAccountOfferCheck()" : "startAccountCombinedCheck()", context),
  };
}

const running = {job_id: "original", status: "running", phase: "repair", done: 5, total: 10};

test("a missing job clears the stale stop button and preserves the last counters", async () => {
  const replies = [{job: running}, {job: null}];
  const page = setup(async (url, options) => {
    assert.equal(url, "/api/accounts/combined-check/progress?summary=true");
    assert.ok(options.signal);
    return replies.shift();
  });
  await page.refresh();
  await page.fire(1200);
  assert.equal(page.context.accountCombinedJobId, "");
  assert.equal(page.renders.at(-1).job.status, "unavailable");
  assert.equal(page.renders.at(-1).job.done, 5);
  assert.deepEqual(page.delays(), []);
});

test("a replacement job is followed through completion", async () => {
  const next = {...running, job_id: "replacement"};
  const replies = [{job: running}, {job: next}, {job: {...next, status: "completed"}}];
  const page = setup(async () => replies.shift());
  await page.refresh();
  await page.fire(1200);
  assert.equal(page.context.accountCombinedJobId, "replacement");
  assert.equal(page.renders.at(-1).job.job_id, "replacement");
  await page.fire(1200);
  assert.equal(page.context.accountCombinedJobId, "");
  assert.equal(page.renders.at(-1).job.status, "completed");
  assert.equal(page.context.reloads, 1);
  assert.deepEqual(page.delays(), []);
});

test("timed-out progress retries without overlapping requests", async () => {
  let reads = 0;
  const page = setup(async (_url, {signal}) => {
    reads++;
    if (reads === 2) {
      return new Promise((_resolve, reject) => {
        signal.addEventListener("abort", () => reject(signal.reason), {once: true});
      });
    }
    if (reads === 3) throw new Error("offline fixture");
    return {job: running};
  });
  await page.refresh();
  const waiting = page.refresh();
  await page.refresh();
  assert.equal(reads, 2);
  assert.deepEqual(page.delays(), [8000]);
  await page.fire(8000);
  await waiting;
  assert.match(page.renders.at(-1).detail, /状态暂未更新/);
  await page.fire(1200);
  assert.deepEqual(page.delays(), [2400]);
  await page.fire(2400);
  assert.doesNotMatch(page.renders.at(-1).detail, /状态暂未更新/);
  assert.deepEqual(page.delays(), [1200]);
});

test("an older poll cannot overwrite stopping and the stop action is sent once", async () => {
  let lateReply;
  let reads = 0;
  let writes = 0;
  const page = setup(async (_url, options) => {
    if (options.method === "POST") {
      writes++;
      return {job: {...running, status: "stopping"}};
    }
    reads++;
    if (reads === 2) return new Promise(resolve => { lateReply = resolve; });
    return {job: reads === 1 ? running : {...running, status: "stopped"}};
  });
  await page.refresh();
  const waiting = page.refresh();
  await page.stop();
  lateReply({job: running});
  await waiting;
  await page.stop();
  assert.equal(writes, 1);
  assert.equal(page.renders.at(-1).job.status, "stopping");
  assert.equal(page.context.accountCombinedStopping, true);
  await page.fire(1200);
  assert.equal(page.renders.at(-1).job.status, "stopped");
  assert.equal(page.context.accountCombinedStopping, false);
  assert.equal(page.context.reloads, 1);
});

test("phase details distinguish saved results from in-flight work and hide stale estimates", () => {
  const page = setup(async () => ({job: null}));
  const describe = page.context.window.accountCheckProgress.describe;
  const detail = describe({
    ...running,
    phase_inflight: 2,
    phase_pending_save: 3,
    phase_saving: true,
    phase_saved: 4,
    phase_save_failed: 1,
    phase_idle_seconds: 45,
    phase_rate_per_second: 2,
    phase_eta_seconds: 20,
    adaptive_cpu_percent: null,
    adaptive_memory_percent: null,
  });
  assert.match(detail, /在途 2 · 正在保存 3 · 已保存 4 · 未保存 1/);
  assert.match(detail, /最近进展 45 秒前/);
  assert.doesNotMatch(detail, /CPU 0%|内存 0%|预计剩余/);
});

test("offer progress distinguishes missing measurements, failures, and undetected accounts", () => {
  const {context} = setup(async () => ({job: null}), "offer");
  const describeOffer = context.window.accountCheckProgress.describeOffer;
  const fixture = {
    status: "running",
    total: 31177,
    done: 300,
    failed: 300,
    ineligible: 0,
    adaptive_cpu_percent: null,
    adaptive_memory_percent: null,
    failure_reasons: {proxy_connection: 262, invalid_response: 38},
  };
  const progress = describeOffer(fixture);
  assert.match(progress, /CPU／内存待采样/);
  assert.doesNotMatch(progress, /CPU 0%|内存 0%/);
  assert.match(progress, /无优惠 0/);
  assert.match(progress, /检测失败 300（代理连接失败 262、响应异常 38）/);
  const stopped = describeOffer({
    ...fixture,
    status: "stopped",
    stop_reason: "代理或上游异常，已停止派发新任务",
  });
  assert.match(stopped, /尚无结果 30877/);
  assert.match(stopped, /已停止派发新任务/);
});

test("offer drain shows in-flight, saving and undispatched counts without a duplicate stop", async () => {
  const task = {job_id: "offer-fixture", total: 11326, done: 603, failed: 378};
  const draining = {
    ...task, status: "stopping", in_flight: 15, pending_save: 3, saving: true, not_dispatched: 10705,
    stop_reason: "异常率过高，已停止派发",
    adaptive_reason: "实时读取 CPU/内存，保持当前并发",
    failure_reasons: {account_info_timeout: 200, subscription_timeout: 100, coupon_timeout: 78},
  };
  const replies = [
    {job: {...task, status: "running"}},
    {job: draining},
    {job: {...draining, status: "stopped", done: 621, in_flight: 0, pending_save: 0, saving: false}},
  ];
  const page = setup(async (url, options) => {
    assert.equal(url, "/api/accounts/trial-eligibility/progress?summary=true");
    assert.ok(options.signal);
    return replies.shift();
  }, "offer");
  await page.refresh();
  await page.fire(1200);
  assert.equal(page.context.accountOfferStopping, true);
  assert.match(page.renders.at(-1).detail, /在途 15 · 正在保存 3 · 未派发 10705/);
  assert.match(page.renders.at(-1).detail, /账号信息查询超时 200、订阅查询超时 100、优惠查询超时 78/);
  assert.doesNotMatch(page.renders.at(-1).detail, /保持当前并发/);
  await page.stop();
  assert.equal(replies.length, 1);
  await page.fire(1200);
  assert.equal(page.context.accountOfferJobId, "");
  assert.equal(page.context.accountOfferStopping, false);
  assert.equal(page.context.savedRefreshes, 1);
  assert.match(page.renders.at(-1).detail, /未派发 10705/);
  assert.deepEqual(page.delays(), []);
});
