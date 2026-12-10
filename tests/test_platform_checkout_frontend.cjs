const assert = require("node:assert/strict");
const fs = require("node:fs");
const path = require("node:path");
const test = require("node:test");
const vm = require("node:vm");

test("one-stop submits up to 1000 accounts per package with 200 platform concurrency", async () => {
  const nodes = new Map();
  const element = (id) => {
    if (!nodes.has(id)) nodes.set(id, {
      id, value: "", max: "200", disabled: false, textContent: "", innerHTML: "", hidden: false,
      listeners: {}, classList: {toggle() {}},
      addEventListener(name, callback) { this.listeners[name] = callback; },
    });
    return nodes.get(id);
  };
  const selections = {
    "platform-checkout-registration-filter": "complete",
    "platform-checkout-health-filter": "alive",
    "platform-checkout-age-filter": "older_than_3d",
    "platform-checkout-date-filter": "2026-12-01",
    "platform-checkout-offer-filter": "eligible",
    "platform-checkout-country-filter": "ID",
  };
  for (const [id, value] of Object.entries(selections)) element(id).value = value;
  element("platform-checkout-concurrency").value = "200";
  element("platform-checkout-attempt-limit").value = "1000";
  element("platform-checkout-target-mode").value = "attempt";
  const calls = [];
  const statusJob = {status: "completed", total: 1000, plus: 1,
    items: [], plus_successes: [{email: "winner@icloud.com", task_id: "task-7", updated_at: "2026-12-07T01:31:56Z"}]};
  const fetch = async (url, options = {}) => {
    calls.push({url, options});
    const data = url.includes("/selection?")
      ? {ok: true, total: 2501, batch_size: 1000, in_flight_limit: 1000}
      : url.endsWith("/shared-activity")
        ? {ok: true, total: 200, scanned: 200, complete: true, studio: 0, other: 200, unknown: 0,
          counts: {queued: 172, extracting: 28, paying: 0, querying: 0},
          operations: [{ref: "a1b2c3d4e5f6", source: "other", active_count: 200,
            total_count: 200, created_at: "2026-12-07T13:09:01+08:00"}]}
      : url.endsWith("/status")
        ? {config: {base_url: "https://saobao.lol/", cdk: "saved-cdk-visible", cdk_saved: true, cdk_valid: true, minimum_concurrency: 100, maximum_concurrency: 250,
          cdk_remaining: 2402, cdk_reserved: 0, gopay_cost_millis: 4000, payment_pool_available: 12,
          payment_accepting: true, payment_cooldown_within_hour: 4, payment_cooldown_next_hour: 156,
          payment_succeeded: 9169, payment_observed_at: "2026-12-06T15:00:00+08:00",
          payment_return_schedule: {timezone: "Asia/Shanghai", days: [
            {date: "2026-12-07", earliest_at: "2026-12-07T20:08:44+08:00", count: 341},
            {date: "2026-12-08", earliest_at: "2026-12-08T00:00:31+08:00", count: 1938},
          ]}, payment_return_progress: [
            {date: "2026-12-07", earliest_at: "2026-12-07T00:05:00+08:00", expected: 1060, remaining: 341, returned: 719},
            {date: "2026-12-08", earliest_at: "2026-12-08T00:00:31+08:00", expected: 1938, remaining: 1938, returned: 0},
          ], payment_status_error: "", automatic_payment: true, payment_auto_retry: true,
          payment_auto_retry_supported: true}, job: statusJob}
        : url.endsWith("/config")
          ? {config: {cdk: "test-cdk-visible", cdk_valid: true}}
        : {ok: true};
    return {ok: true, json: async () => data};
  };
  const source = fs.readFileSync(path.join(__dirname, "..", "web", "platform-checkout.js"), "utf8");
  const window = {setInterval() { return 1; }, confirm() { return true; }};
  vm.runInNewContext(source, {
    document: {getElementById: element}, window, fetch, URLSearchParams, Option: class {}, Set,
  });
  window.platformCheckoutPage.activate();
  await new Promise((resolve) => setImmediate(resolve));
  assert.equal(element("platform-checkout-cdk").value, "saved-cdk-visible");
  assert.match(element("platform-shared-activity-summary").textContent, /平台活动 200.*本项目 0.*其他客户端 200/);
  assert.match(element("platform-shared-activity-operations").innerHTML, /a1b2c3d4e5f6/);
  assert.ok(calls.some(({url}) => url.endsWith("/shared-activity")));
  assert.equal(element("platform-checkout-points").textContent, "2,402 点");
  assert.equal(element("platform-checkout-price").textContent, "4 点");
  assert.equal(element("platform-checkout-payment-pool").textContent, "12");
  assert.equal(element("platform-checkout-payment-state").textContent, "支持接单中");
  assert.equal(element("platform-checkout-payment-success").textContent, "9,169");
  assert.equal(element("platform-checkout-payment-within-hour").textContent, "4 个");
  assert.equal(element("platform-checkout-payment-next-hour").textContent, "156 个");
  assert.equal(element("platform-checkout-plus-successes").hidden, false);
  assert.equal(element("platform-checkout-plus-count").textContent, "共 1 个");
  assert.match(element("platform-checkout-plus-list").innerHTML, /winner@icloud\.com/);
  assert.match(element("platform-checkout-plus-list").innerHTML, /task-7/);
  assert.match(element("platform-checkout-return-days").innerHTML, /<small>全天预计<\/small><strong>1,060<\/strong>.*<small>已回池<\/small><strong>719<\/strong>.*<small>当前待回<\/small><strong>341<\/strong>/s);
  assert.match(element("platform-checkout-return-days").innerHTML, /<small>全天预计<\/small><strong>1,938<\/strong>.*<small>已回池<\/small><strong>0<\/strong>.*<small>当前待回<\/small><strong>1,938<\/strong>/s);
  assert.match(element("platform-checkout-return-days").innerHTML, /platform-checkout-return-day/);
  assert.match(element("platform-checkout-return-earliest").textContent, /20:08 后陆续回池/);
  assert.match(element("platform-checkout-return-days").innerHTML, /下次回池 <strong>20:08<\/strong>/);
  assert.equal(element("platform-checkout-auto-payment").checked, true);
  assert.equal(element("platform-checkout-auto-retry").checked, true);
  element("platform-checkout-cdk").value = "test-cdk-visible";
  await element("platform-checkout-save").listeners.click();
  const saved = calls.find(({url}) => url.endsWith("/config"));
  const savedBody = JSON.parse(saved.options.body);
  assert.equal(savedBody.base_url, "https://saobao.lol/");
  assert.equal(savedBody.automatic_payment, true);
  assert.equal(savedBody.payment_auto_retry, true);
  assert.equal(element("platform-checkout-cdk").value, "test-cdk-visible");
  assert.match(fs.readFileSync(path.join(__dirname, "..", "web", "index.html"), "utf8"),
    /id="platform-checkout-cdk" type="text"/);
  await element("platform-checkout-query").listeners.click();
  assert.match(element("platform-checkout-query-feedback").textContent, /2,501.*处理 1,000 个.*共 1 包.*每包最多 1,000 个.*并发固定 200.*当前包结束后再发下一包/);
  assert.equal(element("platform-checkout-concurrency").value, "200");
  await element("platform-checkout-start").listeners.click();
  const submitted = calls.find(({url}) => url.endsWith("/start"));
  assert.ok(submitted);
  const body = JSON.parse(submitted.options.body);
  assert.equal(body.max_concurrency, 200);
  assert.equal(body.attempt_limit, 1000);
  assert.equal(body.target_mode, "attempt");
  assert.equal(body.filters.registration_status, "complete");
  assert.equal(body.filters.registered_date, "2026-12-01");
  assert.equal(body.filters.exit_country, "ID");
  assert.equal(Object.hasOwn(body, "limit"), false);
  assert.equal(Object.hasOwn(body, "query"), false);
  assert.equal(Object.hasOwn(body, "scope"), false);
  assert.equal(element("platform-checkout-target-mode").value, "attempt");
  assert.equal(element("platform-checkout-target-label").textContent, "提链数量");
  await element("platform-checkout-pause").listeners.click();
  assert.ok(calls.some(({url}) => url.endsWith("/pause")));
  await element("platform-checkout-terminate").listeners.click();
  assert.ok(calls.some(({url}) => url.endsWith("/terminate")));
  const html = fs.readFileSync(path.join(__dirname, "..", "web", "index.html"), "utf8");
  assert.match(html, /id="platform-checkout-plus-successes"/);
  assert.match(html, /本项目任务 PLUS 开通成功账号/);
  assert.match(html, /id="platform-checkout-target-mode"/);
  assert.doesNotMatch(html, />按成功</);
  assert.match(html, /id="platform-checkout-target-mode" type="hidden" value="attempt"/);
  assert.match(html, /id="platform-checkout-pause"[^>]*>暂停</);
  assert.match(html, /id="platform-checkout-terminate"[^>]*>停止</);
  Object.assign(statusJob, {status: "running", target_mode: "success", target_count: 10,
    payment_reserved: 10, payment_confirmed: 4, active_slots: 6, done: 4, new_submissions_paused: true});
  window.platformCheckoutPage.activate();
  await new Promise((resolve) => setImmediate(resolve));
  assert.match(element("platform-checkout-stage").textContent, /已停止补位/);
  assert.match(element("platform-checkout-progress").textContent, /支付占位 10 \/ 目标 10/);
  Object.assign(statusJob, {status: "failed", can_resume: false, can_terminate: true,
    message: "平台拒绝了本次提链支付请求（HTTP 422）", done: 0, total: 10, active_slots: 10});
  window.platformCheckoutPage.activate();
  await new Promise((resolve) => setImmediate(resolve));
  assert.equal(element("platform-checkout-resume").disabled, true);
  assert.equal(element("platform-checkout-start").disabled, true);
  assert.equal(element("platform-checkout-terminate").disabled, false);
  assert.match(element("platform-checkout-message").textContent, /HTTP 422/);
  Object.assign(statusJob, {submit_rejection: {http_status: 503, error_code: ""},
    message: "平台拒绝了本次提链支付请求（HTTP 503）"});
  window.platformCheckoutPage.activate();
  await new Promise((resolve) => setImmediate(resolve));
  assert.match(element("platform-checkout-message").textContent, /提交接口暂不可用（HTTP 503）/);
  Object.assign(statusJob, {submit_rejection: {http_status: 429, error_code: "AT_DAILY_LIMIT_REACHED",
    retry_after_at: "2026-12-08T00:00:00Z"}, message: "平台限制了本次提交"});
  window.platformCheckoutPage.activate();
  await new Promise((resolve) => setImmediate(resolve));
  assert.match(element("platform-checkout-message").textContent, /本批 AT 达到当日尝试次数上限.*AT_DAILY_LIMIT_REACHED.*北京时间/);
  Object.assign(statusJob, {status: "terminated", can_terminate: false});
  window.platformCheckoutPage.activate();
  await new Promise((resolve) => setImmediate(resolve));
  assert.match(element("platform-checkout-message").textContent, /HTTP 429.*本地队列已清理/);
});
