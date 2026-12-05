"use strict";

const assert = require("node:assert/strict");
const fs = require("node:fs");
const path = require("node:path");
const vm = require("node:vm");

const html = fs.readFileSync(path.join(__dirname, "../web/index.html"), "utf8");
const apiSource = html.match(/async function api\(path, options = \{\}\) \{[\s\S]*?\n\}/)[0];
const deleteSource = html.match(/async function deleteFilteredAccounts\(\) \{[\s\S]*?\n\}/)[0];
for (const match of html.matchAll(/<script\b[^>]*>([\s\S]*?)<\/script>/g)) {
  if (match[1].trim()) new vm.Script(match[1]);
}

async function scenario({confirm = true, status = 200, result = {deleted: 73}} = {}) {
  const feedback = {textContent: ""};
  const requests = [];
  let reloads = 0;
  const context = vm.createContext({
    accountDeleteBusy: false,
    accountFiltersDirty: false,
    accountFilteredTotal: 73,
    accountPage: 2,
    accountCurrentPageKeys: ["only-the-current-page"],
    $: () => feedback,
    confirm: message => {
      assert.match(message, /全部 73 个/);
      return confirm;
    },
    updateAccountActionAvailability: () => {},
    currentAccountFilterParams: () => new URLSearchParams({
      status: "invalid", registered_date: "2026-11-20", offer_status: "pending", exit_country: "IN",
    }),
    fetch: async (url, options) => {
      requests.push({url, options});
      return {ok: status < 400, status, json: async () => result};
    },
    loadAccounts: async () => { reloads++; },
  });
  vm.runInContext(apiSource + "\n" + deleteSource, context);
  await vm.runInContext("deleteFilteredAccounts()", context);
  return {context, feedback, requests, reloads};
}

(async () => {
  const success = await scenario();
  assert.equal(success.requests.length, 1);
  assert.equal(success.requests[0].url, "/api/accounts/delete-filtered");
  const body = JSON.parse(success.requests[0].options.body);
  assert.equal(typeof body, "object", "Request must encode the filter object only once");
  assert.equal(body.expected_count, 73);
  assert.equal(body.status, "invalid");
  assert.equal(body.registered_date, "2026-11-20");
  assert.equal(body.offer_status, "pending");
  assert.equal(body.exit_country, "IN");
  assert.equal(body.q, "");
  assert.equal(body.keys, undefined);
  assert.equal(success.context.accountPage, 1);
  assert.equal(success.context.accountDeleteBusy, false);
  assert.equal(success.reloads, 1);
  assert.match(success.feedback.textContent, /已删除当前筛选的 73 个账号/);

  const cancelled = await scenario({confirm: false});
  assert.equal(cancelled.requests.length, 0);
  assert.equal(cancelled.reloads, 0);

  for (const [status, result, message] of [
    [409, {detail: "当前筛选结果已改变，请重新查询后再确认删除。"}, "当前筛选结果已改变"],
    [422, {detail: [{type: "model_attributes_type", loc: ["body"], msg: "Input should be a valid dictionary"}]}, "请求参数格式不正确"],
    [400, {detail: {message: "账号标识无效"}}, "账号标识无效"],
    [503, {detail: {code: "busy"}}, "请求失败（503）"],
  ]) {
    const failed = await scenario({status, result});
    assert.ok(failed.feedback.textContent.includes(message));
    assert.ok(!failed.feedback.textContent.includes("[object Object]"));
    assert.equal(failed.context.accountPage, 2);
    assert.equal(failed.reloads, 0);
    assert.equal(failed.context.accountDeleteBusy, false);
  }
  console.log("PASS: filtered delete sends one JSON object, preserves all filters/count, honors cancel, and displays readable errors.");
})().catch(error => { console.error(error); process.exitCode = 1; });
