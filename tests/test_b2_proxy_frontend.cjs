"use strict";

const assert = require("node:assert/strict");
const fs = require("node:fs");
const path = require("node:path");
const vm = require("node:vm");

const html = fs.readFileSync(path.join(__dirname, "../web/index.html"), "utf8");

for (const id of [
  "proxy-b2-subaccount",
  "proxy-b2-password",
  "proxy-b2-hostname",
  "proxy-b2-port",
  "proxy-b2-session-minutes",
  "btn-proxy-b2-replace",
]) {
  assert.match(html, new RegExp(`id=["']${id}["']`), `${id} must exist`);
}
assert.match(html, /ID:\s*["']印度尼西亚["']/, "Indonesia must have a visible country label");

const start = html.indexOf('$("btn-proxy-b2-replace").addEventListener("click", async () => {');
const end = html.indexOf('\n$("btn-proxy-save").addEventListener', start);
assert.notEqual(start, -1, "B2 replace click handler must exist");
assert.notEqual(end, -1, "B2 replace handler must end before proxy settings handler");
const handlerSource = html.slice(start, end);

const elements = new Map();
function element(id) {
  if (!elements.has(id)) {
    elements.set(id, {
      disabled: false,
      innerHTML: "",
      textContent: id === "btn-proxy-b2-replace" ? "验证并替换" : "",
      value: "",
      addEventListener(event, callback) {
        assert.equal(event, "click");
        this.click = callback;
      },
    });
  }
  return elements.get(id);
}

element("proxy-b2-subaccount").value = "child-account";
element("proxy-b2-password").value = "never-show-this-password";
element("proxy-b2-hostname").value = "us.rrp.bestgo.work";
element("proxy-b2-port").value = "10000";
element("proxy-b2-session-minutes").value = "60";

const calls = [];
let confirmed = false;
const context = vm.createContext({
  $: element,
  confirm() { return confirmed; },
  api: async (url, options) => {
    calls.push({url, options});
    return {
      countries: {PH: 10000, IN: 10000, JP: 10000, VN: 10000, ID: 10000},
      removed: 20000,
      backup: "before-b2-test",
    };
  },
  esc(value) { return String(value); },
  loadProxies: async () => {},
  Number,
  Object,
});
vm.runInContext(handlerSource, context);

(async () => {
  await element("btn-proxy-b2-replace").click();
  assert.equal(calls.length, 0, "cancelled confirmation must not send a request");

  confirmed = true;
  await element("btn-proxy-b2-replace").click();
  assert.equal(calls.length, 1);
  assert.equal(calls[0].url, "/api/proxies/b2-replace");
  assert.deepEqual(JSON.parse(JSON.stringify(calls[0].options)), {
    method: "POST",
    body: {
      subaccount: "child-account",
      password: "never-show-this-password",
      hostname: "us.rrp.bestgo.work",
      port: 10000,
      session_minutes: 60,
    },
  });
  assert.equal(element("proxy-b2-password").value, "", "password must be cleared after success");
  assert.doesNotMatch(
    element("proxy-b2-result").innerHTML,
    /never-show-this-password/,
    "password must never be rendered in the result",
  );
  assert.match(element("proxy-b2-result").innerHTML, /ID×10,000/);
  assert.equal(element("btn-proxy-b2-replace").disabled, false);
  assert.equal(element("btn-proxy-b2-replace").textContent, "验证并替换");
  console.log("PASS: B2Proxy replacement UI validates, confirms, submits, clears secrets, and shows Indonesia.");
})().catch(error => {
  console.error(error);
  process.exitCode = 1;
});
