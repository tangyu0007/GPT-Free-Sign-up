const assert = require("node:assert/strict");
const fs = require("node:fs");
const path = require("node:path");
const test = require("node:test");
const vm = require("node:vm");

test("email rebind separates live logs from durable old-to-new history", async () => {
  const nodes = new Map();
  const element = (id) => {
    if (!nodes.has(id)) nodes.set(id, {
      id, value: "", disabled: false, textContent: "", innerHTML: "", listeners: {},
      addEventListener(name, callback) { this.listeners[name] = callback; },
    });
    return nodes.get(id);
  };
  element("email-rebind-input").value = "old@icloud.com";
  const calls = [];
  const fetch = async (url, options = {}) => {
    calls.push({url, options});
    const data = url.startsWith("/api/pool")
      ? {primary_available: 1, split_available: 0, capacity_loading: false}
      : url === "/api/email-rebind/status"
        ? {
          running: false,
          rows: [{old_email:"old@icloud.com", new_email:"new@icloud.com", stage:"done", status:"done", message:"换绑成功", updated_at:"2026-12-07T13:00:00Z"}],
          pending: [],
          history: [{old_email:"before@icloud.com", new_email:"after@icloud.com", status:"done", message:"换绑成功，数据库已更新", finished_at:"2026-12-07T12:00:00Z"}],
        }
        : {ok:true, message:"已提交"};
    return {ok:true, json:async () => data};
  };
  const source = fs.readFileSync(path.join(__dirname, "..", "web", "email-rebind.js"), "utf8");
  const window = {};
  vm.runInNewContext(source, {
    document:{getElementById:element}, window, fetch,
    setInterval:() => 1, clearInterval:() => {}, Date,
  });
  await window.emailRebindPage.activate();
  assert.match(element("email-rebind-log").innerHTML, /old@icloud\.com → new@icloud\.com/);
  assert.match(element("email-rebind-log").innerHTML, /换绑成功/);
  assert.match(element("email-rebind-rows").innerHTML, /before@icloud\.com/);
  assert.match(element("email-rebind-rows").innerHTML, /after@icloud\.com/);
  await element("email-rebind-start").listeners.click();
  const started = calls.find(({url}) => url === "/api/email-rebind/start");
  assert.equal(JSON.parse(started.options.body).emails, "old@icloud.com");
  const html = fs.readFileSync(path.join(__dirname, "..", "web", "index.html"), "utf8");
  assert.match(html, /旧邮箱与控制区/);
  assert.match(html, /换绑日志/);
  assert.match(html, /换绑记录/);
});
