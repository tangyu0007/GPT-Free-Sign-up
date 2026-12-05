const assert = require("node:assert/strict");
const fs = require("node:fs");
const path = require("node:path");
const test = require("node:test");
const vm = require("node:vm");

test("one-stop starts only the queried filter set with at most 200 concurrency", async () => {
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
  const calls = [];
  const fetch = async (url, options = {}) => {
    calls.push({url, options});
    const data = url.includes("/selection?")
      ? {ok: true, total: 2501, batch_size: 200}
      : url.endsWith("/status")
        ? {config: {base_url: "https://saobao.lol/", cdk: "saved-cdk-visible", cdk_saved: true, cdk_valid: true, maximum_concurrency: 250,
          cdk_remaining: 2402, cdk_reserved: 0, gopay_cost_millis: 4000, payment_pool_available: 12,
          payment_accepting: true, automatic_payment: true, payment_auto_retry: true}, job: {status: "idle"}}
        : url.endsWith("/config")
          ? {config: {cdk: "test-cdk-visible", cdk_valid: true}}
        : {ok: true};
    return {ok: true, json: async () => data};
  };
  const source = fs.readFileSync(path.join(__dirname, "..", "web", "platform-checkout.js"), "utf8");
  const window = {setInterval() { return 1; }};
  vm.runInNewContext(source, {
    document: {getElementById: element}, window, fetch, URLSearchParams, Option: class {}, Set,
  });
  window.platformCheckoutPage.activate();
  await new Promise((resolve) => setImmediate(resolve));
  assert.equal(element("platform-checkout-cdk").value, "saved-cdk-visible");
  assert.equal(element("platform-checkout-points").textContent, "2,402 点");
  assert.equal(element("platform-checkout-price").textContent, "4 点");
  assert.equal(element("platform-checkout-payment-pool").textContent, "12");
  assert.equal(element("platform-checkout-auto-payment").checked, true);
  assert.equal(element("platform-checkout-auto-retry").checked, true);
  element("platform-checkout-cdk").value = "test-cdk-visible";
  await element("platform-checkout-save").listeners.click();
  const saved = calls.find(({url}) => url.endsWith("/config"));
  assert.equal(JSON.parse(saved.options.body).base_url, "https://saobao.lol/");
  assert.equal(element("platform-checkout-cdk").value, "test-cdk-visible");
  assert.match(fs.readFileSync(path.join(__dirname, "..", "web", "index.html"), "utf8"),
    /id="platform-checkout-cdk" type="text"/);
  await element("platform-checkout-query").listeners.click();
  assert.match(element("platform-checkout-query-feedback").textContent, /2,501.*13 批.*200/);
  assert.equal(element("platform-checkout-concurrency").max, "200");
  await element("platform-checkout-start").listeners.click();
  const submitted = calls.find(({url}) => url.endsWith("/start"));
  assert.ok(submitted);
  const body = JSON.parse(submitted.options.body);
  assert.equal(body.max_concurrency, 200);
  assert.equal(body.filters.registration_status, "complete");
  assert.equal(body.filters.registered_date, "2026-12-01");
  assert.equal(body.filters.exit_country, "ID");
  assert.equal(Object.hasOwn(body, "limit"), false);
  assert.equal(Object.hasOwn(body, "query"), false);
  assert.equal(Object.hasOwn(body, "scope"), false);
});
