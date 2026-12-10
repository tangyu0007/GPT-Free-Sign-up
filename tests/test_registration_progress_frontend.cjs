const assert = require("node:assert/strict");
const fs = require("node:fs");
const path = require("node:path");
const vm = require("node:vm");

const html = fs.readFileSync(path.join(__dirname, "..", "web", "index.html"), "utf8").replace(/\r\n/g, "\n");
const match = html.match(/function updateRegistrationProgress\(job = \{\}\) \{[\s\S]*?\n\}\n\nasync function refreshStatus/);
assert.ok(match, "registration progress renderer is present");
const source = match[0].replace(/\n\nasync function refreshStatus$/, "");

function render(job) {
  const elements = new Map();
  const get = (id) => {
    if (!elements.has(id)) {
      const attributes = new Map();
      elements.set(id, {
        style: {},
        classList: { toggle() {} },
        textContent: "",
        title: "",
        hidden: false,
        setAttribute(name, value) { attributes.set(name, value); },
        getAttribute(name) { return attributes.get(name); },
      });
    }
    return elements.get(id);
  };
  const update = vm.runInNewContext(`${source}\nupdateRegistrationProgress`, { $: get });
  update(job);
  return get;
}

{
  const get = render({
    running: true,
    total: 18,
    success: 0,
    failed: 0,
    skipped: 0,
    cancelled: 0,
    pending: 8,
    params: { quantity_mode: "unlimited" },
  });
  assert.equal(get("segment-pending").style.width, "0.000000%");
  assert.equal(get("percent-pending").textContent, "44.4%");
  assert.equal(get("m-pending").textContent, 8);
  assert.match(get("progress-completion").textContent, /已结案 0\/18（0%）/);
  assert.equal(get("progress").getAttribute("aria-valuenow"), "0");
  assert.equal(get("progress").getAttribute("aria-valuemax"), "18");
}

{
  const get = render({
    running: true,
    total: 18,
    success: 3,
    failed: 2,
    skipped: 0,
    cancelled: 0,
    pending: 8,
    params: { quantity_mode: "unlimited" },
  });
  assert.equal(get("segment-success").style.width, "16.666667%");
  assert.equal(get("segment-failed").style.width, "11.111111%");
  assert.equal(get("segment-pending").style.width, "0.000000%");
  assert.equal(get("progress").getAttribute("aria-valuenow"), "5");
}

{
  const get = render({
    running: true,
    total: 10,
    success: 2,
    failed: 4,
    skipped: 0,
    cancelled: 0,
    pending: 8,
    params: { quantity_mode: "fixed", _success_target: 10, attempt_count: 18 },
  });
  assert.equal(get("segment-success").style.width, "20.000000%");
  assert.equal(get("segment-failed").style.width, "0.000000%");
  assert.equal(get("segment-pending").style.width, "0.000000%");
  assert.match(get("progress-completion").textContent, /完整成功 2\/10（20%）/);
  assert.equal(get("progress").getAttribute("aria-valuenow"), "2");
}

console.log("registration progress distinguishes completed and pending work");
