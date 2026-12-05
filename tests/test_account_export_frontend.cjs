"use strict";

const assert = require("node:assert/strict");
const fs = require("node:fs");
const path = require("node:path");
const vm = require("node:vm");

const html = fs.readFileSync(path.join(__dirname, "../web/index.html"), "utf8");
assert.match(html, /<option value="full_session">完整会话 JSON（AT \+ SC \+ 设备资料）<\/option>/);
assert.match(html, /full_session: \{label: "完整会话", fileLabel: "完整会话", extension: "json"/);

function functionSource(name, nextName) {
  const start = html.indexOf(`${name}(`);
  const end = html.indexOf(`\n${nextName}(`, start);
  assert.notEqual(start, -1, `${name} must exist`);
  assert.notEqual(end, -1, `${nextName} must follow ${name}`);
  return html.slice(start, end);
}

const previewSource = functionSource(
  "function updateAccountExportPreview",
  "async function runGroupedAccountExport",
);
const exportSource = functionSource(
  "async function runGroupedAccountExport",
  '$("account-export-group-size").addEventListener',
);

const elements = new Map();
function element(id) {
  if (!elements.has(id)) {
    elements.set(id, {
      disabled: false,
      hidden: false,
      min: "1",
      value: "",
      textContent: "",
      close() { this.closed = true; },
    });
  }
  return elements.get(id);
}

const downloads = [];
const requests = [];
const revoked = [];
let objectUrlSequence = 0;
const context = vm.createContext({
  accountExportController: null,
  accountExportPreflight: null,
  $: element,
  AbortController,
  DOMException,
  URLSearchParams,
  URL: {
    createObjectURL() { return `blob:test-${++objectUrlSequence}`; },
    revokeObjectURL(value) { revoked.push(value); },
  },
  document: {
    body: {appendChild() {}},
    createElement(tag) {
      assert.equal(tag, "a");
      return {
        hidden: false,
        href: "",
        download: "",
        click() { downloads.push({filename: this.download, href: this.href}); },
        remove() {},
      };
    },
  },
  fetch: async url => {
    requests.push(String(url));
    return {ok: true, blob: async () => ({})};
  },
  setTimeout(callback) { callback(); return 1; },
  updateAccountActionLabels() {},
  updateAccountActionAvailability() {},
  console,
});

vm.runInContext(`${previewSource}\n${exportSource}`, context);

(async () => {
  const state = {
    format: "at",
    label: "AT",
    fileLabel: "AT账号",
    extension: "txt",
    count: 30005,
    params: "format=at&scope=current",
  };
  context.accountExportPreflight = state;
  element("account-export-group-size").value = "10000";
  vm.runInContext("updateAccountExportPreview()", context);
  assert.match(element("account-export-preview").textContent, /4 个 TXT 文件/);
  assert.match(element("account-export-preview").textContent, /1-10000 AT账号\.txt/);
  assert.match(element("account-export-preview").textContent, /30001-30005 AT账号\.txt/);

  await vm.runInContext("runGroupedAccountExport(accountExportPreflight, 10000)", context);
  assert.equal(requests.length, 4);
  requests.forEach((request, index) => {
    const url = new URL(request, "http://panel.local");
    assert.equal(url.pathname, "/api/accounts/export");
    assert.equal(url.searchParams.get("format"), "at");
    assert.equal(url.searchParams.get("scope"), "current");
    assert.equal(url.searchParams.get("compressed"), "false");
    assert.equal(url.searchParams.get("group_size"), "10000");
    assert.equal(url.searchParams.get("group_index"), String(index + 1));
  });
  assert.deepEqual(downloads.map(item => item.filename), [
    "1-10000 AT账号.txt",
    "10001-20000 AT账号.txt",
    "20001-30000 AT账号.txt",
    "30001-30005 AT账号.txt",
  ]);
  assert.equal(revoked.length, 4);
  assert.equal(element("account-export-dialog").closed, true);
  assert.equal(context.accountExportController, null);
  console.log("PASS: grouped account export previews, requests, and downloads every numbered AT file.");
})().catch(error => {
  console.error(error);
  process.exitCode = 1;
});
