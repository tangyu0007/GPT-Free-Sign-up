const assert = require("node:assert/strict");
const fs = require("node:fs");
const path = require("node:path");
const vm = require("node:vm");

const root = path.resolve(__dirname, "..");
const html = fs.readFileSync(path.join(root, "web/index.html"), "utf8");
const plus = fs.readFileSync(path.join(root, "web/plus-library.js"), "utf8");
const source = html.match(/window\.parseLibrarySearch = function\(raw\) \{[\s\S]*?\n\};/);
assert.ok(source, "shared library search parser is present");
const context = {window: {}};
vm.runInNewContext(source[0], context);
const parse = context.window.parseLibrarySearch;

const batch = parse("A+split@icloud.com----private-password----private-totp\nB@icloud.com\na+split@icloud.com----other-secret----other-totp");
assert.equal(batch.query, "a+split@icloud.com\nb@icloud.com");
assert.equal(new URLSearchParams({q: batch.query}).toString().includes("private-password"), false);
assert.equal(parse("A+split@icloud.com----private-password----private-totp").query, "a+split@icloud.com");
assert.equal(parse("account-id").query, "account-id");
assert.ok(parse("a@icloud.com\ninvalid").error);
assert.ok(parse("invalid----private-password----private-totp").error);
assert.ok(parse(Array.from({length: 501}, (_, i) => `${i}@icloud.com`).join("\n")).error);
assert.match(html, /<textarea id="plus-library-search"/);
assert.match(plus, /window\.parseLibrarySearch\(byId\("plus-library-search"\)\.value\)/);
console.log("library batch search parser passed");
