#!/usr/bin/env node
/** Basic syntax check for Apps Script files. Apps Script is JavaScript with a few host objects. */
const fs = require("fs");
const path = require("path");
const vm = require("vm");

const dir = path.join(__dirname, "..", "archive", "apps-script-v3.7.5");
const files = fs.readdirSync(dir).filter((name) => name.endsWith(".gs")).sort();
if (!files.length) {
  console.error("No apps-script/*.gs files found");
  process.exit(1);
}

let failed = 0;
for (const name of files) {
  const src = fs.readFileSync(path.join(dir, name), "utf8");
  try {
    new vm.Script(src, { filename: name });
    console.log("OK", name);
  } catch (err) {
    failed += 1;
    console.error("FAIL", name, err.message);
  }
}
process.exit(failed ? 1 : 0);
