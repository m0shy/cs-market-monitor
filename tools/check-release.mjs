import { createHash } from "node:crypto";
import { lstat, readdir, readFile } from "node:fs/promises";
import { isAbsolute, join, posix } from "node:path";
import { fileURLToPath } from "node:url";

const upstream = {
  "assets/icons/arrow-up-right.svg": "7a58fb69deddd385b9bd47b406d3e9f3ccfbe11b319efcd5071cbd5b19c1bd4f",
  "assets/icons/book-open.svg": "510affae1044e8637c7a85972bd192df3c762f69a38c8c7dd2097387d7fe91d2",
  "assets/icons/calculator.svg": "f6b93aca426580f34c7d183763bcb8fd0c7bb7e06568045c9c193d2be292695d",
  "assets/icons/chevron-right.svg": "fea488a3b60fd7738bbbf8ca98826ef5c0381347c5fd1048d45ee70a75a51cfe",
  "assets/icons/circle-dot.svg": "ac31cd2d67bd10c9c43cfd345745fc62136d1c8185a1a9c18c99476557850b02",
  "assets/icons/layout-dashboard.svg": "6b92134b591c618a936c6a03e73fcdb0883a4d8a673455a902f8f8ff8912eccb",
  "assets/icons/list-filter.svg": "deb0902a31901693f8b42b2da42aa49413369a927e32fc69c2ea963e3833d664",
  "assets/icons/rotate-ccw.svg": "33c3670d65cad6b5f21d042e1629988c0cedd1ab8f8aba2fefe036a464e0246b",
  "assets/icons/search.svg": "e11a04d51c122a8a759211424920efc65fa36b7ab06237c34ef90317d920ddf9",
  "licenses/lucide/LICENSE": "1e7290b35280a048667bbf0ebabac1c7fd52a75300e8b2946ac165715997f2bc",
};
const expected = new Set([
  ".gitattributes", ".gitignore", ".nojekyll", "README.md", "THIRD_PARTY_NOTICES.md", "index.html",
  "docs/design.md", "assets/app.js", "assets/model.js", "assets/styles.css", "tests/demo.test.cjs",
  "tools/check-release.mjs", ...Object.keys(upstream),
]);
const directories = new Set(["assets", "assets/icons", "docs", "licenses", "licenses/lucide", "tests", "tools"]);
const optional = "LICENSE";
const root = fileURLToPath(new URL("../", import.meta.url));
const source = new Map();

// Recurse only into known directories; do not read unexpected entries or Git objects.
async function visit(relative = "") {
  for (const entry of await readdir(join(root, relative), { withFileTypes: true })) {
    const name = relative ? `${relative}/${entry.name}` : entry.name;
    if (name === ".git" && entry.isDirectory() && !entry.isSymbolicLink()) continue;
    if (directories.has(name) && entry.isDirectory() && !entry.isSymbolicLink()) {
      await visit(name);
      continue;
    }
    if ((!expected.has(name) && name !== optional) || !entry.isFile() || entry.isSymbolicLink()) {
      throw new Error(`Unexpected release entry: ${JSON.stringify(name)}`);
    }
    const path = join(root, name);
    const info = await lstat(path);
    if (!info.isFile() || info.nlink !== 1 || info.size > 150_000) throw new Error(`Not a standalone, bounded release file: ${name}`);
    const data = await readFile(path);
    const text = new TextDecoder("utf-8", { fatal: true }).decode(data);
    if (/\u0000/.test(text)) throw new Error(`Unexpected binary content: ${name}`);
    if (Object.hasOwn(upstream, name) && createHash("sha256").update(data).digest("hex") !== upstream[name]) {
      throw new Error(`Third-party file does not match its reviewed release: ${name}`);
    }
    source.set(name, text);
  }
}

function checkBrowserFiles() {
  const html = source.get("index.html");
  for (const directive of ["default-src 'none'", "connect-src 'none'", "worker-src 'none'", "form-action 'none'"]) {
    if (!html.includes(directive)) throw new Error(`Missing restriction in index.html: ${directive}`);
  }
  for (const match of html.matchAll(/\b(?:src|href)\s*=\s*(["'])(.*?)\1/gi)) {
    const target = match[2];
    if (target.startsWith("#")) continue;
    if (!target.startsWith("./") || isAbsolute(target) || posix.normalize(target) !== target.slice(2) || !source.has(target.slice(2))) {
      throw new Error("A page resource is not an explicit local release file");
    }
  }
  for (const name of ["assets/app.js", "assets/model.js", "assets/styles.css"]) {
    const code = source.get(name).replaceAll("http://www.w3.org/2000/svg", "");
    if (/\b(?:https?|wss?):\/\/|\b(?:fetch|XMLHttpRequest|WebSocket|EventSource|sendBeacon|serviceWorker|importScripts)\b|@import\b|\burl\s*\(/i.test(code)) {
      throw new Error(`Remote resource or transport primitive in ${name}`);
    }
  }
}

try {
  const flags = new Set(process.argv.slice(2));
  if ([...flags].some((flag) => flag !== "--publish" && flag !== "--list")) {
    throw new Error("Usage: node tools/check-release.mjs [--publish] [--list]");
  }
  await visit();
  const missing = [...expected].filter((name) => !source.has(name));
  if (missing.length) throw new Error(`Missing release files: ${missing.join(", ")}`);
  checkBrowserFiles();
  const licensed = Boolean(source.get(optional)?.trim());
  if (flags.has("--publish") && !licensed) throw new Error("No project LICENSE. The rights holder must select a license before publication.");
  if (flags.has("--list")) console.log([...source.keys()].sort().join("\n"));
  else console.log(`Release tree reviewed by allowlist: ${source.size} files. Project LICENSE: ${licensed ? "present (confirm permission separately)" : "pending"}. Git history not checked.`);
} catch (error) {
  console.error(error.message);
  process.exitCode = 1;
}
