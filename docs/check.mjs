import assert from "node:assert/strict";
import { readFileSync, readdirSync, statSync } from "node:fs";

const read = (file) => readFileSync(file, "utf8");
const root = new URL("https://sibuken.github.io/queuecumber/");
const locales = ["en", "ru"];
const pages = (lang) => readdirSync("site/" + lang, {recursive: true})
  .filter((name) => name.endsWith(".md")).sort();

assert.deepEqual(pages("en"), pages("ru"));
assert.match(read("dist/index.html"), /url=.\/en\/index.html/);
let links = 0;
for (const lang of locales) {
  const toc = read("site/" + lang + "/toc.yaml");
  for (const page of pages(lang)) {
    assert(toc.includes("href: " + page), "missing from TOC: " + page);
    const path = lang + "/" + page.replace(/\.md$/, ".html");
    const html = read("dist/" + path);
    assert(html.includes('<html lang="' + lang + '"'), path);
    assert(html.includes("<h1 "), "no static content: " + path);
    const base = new URL(html.match(/<base href="([^"]+)"/)[1], new URL(path, root));
    assert.equal(base.href, root.href);
    for (const [, target] of html.matchAll(/\b(?:href|src)="([^"]+)"/g)) {
      if (/^(https?:|data:|mailto:|\.\.\/)/.test(target)) continue;
      const url = new URL(target, base);
      assert(url.href.startsWith(root.href), path + " leaves project: " + target);
      const file = "dist/" + decodeURIComponent(url.pathname.slice(root.pathname.length));
      assert(statSync(file).isFile(), path + " -> " + file);
      if (url.hash) assert(read(file).includes('id="' + decodeURIComponent(url.hash.slice(1)) + '"'), target);
      links++;
    }
  }
}
console.log(pages("en").length * 2 + " translated pages, " + links + " local references checked");
