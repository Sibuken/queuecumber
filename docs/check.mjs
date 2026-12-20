import assert from "node:assert/strict";
import { readFileSync, readdirSync, statSync } from "node:fs";

const read = (file) => readFileSync(file, "utf8");
const root = new URL("https://sibuken.github.io/queuecumber/");
const locales = ["en", "ru"];
const pages = (lang) => readdirSync("site/" + lang, {recursive: true})
  .filter((name) => name.endsWith(".md")).sort();

assert.deepEqual(pages("en"), pages("ru"));
const navigation = (lang) => read(`site/${lang}/toc.yaml`).split("\n")
  .filter((line) => /^\s+(?:href:|items:)/.test(line));
assert.deepEqual(navigation("en"), navigation("ru"), "navigation differs by language");
const calendarDate = /\b(?:\d{4}[-/.]\d{1,2}[-/.]\d{1,2}|\d{1,2}[-/.]\d{1,2}[-/.]\d{4})(?!\d)/;
assert.match(read("dist/index.html"), /url=.\/en\/index.html/);
let links = 0;
for (const lang of locales) {
  const toc = read("site/" + lang + "/toc.yaml");
  for (const page of pages(lang)) {
    const source = `site/${lang}/${page}`;
    const markdown = read(source);
    assert.doesNotMatch(markdown, calendarDate, "fixed calendar date: " + source);
    assert.doesNotMatch(markdown, /(?:\bADR-\d+|\/adr\/|release acceptance|приёмка релиза)/i, source);
    for (const [, json] of markdown.matchAll(/^```json\n([\s\S]*?)^```/gm)) {
      assert.doesNotThrow(() => JSON.parse(json), "invalid JSON: " + source);
    }
    assert(toc.includes("href: " + page), "missing from TOC: " + page);
    const path = lang + "/" + page.replace(/\.md$/, ".html");
    const html = read("dist/" + path);
    assert(html.includes('<html lang="' + lang + '"'), path);
    assert(html.includes("<h1 "), "no static content: " + path);
    if (page.startsWith("examples/")) {
      const directives = (text) => text.match(/{% code [^\n]+?%}/g) ?? [];
      const files = directives(markdown);
      assert.deepEqual(files, directives(read("site/en/" + page)), "example files differ: " + page);
      if (page !== "examples/index.md") assert(files.length > 0, "missing examples: " + page);
      assert.equal((html.match(/role="tab"/g) ?? []).length, files.length, "missing file tabs: " + path);
      assert.equal((html.match(/<pre><code class="hljs (?:python|yaml)">/g) ?? []).length,
        files.length, "missing highlighted examples: " + path);
    }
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
