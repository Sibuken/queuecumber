import {execFileSync} from "node:child_process";
import {cpSync, globSync, mkdtempSync, readFileSync, rmSync} from "node:fs";
import {tmpdir} from "node:os";
import {join} from "node:path";

// Diplodoc resolves code directives inside its input directory. Stage only
// the files readers can open, leaving virtual environments and logs behind.
const input = mkdtempSync(join(tmpdir(), "queuecumber-docs-"));
try {
  cpSync("site", input, {recursive: true});
  const sources = new Set();
  for (const page of globSync("site/{en,ru}/examples/*.md")) {
    const markdown = readFileSync(page, "utf8");
    const directive = /{% code "\/(examples\/(?:[\w-]+\/)*[\w.-]+\.(?:py|yaml))" /g;
    for (const [, file] of markdown.matchAll(directive)) sources.add(file);
  }
  for (const file of sources) cpSync("../" + file, join(input, file));
  execFileSync("yfm", ["build", "-i", input, "-o", "dist", "--strict", "--static-content"], {
    stdio: "inherit",
  });
} finally {
  rmSync(input, {recursive: true, force: true});
}
