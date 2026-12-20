import { createHash } from "node:crypto";
import { readFileSync, readdirSync, writeFileSync } from "node:fs";
const files = {};
for (const file of [
  "index.html",
  ...readdirSync("dist/assets")
    .sort()
    .map((f) => "assets/" + f),
]) {
  files[file] = createHash("sha256")
    .update(readFileSync("dist/" + file))
    .digest("hex");
}
writeFileSync(
  "dist/bundle.json",
  JSON.stringify({ apiMin: 1, apiMax: 1, files }),
);
