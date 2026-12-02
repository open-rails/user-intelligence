// Checks an unpacked npm tarball (its package/ directory): every exports target,
// main, types and style is in it, and a pattern's conditions match the same files.
import { readFileSync, readdirSync } from "node:fs";
import path from "node:path";

const dir = process.argv[2];
if (!dir) throw new Error("usage: node scripts/check-pack.js <unpacked package dir>");
const pkg = JSON.parse(readFileSync(path.join(dir, "package.json"), "utf8"));
const files = readdirSync(dir, { recursive: true }).map((f) => `./${f.split(path.sep).join("/")}`);
const leaves = (v) => (typeof v === "string" ? [v] : Object.values(v).flatMap(leaves));
const matches = (target) => {
  if (!target.includes("*")) return files.includes(target) ? [""] : [];
  const [pre, post] = target.split("*");
  return files.filter((f) => f.startsWith(pre) && f.endsWith(post)).map((f) => f.slice(pre.length, f.length - post.length));
};

const problems = [];
for (const [key, value] of Object.entries(pkg.exports)) {
  const sets = leaves(value).map((target) => {
    const found = matches(target);
    if (found.length === 0) problems.push(`exports["${key}"]: no ${target}`);
    return found.sort().join(" ");
  });
  if (new Set(sets).size > 1) problems.push(`exports["${key}"]: its conditions match different files`);
}
for (const field of ["main", "types", "style"]) {
  if (pkg[field] && !files.includes(pkg[field])) problems.push(`${field}: no ${pkg[field]}`);
}

if (problems.length > 0) {
  console.error(`${pkg.name}@${pkg.version}:\n  ${problems.join("\n  ")}`);
  process.exit(1);
}
console.log(`${pkg.name}@${pkg.version}: every entry point is in the package`);
