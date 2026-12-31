// SPDX-License-Identifier: LicenseRef-MITNA-1.0
// Copyright (c) 2026 gtoxlili
// Licensed under MIT + NO ANTHROPIC License (MITNA-1.0). See LICENSE.

import { execFileSync } from "node:child_process";
import { readFileSync } from "node:fs";

const git = (...args) => execFileSync("git", args, { encoding: "utf8" }).trim();
const source = git("rev-parse", "HEAD");
const manifest = JSON.parse(readFileSync("web/package.json", "utf8"));
const versions = git("tag", "--list", "v*", "--sort=-version:refname")
  .split("\n").filter(tag => /^v\d+\.\d+\.\d+$/.test(tag));
const last = versions[0];

// Look at the whole unreleased range, including changes from superseded runs.
function nextVersion() {
  if (!last) return manifest.version;
  if (git("merge-base", last, source) !== git("rev-parse", last + "^{commit}")) {
    return; // An old run was retried after a newer main commit shipped.
  }
  const commits = git("log", "-z", "--format=%B", last + ".." + source, "--",
    "*.go", "go.mod", "go.sum", "LICENSE", "web/src", "web/package.json",
    "web/tsconfig.json", "web/package-lock.json", ":!examples", ":!*_test.go");
  if (!commits) return;
  const messages = commits.split("\0");
  const [major, minor, patch] = last.slice(1).split(".").map(Number);
  const breaking = messages.some(m => /^\w+(\([^)]+\))?!:|^BREAKING[ -]CHANGE:/m.test(m));
  if (breaking && major > 0) return `${major + 1}.0.0`;
  if (breaking || messages.some(m => /^feat(\([^)]+\))?:/.test(m))) {
    return `${major}.${minor + 1}.0`;
  }
  return `${major}.${minor}.${patch + 1}`;
}

// Construct the SDK tree directly in Git. No generated files enter main,
// and consumers need neither a build hook nor the SDK's development tools.
function object(args, input) {
  return execFileSync("git", args, { input, encoding: "utf8" }).trim();
}
const blob = data => object(["hash-object", "-w", "--stdin"], data);
const file = path => blob(readFileSync(path));
const tree = entries => object(["mktree"], entries.join("\n") + "\n");

function webCommit(version) {
  const { scripts, devDependencies, ...pkg } = manifest;
  pkg.version = version;
  pkg.gitHead = source;
  const dist = tree([
    "100644 blob " + file("web/dist/index.js") + "\tindex.js",
    "100644 blob " + file("web/dist/index.d.ts") + "\tindex.d.ts",
  ]);
  const root = tree([
    "100644 blob " + file("LICENSE") + "\tLICENSE",
    "100644 blob " + file("web/README.md") + "\tREADME.md",
    "100644 blob " + blob(JSON.stringify(pkg, null, 2) + "\n") + "\tpackage.json",
    "040000 tree " + dist + "\tdist",
  ]);
  const parent = last ? ["-p", "web-" + last] : [];
  return git("-c", "user.name=github-actions[bot]",
    "-c", "user.email=41898282+github-actions[bot]@users.noreply.github.com",
    "commit-tree", root, ...parent, "-m", `chore: build web SDK ${version} from ${source}`);
}

const version = nextVersion();
if (!version) {
  console.log("No unreleased library changes.");
} else {
  const tag = "v" + version;
  if (!/^v\d+\.\d+\.\d+$/.test(tag)) throw Error("Invalid release version");
  const web = webCommit(version);
  // Neither ref can be moved. A collision or a permission error leaves both untouched.
  execFileSync("git", ["push", "--atomic", "origin",
    source + ":refs/tags/" + tag, web + ":refs/tags/web-" + tag], { stdio: "inherit" });
}
