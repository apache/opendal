/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *   http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing,
 * software distributed under the License is distributed on an
 * "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
 * KIND, either express or implied.  See the License for the
 * specific language governing permissions and limitations
 * under the License.
 */

const assert = require("node:assert/strict");
const { execFileSync } = require("node:child_process");
const fs = require("node:fs/promises");
const os = require("node:os");
const path = require("node:path");
const { test } = require("node:test");
const contributorsPlugin = require("./contributors-plugin");

const scripts = path.join(__dirname, "..", "scripts", "contributors");
const load = async () => ({
  config: (await import(path.join(scripts, "config.mjs"))).default,
  ...(await import(path.join(scripts, "model.mjs"))),
});

test("parses conventional-commit headlines", async () => {
  const { parse } = await load();
  assert.deepEqual(parse("feat(services/s3): support SSE-C (#1234)"), {
    type: "feat", scope: "services/s3", subject: "support SSE-C", pr: 1234, breaking: false,
  });
  assert.deepEqual(parse("refactor(core)!: drop blocking API"), {
    type: "refactor", scope: "core", subject: "drop blocking API", pr: null, breaking: true,
  });
  assert.deepEqual(parse("Bump version to 0.1.0"), {
    type: null, scope: null, subject: "Bump version to 0.1.0", pr: null, breaking: false,
  });
});

test("maps scopes to areas and places", async () => {
  const { config } = await load();
  assert.equal(config.area("feat", "services/s3", ""), "service");
  assert.equal(config.area("fix", "bindings/python", ""), "binding");
  assert.equal(config.area("fix", "python", ""), "binding");
  assert.equal(config.area("feat", "layers/retry", ""), "layer");
  assert.equal(config.area("ci", null, "bump actions"), "infra");
  assert.equal(config.area("docs", null, "fix a typo"), "docs");
  assert.equal(config.area("feat", "gcs", ""), "service");
  assert.equal(config.place("services/s3"), "s3");
  assert.equal(config.place("bindings/python"), "python");
  assert.equal(config.place("ci"), null);
});

test("drops a release tag cut long after the next version", async () => {
  const { releaseTags } = await load();
  const day = 86400;
  const tags = new Map([
    ["v0.1.0", 1 * day],
    ["v0.10.0", 100 * day],
    ["v0.2.0", 20 * day],
    ["v0.1.1", 300 * day], // tagged on main long after v0.2.0
    ["v0.2.0-rc.1", 19 * day],
  ]);
  assert.deepEqual(releaseTags(tags, /^v\d+\.\d+\.\d+$/), ["v0.1.0", "v0.2.0", "v0.10.0"]);
});

test("titles come from what someone did, not from how much", async () => {
  const { config, title } = await load();
  const none = { review: 0, issue: 0, discussion: 0 };
  assert.equal(title(config, { service: 5, docs: 1 }, none).title, "Storage Cartographer");
  // other contributions outweigh the code three to one
  assert.equal(title(config, { core: 2 }, { review: 6, issue: 0, discussion: 0 }).title, "Reviewer");
  assert.equal(title(config, { core: 2 }, { review: 5, issue: 0, discussion: 0 }).title, "Core Machinist");
  assert.equal(title(config, {}, { review: 0, issue: 1, discussion: 0 }).title, "Pathfinder");
  // four or more areas, none dominant, and enough of it
  assert.equal(title(config, { service: 7, binding: 6, core: 6, docs: 5 }, none).title, "All-Layer Polymath");
  assert.equal(title(config, { service: 3, binding: 2, core: 2, docs: 2 }, none).title, "Storage Cartographer");
});

test("leaves out people who asked, by login or card id", async () => {
  const { keep } = await load();
  const cards = [{ id: "alice", login: "Alice" }, { id: "bob", login: "bob" }, { id: "carol-ng", login: "Carol Ng" }];
  assert.deepEqual(keep(cards, ["alice", "carol-ng"]).map((c) => c.id), ["bob"]);
  assert.deepEqual(keep(cards).map((c) => c.id), ["alice", "bob", "carol-ng"]);
});

test("credits commits, reviews and issues to the right people and releases", async (t) => {
  const { config, model } = await load();
  const repo = await fs.mkdtemp(path.join(os.tmpdir(), "opendal-contributors-"));
  t.after(() => fs.rm(repo, { recursive: true, force: true }));
  const git = (args, date) => execFileSync("git", ["-C", repo, ...args], {
    encoding: "utf8",
    env: { ...process.env, GIT_AUTHOR_DATE: date, GIT_COMMITTER_DATE: date, GIT_CONFIG_NOSYSTEM: "1", HOME: repo },
  }).trim();
  git(["init", "-q", "-b", "main"]);
  const commit = (msg, date) => {
    git(["-c", "user.name=t", "-c", "user.email=t@t", "commit", "-q", "--allow-empty", "-m", msg], date);
    return git(["rev-parse", "HEAD"]);
  };
  const c1 = commit("feat(services/s3): add s3 (#1)", "2024-01-01T00:00:00Z");
  git(["tag", "v0.1.0"]);
  const c2 = commit("fix(bindings/python): fix reads (#2)", "2024-02-01T00:00:00Z");
  git(["tag", "v0.2.0"]);
  const c3 = commit("feat(services/s3): support range reads (#3)", "2024-03-01T00:00:00Z");
  git(["tag", "v0.1.1"]); // cut on main after v0.2.0: not a release of this line
  const c4 = commit("chore(deps): bump serde (#4)", "2024-04-01T00:00:00Z");

  const alice = { name: "Alice", email: "alice@example.org", login: "alice", uname: "Alice A.", avatar: null };
  const history = [
    { oid: c4, date: "2024-04-01T00:00:00Z", head: "chore(deps): bump serde (#4)", authors: [{ name: "dependabot[bot]", email: "x", login: "dependabot[bot]" }] },
    { oid: c3, date: "2024-03-01T00:00:00Z", head: "feat(services/s3): support range reads (#3)", authors: [alice] },
    { oid: c2, date: "2024-02-01T00:00:00Z", head: "fix(bindings/python): fix reads (#2)", authors: [{ name: "Bob", email: "123+bob@users.noreply.github.com", login: null }] },
    { oid: c1, date: "2024-01-01T00:00:00Z", head: "feat(services/s3): add s3 (#1)", authors: [alice] },
  ];
  const activity = {
    prs: { 2: { title: "fix reads", merged: "2024-02-01T00:00:00Z", merge: c2, author: "bob", reviews: [
      { at: "2024-02-02T00:00:00Z", state: "APPROVED", who: { login: "carol", name: "Carol", avatar: null } },
      { at: "2024-02-02T00:00:00Z", state: "COMMENTED", who: { login: "bob", name: "Bob", avatar: null } }, // their own PR
    ] } },
    issues: {
      5: { title: "s3 fails", at: "2024-01-15T00:00:00Z", state: "OPEN", reason: null, labels: [], who: { login: "alice" } },
      6: { title: "s3 fails again", at: "2024-01-16T00:00:00Z", state: "CLOSED", reason: "DUPLICATE", labels: [], who: { login: "alice" } },
    },
    discussions: {},
  };
  const { cards, releases, totals } = model(config, repo, history, activity);

  assert.deepEqual(releases.map((r) => r.v), ["v0.1.0", "v0.2.0"]);
  assert.deepEqual(cards.map((c) => [c.no, c.id, c.role]), [
    [1, "alice", "Storage Cartographer"],
    [2, "bob", "Polyglot Binder"],
    [3, "carol", "Reviewer"],
  ]);
  const [a, b, c] = cards;
  assert.equal(a.name, "Alice A.");
  assert.deepEqual(a.lines.map((l) => [l.v, l.k]), [["next", "service"], ["v0.1.0", "service"]]);
  assert.equal(a.i, 1); // the duplicate does not count
  assert.equal(b.gh, 1); // a noreply address names the account
  assert.deepEqual(b.lines.map((l) => l.v), ["v0.2.0"]);
  assert.equal(b.r, 0); // no credit for reviewing your own pull request
  assert.deepEqual(c.acts.map((x) => [x.k, x.n, x.v]), [["review", 2, "v0.2.0"]]);
  assert.equal(totals.people, 3);
  assert.equal(totals.releases, 2);
});

test("builds the landing page, and a page per contributor, from the data", async () => {
  const card = (id, no) => ({ id, no, name: id, login: id, gh: 1, role: "Core Machinist", since: { v: "v0.1.0", t: 0 }, n: 1, c: 1, r: 0, i: 0, q: 0, pic: "", places: [], areas: { core: 1 }, lines: [], acts: [] });
  const data = { generatedAt: "2024-01-01T00:00:00Z", github: "https://github.com/apache/opendal", areas: [], kinds: [], releases: [], totals: {}, cards: [card("a", 1), card("b", 2), card("c", 3)] };
  const { index, shared, pages } = contributorsPlugin.routes(data);
  assert.deepEqual(index.people.map((p) => p.id), ["a", "b", "c"]);
  assert.equal(index.people[0].lines, undefined); // the landing page carries no histories
  assert.deepEqual(shared.ids, ["a", "b", "c"]);
  // neighbours by number, wrapping round
  assert.deepEqual(pages.map((p) => [p.data.near.prev.id, p.id, p.data.near.next.id]), [["c", "a", "b"], ["a", "b", "c"], ["b", "c", "a"]]);

  // without data there is still a landing page, and nothing else
  const empty = contributorsPlugin.routes(null);
  assert.deepEqual(empty.index.people, []);
  assert.equal(empty.shared, null);
  assert.deepEqual(empty.pages, []);
});

test("registers the routes under /community/contributors", async (t) => {
  const siteDir = await fs.mkdtemp(path.join(os.tmpdir(), "opendal-contributors-site-"));
  t.after(() => fs.rm(siteDir, { recursive: true, force: true }));
  const plugin = contributorsPlugin({ baseUrl: "/", siteDir });
  const routes = [];
  const actions = { createData: async (name) => name, addRoute: (r) => routes.push(r) };

  await plugin.contentLoaded({ content: await plugin.loadContent(), actions });
  assert.deepEqual(routes.map((r) => r.path), ["/community/contributors"]);
  assert.deepEqual(Object.keys(routes[0].modules), ["data"]); // Docusaurus refuses modules whose value is null

  const file = path.join(siteDir, ".cache", "contributors", "contributors.json");
  await fs.mkdir(path.dirname(file), { recursive: true });
  const card = { id: "xuanwo", no: 1, name: "Xuanwo", login: "Xuanwo", gh: 1, role: "Core Machinist", since: { v: "", t: 0 }, n: 0, c: 1, r: 0, i: 0, q: 0, pic: "", places: [], areas: {}, lines: [], acts: [] };
  await fs.writeFile(file, JSON.stringify({ generatedAt: "", github: "", areas: [], kinds: [], releases: [], totals: {}, cards: [card] }));
  routes.length = 0;
  await plugin.contentLoaded({ content: await plugin.loadContent(), actions });
  assert.deepEqual(routes.map((r) => r.path), ["/community/contributors", "/community/contributors/xuanwo"]);
  assert.ok(routes.every((r) => r.exact && r.modules.shared === "contributors-shared.json"));
});
