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
const { pathToFileURL } = require("node:url");
const contributorsPlugin = require("./contributors-plugin");

const scripts = path.join(__dirname, "..", "scripts", "contributors");
const load = async () => ({
  config: (await import(path.join(scripts, "config.mjs"))).default,
  ...(await import(path.join(scripts, "model.mjs"))),
  ...(await import(path.join(scripts, "numbers.mjs"))),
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

// A small repository: alice adds S3 and is released in v0.1.0, bob fixes the
// Python binding for v0.2.0, alice adds range reads after v0.1.1 was tagged
// on main (not a release of this line), and a bot bumps a dependency.
async function fixture(t) {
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
  git(["tag", "v0.1.1"]);
  const c4 = commit("chore(deps): bump serde (#4)", "2024-04-01T00:00:00Z");

  const alice = { name: "Alice", email: "alice@example.org", login: "alice", uname: "Alice A.", avatar: null };
  const history = [
    { oid: c4, date: "2024-04-01T00:00:00Z", head: "chore(deps): bump serde (#4)", authors: [{ name: "dependabot[bot]", email: "x", login: "dependabot[bot]" }] },
    { oid: c3, date: "2024-03-01T00:00:00Z", head: "feat(services/s3): support range reads (#3)", authors: [alice] },
    { oid: c2, date: "2024-02-01T00:00:00Z", head: "fix(bindings/python): fix reads (#2)", authors: [{ name: "Bob", email: "123+bob@users.noreply.github.com", login: null }] },
    { oid: c1, date: "2024-01-01T00:00:00Z", head: "feat(services/s3): add s3 (#1)", authors: [alice] },
  ];
  return { repo, c2, history };
}

const review = (login, at) => ({ at, state: "APPROVED", who: { login, name: null, avatar: null } });

test("credits commits, reviews and issues to the right people and releases", async (t) => {
  const { config, model } = await load();
  const { repo, c2, history } = await fixture(t);
  const activity = {
    prs: { 2: { title: "fix reads", merged: "2024-02-01T00:00:00Z", merge: c2, author: "bob", reviews: [
      review("carol", "2024-02-02T00:00:00Z"),
      review("bob", "2024-02-02T00:00:00Z"), // their own PR
    ] } },
    issues: {
      5: { title: "s3 fails", at: "2024-01-15T00:00:00Z", state: "OPEN", reason: null, labels: [], who: { login: "alice" } },
      6: { title: "s3 fails again", at: "2024-01-16T00:00:00Z", state: "CLOSED", reason: "DUPLICATE", labels: [], who: { login: "alice" } },
    },
    discussions: {},
  };
  const { cards, releases, totals, numbers } = model(config, repo, history, activity);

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
  assert.deepEqual(numbers, { next: 4, ids: { alice: 1, bob: 2, carol: 3 } });
});

test("keeps published numbers when activity that counts later reorders people", async (t) => {
  const { config, model } = await load();
  const { repo, c2, history } = await fixture(t);
  const first = model(config, repo, history, { prs: {}, issues: {}, discussions: {} });
  assert.deepEqual(first.numbers, { next: 3, ids: { alice: 1, bob: 2 } });

  // carol reviewed a pull request before bob's first commit; it counts once merged
  const later = { prs: { 2: { title: "fix reads", merged: "2024-02-01T00:00:00Z", merge: c2, author: "bob", reviews: [review("carol", "2024-01-20T00:00:00Z")] } }, issues: {}, discussions: {} };
  assert.deepEqual(model(config, repo, history, later).cards.map((c) => [c.no, c.id]), [[1, "alice"], [2, "carol"], [3, "bob"]]); // from scratch
  const again = model(config, repo, history, later, first.numbers);
  assert.deepEqual(again.cards.map((c) => [c.no, c.id]), [[1, "alice"], [2, "bob"], [3, "carol"]]);
  assert.deepEqual(again.numbers, { next: 4, ids: { alice: 1, bob: 2, carol: 3 } });
});

test("numbers newcomers after everyone numbered before, and never reuses a number", async () => {
  const { number } = await load();
  const previous = { next: 4, ids: { alice: 1, bob: 2, carol: 3 } };
  // someone missing from this build keeps their number for when they come back
  assert.deepEqual(number(["alice", "dave", "carol"], previous), { next: 5, ids: { alice: 1, bob: 2, carol: 3, dave: 4 } });
  // someone who asked to be left out is no longer listed, and their number is not given again
  assert.deepEqual(number(["alice", "bob", "dave"], previous, ["Carol"]), { next: 5, ids: { alice: 1, bob: 2, dave: 4 } });
  assert.deepEqual(number(["bob", "alice"], undefined), { next: 3, ids: { bob: 1, alice: 2 } });
  // an id is any name, including ones every object inherits
  assert.deepEqual(number(["alice", "constructor", "tostring", "hasOwnProperty"], previous), {
    next: 7, ids: { alice: 1, bob: 2, carol: 3, constructor: 4, tostring: 5, hasOwnProperty: 6 },
  });
});

test("reads production numbers from the fetched gh-pages tree", async (t) => {
  const { publishedNumbers } = await load();
  const { repo } = await fixture(t);
  const pages = await fs.mkdtemp(path.join(os.tmpdir(), "opendal-gh-pages-"));
  t.after(() => fs.rm(pages, { recursive: true, force: true }));
  const git = (dir, ...args) => execFileSync("git", ["-C", dir, ...args], { stdio: "pipe" });
  const publish = () => {
    git(pages, "add", "--all");
    git(pages, "-c", "user.name=t", "-c", "user.email=t@t", "commit", "-q", "--no-gpg-sign", "--allow-empty", "-m", "Publish site");
  };
  git(pages, "init", "-q", "-b", "gh-pages");
  git(pages, "config", "uploadpack.allowFilter", "true");
  git(repo, "remote", "add", "origin", pathToFileURL(pages).href);

  publish();
  assert.equal(publishedNumbers(repo), null);

  const dir = path.join(pages, "community", "contributors");
  const file = path.join(dir, "numbers.json");
  await fs.mkdir(dir, { recursive: true });
  const published = { next: 3, ids: { alice: 1, bob: 2 } };
  await fs.writeFile(file, JSON.stringify(published));
  publish();
  assert.deepEqual(publishedNumbers(repo), published);

  await fs.writeFile(file, JSON.stringify({ next: 2, ids: { bob: 2 } }));
  publish();
  assert.throws(() => publishedNumbers(repo), /is not a numbering table/);

  git(pages, "update-ref", "-d", "refs/heads/gh-pages");
  assert.throws(() => publishedNumbers(repo), /couldn't find remote ref refs\/heads\/gh-pages/);
});

// the live site, offline: `answer(url)` gives { status, body }, or throws
function site(t, answer) {
  const real = globalThis.fetch;
  globalThis.fetch = async (url) => {
    const { status, body } = answer(String(url));
    return { ok: status >= 200 && status < 300, status, json: async () => JSON.parse(body) };
  };
  t.after(() => { globalThis.fetch = real; });
}

test("preview numbers prefer the live table over an older cache", async (t) => {
  const { previewNumbers } = await load();
  const url = "https://opendal.apache.org/community/contributors/numbers.json";
  const published = { next: 3, ids: { alice: 1, bob: 2 } };
  const stale = { next: 2, ids: { alice: 1 } };
  site(t, () => ({ status: 200, body: JSON.stringify(published) }));
  assert.deepEqual(await previewNumbers({ url, cached: stale }), published);
});

test("preview numbers fall back to the cache when the site table is absent or unreadable", async (t) => {
  const { previewNumbers } = await load();
  const url = "https://opendal.apache.org/community/contributors/numbers.json";
  const cached = { next: 2, ids: { alice: 1 } };
  let answer;
  site(t, (u) => answer(u));

  answer = () => ({ status: 404, body: "" });
  assert.deepEqual(await previewNumbers({ url, cached }), cached);
  assert.equal(await previewNumbers({ url, cached: null }), null);

  for (const broken of [
    () => { throw new Error("connect ETIMEDOUT"); },
    () => ({ status: 503, body: "" }),
    () => ({ status: 200, body: "<html>maintenance</html>" }),
    () => ({ status: 200, body: JSON.stringify({ next: 2, ids: { alice: 5 } }) }),
  ]) {
    answer = broken;
    assert.deepEqual(await previewNumbers({ url, cached }), cached);
  }
});

// GitHub, offline: `answer(query, variables)` gives the `data` of a response
function github(t, answer) {
  const real = globalThis.fetch;
  globalThis.fetch = async (url, init) => {
    const { query, variables } = JSON.parse(init.body);
    return { ok: true, json: async () => ({ data: answer(query, variables) }) };
  };
  t.after(() => { globalThis.fetch = real; });
}
const done = { hasNextPage: false, endCursor: null };
const more = (cursor) => ({ hasNextPage: true, endCursor: cursor });
const user = (i) => ({ name: `Person ${i}`, email: `p${i}@example.org`, user: { login: `p${i}`, name: null, avatarUrl: null } });
const ghReview = (i) => ({ state: "APPROVED", submittedAt: "2024-02-02T00:00:00Z", author: { login: `r${i}`, name: null, avatarUrl: null } });
const empty = { repository: { c: { pageInfo: done, nodes: [] } }, rateLimit: { remaining: 5000 } };
const range = (n) => Array.from({ length: n }, (_, i) => i);
const repoConfig = { owner: "apache", repo: "opendal" };

test("reads every author of a commit, and rebuilds a history cut short before", async (t) => {
  const { fetchHistory } = await import(path.join(scripts, "github.mjs"));
  const dir = await fs.mkdtemp(path.join(os.tmpdir(), "opendal-history-"));
  t.after(() => fs.rm(dir, { recursive: true, force: true }));
  const file = path.join(dir, "history.json");
  // a cache from before authors were paginated, with a commit cut at ten
  await fs.writeFile(file, JSON.stringify({ commits: [{ oid: "c1", date: "2024-01-01T00:00:00Z", head: "feat(bindings/swift): add swift", authors: range(10).map((i) => ({ login: `p${i}` })) }] }));
  github(t, (query, v) => {
    if (query.includes("history(")) {
      return { repository: { defaultBranchRef: { target: { history: { pageInfo: done, nodes: [
        { oid: "c1", committedDate: "2024-01-01T00:00:00Z", messageHeadline: "feat(bindings/swift): add swift", authors: { pageInfo: more("a10"), nodes: range(10).map(user) } },
      ] } } } } };
    }
    assert.match(query, /object\(oid: \$oid\)/);
    assert.deepEqual([v.oid, v.cursor], ["c1", "a10"]);
    return { repository: { object: { authors: { pageInfo: done, nodes: [user(10)] } } } };
  });
  const commits = await fetchHistory({ token: "t", file, config: repoConfig });
  assert.equal(commits.length, 1);
  assert.deepEqual(commits[0].authors.map((a) => a.login), range(11).map((i) => `p${i}`));
  assert.equal(JSON.parse(await fs.readFile(file, "utf8")).version, 2);
});

test("reads every review of a pull request, and re-reads a cache cut short before", async (t) => {
  const { fetchActivity } = await import(path.join(scripts, "github.mjs"));
  const dir = await fs.mkdtemp(path.join(os.tmpdir(), "opendal-activity-"));
  t.after(() => fs.rm(dir, { recursive: true, force: true }));
  const file = path.join(dir, "activity.json");
  // a finished refresh from before reviews were paginated: PR #7 is cut at ten
  await fs.writeFile(file, JSON.stringify({ complete: true, fetchedAt: "2026-06-01T00:00:00Z", prs: { 7: { reviews: range(10).map((i) => ({ who: { login: `r${i}` } })) } }, issues: {}, discussions: {} }));
  github(t, (query, v) => {
    if (query.includes("pullRequests(")) {
      return { repository: { c: { pageInfo: done, nodes: [
        // last touched long before that refresh, so only a full re-read finds it
        { number: 7, title: "big change", updatedAt: "2025-01-01T00:00:00Z", mergedAt: "2025-01-01T00:00:00Z", mergeCommit: { oid: "c7" }, author: { login: "a" }, latestReviews: { pageInfo: more("r10"), nodes: range(10).map(ghReview) } },
      ] } }, rateLimit: { remaining: 5000 } };
    }
    if (query.includes("pullRequest(number")) {
      assert.deepEqual([v.number, v.cursor], [7, "r10"]);
      return { repository: { pullRequest: { latestReviews: { pageInfo: done, nodes: [ghReview(10)] } } } };
    }
    return empty;
  });
  const cache = await fetchActivity({ token: "t", file, config: repoConfig });
  assert.deepEqual(cache.prs[7].reviews.map((r) => r.who.login), range(11).map((i) => `r${i}`));
  assert.equal(cache.version, 2);
  assert.equal(cache.complete, true);
});

test("keeps the last finished activity snapshot whole when a refresh stops part-way", async (t) => {
  const { fetchActivity } = await import(path.join(scripts, "github.mjs"));
  const dir = await fs.mkdtemp(path.join(os.tmpdir(), "opendal-activity-"));
  t.after(() => fs.rm(dir, { recursive: true, force: true }));
  const file = path.join(dir, "activity.json");
  const issue = { title: "reads fail", at: "2025-12-01T00:00:00Z", state: "OPEN", reason: null, labels: [], who: { login: "reporter", name: null, avatar: null } };
  const before = { version: 2, complete: true, fetchedAt: "2026-01-01T00:00:00Z", fullAt: new Date().toISOString(), prs: { 1: { title: "old", reviews: [] } }, issues: { 2: issue }, discussions: {} };
  await fs.writeFile(file, JSON.stringify(before));
  github(t, (query) => {
    if (query.includes("pullRequests(")) return empty;
    if (query.includes("issues(")) {
      // the reporter's only issue is now a duplicate, then the budget runs out
      return { repository: { c: { pageInfo: more("i1"), nodes: [
        { number: 2, title: "reads fail", updatedAt: "2026-02-01T00:00:00Z", createdAt: "2025-12-01T00:00:00Z", state: "CLOSED", stateReason: "DUPLICATE", author: { login: "reporter", name: null, avatarUrl: null }, labels: { nodes: [] } },
      ] } }, rateLimit: { remaining: 29 } };
    }
    throw new Error("the refresh should have stopped");
  });
  const used = await fetchActivity({ token: "t", file, config: repoConfig });
  assert.deepEqual(used, before); // what the page is built from
  assert.deepEqual(JSON.parse(await fs.readFile(file, "utf8")), before);
});

test("publishes pictures only for people with a card", async (t) => {
  const { avatars } = await import(path.join(scripts, "avatars.mjs"));
  const dir = await fs.mkdtemp(path.join(os.tmpdir(), "opendal-avatars-"));
  t.after(() => fs.rm(dir, { recursive: true, force: true }));
  const pictures = path.join(dir, "img");
  const index = path.join(dir, "avatars.json");
  await fs.mkdir(pictures);
  await fs.writeFile(path.join(pictures, "alice.png"), "a");
  await fs.writeFile(path.join(pictures, "bob.png"), "b"); // bob has since asked to be left out
  const src = "https://avatars.githubusercontent.com/alice";
  const key = require("node:crypto").createHash("sha1").update(`${src}?s=160`).digest("hex").slice(0, 12);
  await fs.writeFile(index, JSON.stringify({ alice: { key, file: "alice.png", at: Date.now() }, bob: { key: "x", file: "bob.png" } }));
  github(t, () => { throw new Error("nothing should be downloaded"); });

  const cards = [{ id: "alice", avatar: src }];
  const result = await avatars(cards, { dir: pictures, index });
  assert.equal(cards[0].pic, "alice.png");
  assert.deepEqual(await fs.readdir(pictures), ["alice.png"]);
  assert.deepEqual(Object.keys(JSON.parse(await fs.readFile(index, "utf8"))), ["alice"]);
  assert.equal(result.removed, 1);
});

test("a picture that fails to download leaves no picture, whatever the id", async (t) => {
  const { avatars } = await import(path.join(scripts, "avatars.mjs"));
  const dir = await fs.mkdtemp(path.join(os.tmpdir(), "opendal-avatars-"));
  t.after(() => fs.rm(dir, { recursive: true, force: true }));
  github(t, () => { throw new Error("offline"); });
  const cards = [{ id: "constructor", avatar: "https://avatars.githubusercontent.com/constructor" }];
  const result = await avatars(cards, { dir: path.join(dir, "img"), index: path.join(dir, "avatars.json") });
  assert.equal(cards[0].pic, "");
  assert.equal(result.failed, 1);
});

test("an account's name and picture come from the newest commit or activity", async (t) => {
  const { config, model } = await load();
  const { repo, history } = await fixture(t);
  // alice renamed herself between commits; the cache holds both names
  const renamed = history.map((c) => ({ ...c, authors: c.authors.map((a) => (a.login === "alice"
    ? { ...a, uname: c.date < "2024-02-01" ? "Alice Old" : "Alice New", avatar: c.date < "2024-02-01" ? "https://a/old" : "https://a/new" } : a)) }));
  const byId = (cards) => Object.fromEntries(cards.map((c) => [c.id, c]));
  assert.equal(byId(model(config, repo, renamed, null).cards).alice.name, "Alice New");
  assert.equal(byId(model(config, repo, renamed, null).cards).alice.avatar, "https://a/new");
  const later = { prs: {}, discussions: {}, issues: { 9: { title: "x", at: "2024-05-01T00:00:00Z", state: "OPEN", reason: null, labels: [], who: { login: "alice", name: "Alice Newest", avatar: "https://a/newest" } } } };
  const alice = byId(model(config, repo, renamed, later).cards).alice;
  assert.deepEqual([alice.name, alice.avatar], ["Alice Newest", "https://a/newest"]);
});

// the fixture's four commits, by other authors
async function authored(t, authors) {
  const { repo, history } = await fixture(t);
  return { repo, history: history.map((c, i) => ({ ...c, authors: authors[i] })) };
}

test("people without an account get ids that no GitHub login can take", async (t) => {
  const { config, model } = await load();
  const smith = (login, email) => ({ name: "John Smith", email, login });
  const { repo, history } = await authored(t, [
    [{ name: "Crab", email: "c@example.net", login: null }, { name: "🦀", email: "crab@example.net", login: null }],
    [smith(null, "js3@example.net"), { name: "@someone", email: "s@example.net", login: null }],
    [smith("jsmith", "js2@example.net")],
    [smith("john-smith", "js1@example.net")],
  ]);
  const { cards } = model(config, repo, history, null);
  const ids = cards.map((c) => c.id);
  // two accounts commit as John Smith, so the third, unlinked one stays apart
  assert.ok(ids.includes("john-smith") && ids.includes("jsmith") && ids.includes("~john-smith"));
  assert.equal(cards.find((c) => c.id === "john-smith").c, 1);
  assert.ok(ids.includes("~someone"));
  assert.ok(ids.some((id) => /^~[0-9a-f]{10}$/.test(id))); // a name with no letters or digits
  assert.ok(ids.every((id) => id && id !== "~"));
});

test("people without an account keep the number they had under a bare slug", async (t) => {
  const { config, model, migrate } = await load();
  const { repo, history } = await authored(t, [
    [{ name: "Alice", email: "a@example.net", login: "alice" }],
    [{ name: "Zhang San", email: "zs@example.net", login: null }],
    [{ name: "Zhang San", email: "zs@example.net", login: null }],
    [{ name: "Alice", email: "a@example.net", login: "alice" }],
  ]);
  const published = { next: 4, ids: { "zhang-san": 1, alice: 2, bob: 3 } };
  const { cards, numbers } = model(config, repo, history, null, published);
  assert.deepEqual(cards.map((c) => [c.no, c.id]), [[1, "~zhang-san"], [2, "alice"]]);
  assert.deepEqual(numbers, { next: 4, ids: { alice: 2, bob: 3, "~zhang-san": 1 } });
  // an old id that now belongs to someone in this build stays theirs
  assert.deepEqual(migrate(published, [["~alice", "alice"]], new Set(["alice", "~alice"])).ids, published.ids);
});

test("leaving someone out by name drops every id they had from the numbering", async (t) => {
  const { config, model } = await load();
  const { repo, history } = await authored(t, [
    [{ name: "Alice", email: "a@example.net", login: "alice" }],
    [{ name: "Zhang San", email: "zs@example.net", login: null }],
    [{ name: "Zhang San", email: "zs@example.net", login: null }],
    [{ name: "Alice", email: "a@example.net", login: "alice" }],
  ]);
  const published = { next: 3, ids: { "zhang-san": 1, alice: 2 } };
  const { cards, numbers } = model({ ...config, exclude: ["Zhang San"] }, repo, history, null, published);
  assert.deepEqual(cards.map((c) => c.id), ["alice"]);
  assert.deepEqual(numbers, { next: 3, ids: { alice: 2 } });
});

test("reads the whole history again once a week", async (t) => {
  const { fetchHistory } = await import(path.join(scripts, "github.mjs"));
  const dir = await fs.mkdtemp(path.join(os.tmpdir(), "opendal-history-"));
  t.after(() => fs.rm(dir, { recursive: true, force: true }));
  const file = path.join(dir, "history.json");
  const now = new Date().toISOString(), weekAgo = new Date(Date.now() - 8 * 86400e3).toISOString();
  const unlinked = { oid: "c1", date: "2024-01-01T00:00:00Z", head: "feat: x", authors: [{ name: "Alice", email: "alice@corp.example", login: null }] };
  // the author has since added that email to GitHub
  github(t, () => ({ repository: { defaultBranchRef: { target: { history: { pageInfo: done, nodes: [
    { oid: "c1", committedDate: "2024-01-01T00:00:00Z", messageHeadline: "feat: x", authors: { pageInfo: done, nodes: [{ name: "Alice", email: "alice@corp.example", user: { login: "alice", name: "Alice", avatarUrl: null } }] } },
  ] } } } } }));

  await fs.writeFile(file, JSON.stringify({ version: 2, fetchedAt: now, fullAt: now, commits: [unlinked] }));
  assert.equal((await fetchHistory({ token: "t", file, config: repoConfig }))[0].authors[0].login, null); // a day later: incremental

  await fs.writeFile(file, JSON.stringify({ version: 2, fetchedAt: now, fullAt: weekAgo, commits: [unlinked] }));
  assert.equal((await fetchHistory({ token: "t", file, config: repoConfig }))[0].authors[0].login, "alice");
  assert.ok(Date.parse(JSON.parse(await fs.readFile(file, "utf8")).fullAt) > Date.parse(weekAgo));
});

test("reads all activity again once a week, so deleted issues drop out", async (t) => {
  const { fetchActivity } = await import(path.join(scripts, "github.mjs"));
  const dir = await fs.mkdtemp(path.join(os.tmpdir(), "opendal-activity-"));
  t.after(() => fs.rm(dir, { recursive: true, force: true }));
  const file = path.join(dir, "activity.json");
  const spam = { title: "buy now", at: "2026-11-20T00:00:00Z", state: "OPEN", reason: null, labels: [], who: { login: "spammer", name: null, avatar: null } };
  const day = new Date(Date.now() - 86400e3).toISOString(), weekAgo = new Date(Date.now() - 8 * 86400e3).toISOString();
  await fs.writeFile(file, JSON.stringify({ version: 2, complete: true, fetchedAt: day, fullAt: weekAgo, prs: {}, issues: { 5: spam }, discussions: {} }));
  github(t, () => empty); // the issue has been deleted, so GitHub no longer lists it
  const cache = await fetchActivity({ token: "t", file, config: repoConfig });
  assert.deepEqual(cache.issues, {});
  assert.ok(Date.parse(cache.fullAt) > Date.parse(weekAgo));
});

test("retries a request whose connection drops", async (t) => {
  const { fetchHistory } = await import(path.join(scripts, "github.mjs"));
  const dir = await fs.mkdtemp(path.join(os.tmpdir(), "opendal-history-"));
  t.after(() => fs.rm(dir, { recursive: true, force: true }));
  let calls = 0;
  const real = globalThis.fetch;
  globalThis.fetch = async () => {
    if (calls++ === 0) throw new TypeError("fetch failed");
    return { ok: true, json: async () => ({ data: { repository: { defaultBranchRef: { target: { history: { pageInfo: done, nodes: [] } } } } } }) };
  };
  t.after(() => { globalThis.fetch = real; });
  assert.deepEqual(await fetchHistory({ token: "t", file: path.join(dir, "history.json"), config: repoConfig }), []);
  assert.equal(calls, 2);
});

test("checks pictures again after a week, without downloading unchanged ones", async (t) => {
  const { avatars } = await import(path.join(scripts, "avatars.mjs"));
  const dir = await fs.mkdtemp(path.join(os.tmpdir(), "opendal-avatars-"));
  t.after(() => fs.rm(dir, { recursive: true, force: true }));
  const pictures = path.join(dir, "img"), index = path.join(dir, "avatars.json");
  await fs.mkdir(pictures);
  await fs.writeFile(path.join(pictures, "alice.png"), "old");
  const src = "https://avatars.githubusercontent.com/u/1?v=4";
  const key = require("node:crypto").createHash("sha1").update(`${src}&s=160`).digest("hex").slice(0, 12);
  const weekAgo = Date.now() - 8 * 86400e3;
  const png = Buffer.from([0x89, 0x50, 0x4e, 0x47, 1, 2, 3]);
  let answer;
  const real = globalThis.fetch;
  globalThis.fetch = async (url, init) => answer(init.headers || {});
  t.after(() => { globalThis.fetch = real; });

  await fs.writeFile(index, JSON.stringify({ alice: { key, file: "alice.png", at: weekAgo, etag: '"v1"' } }));
  answer = (headers) => { assert.equal(headers["If-None-Match"], '"v1"'); return { ok: false, status: 304, headers: new Map() }; };
  let r = await avatars([{ id: "alice", avatar: src }], { dir: pictures, index });
  assert.equal(r.fetched, 0);
  assert.equal(await fs.readFile(path.join(pictures, "alice.png"), "utf8"), "old");
  assert.ok(JSON.parse(await fs.readFile(index, "utf8")).alice.at > weekAgo);

  await fs.writeFile(index, JSON.stringify({ alice: { key, file: "alice.png", at: weekAgo, etag: '"v1"' } }));
  answer = () => ({ ok: true, status: 200, headers: new Map([["etag", '"v2"']]), arrayBuffer: async () => png });
  r = await avatars([{ id: "alice", avatar: src }], { dir: pictures, index });
  assert.equal(r.fetched, 1);
  assert.deepEqual(await fs.readFile(path.join(pictures, "alice.png")), png);
  assert.equal(JSON.parse(await fs.readFile(index, "utf8")).alice.etag, '"v2"');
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
