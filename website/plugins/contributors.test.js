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
  return { repo, c2, history, git };
}

// Run the generator in a checkout with a local gh-pages branch and offline
// GitHub responses. Each build reads the previous build's published table.
async function generator(t) {
  const { repo, history, git } = await fixture(t);
  const website = path.join(repo, "website");
  const source = path.join(website, "scripts", "contributors");
  const cache = path.join(website, ".cache", "contributors");
  const pages = path.join(repo, "pages");
  const numbersPath = path.join("community", "contributors", "numbers.json");
  await fs.cp(scripts, source, { recursive: true });
  await fs.mkdir(path.join(pages, path.dirname(numbersPath)), { recursive: true });
  git(["-C", pages, "init", "-q", "-b", "gh-pages"]);
  git(["-C", pages, "config", "uploadpack.allowFilter", "true"]);
  git(["remote", "add", "origin", pathToFileURL(pages).href]);
  function publish() {
    git(["-C", pages, "add", "--all"]);
    git(["-C", pages, "-c", "user.name=Fixture", "-c", "user.email=fixture@example.invalid", "commit", "-q", "--allow-empty", "-m", "Publish site"]);
  }
  publish();
  async function publishNumbers(table) {
    await fs.writeFile(path.join(pages, numbersPath), JSON.stringify(table));
    publish();
  }

  async function build({ commits, issues = [], exclude = [], refresh = true, deploy = true, strict = true }) {
    if (refresh) {
      for (const file of ["history.json", "activity.json"]) {
        const location = path.join(cache, file);
        const snapshot = await fs.readFile(location, "utf8").catch((error) => {
          if (error.code !== "ENOENT") throw error;
          return null;
        });
        if (snapshot) await fs.writeFile(location, JSON.stringify({ ...JSON.parse(snapshot), fullAt: null }));
      }
    }
    const responses = JSON.stringify({ commits, issues });
    const preload = `
      import config from ${JSON.stringify(pathToFileURL(path.join(source, "config.mjs")).href)};
      config.exclude = ${JSON.stringify(exclude)};
      const { commits, issues } = ${responses};
      const page = (nodes) => ({ pageInfo: { hasNextPage: false, endCursor: null }, nodes });
      globalThis.fetch = async (url, request) => {
        if (new URL(url).hostname === "avatars.githubusercontent.com") {
          const png = Buffer.from("iVBORw0KGgoAAAANSUhEUgAAAAEAAAABCAQAAAC1HAwCAAAAC0lEQVR42mP8/x8AAwMCAO+/l34AAAAASUVORK5CYII=", "base64");
          return new Response(png);
        }
        if (String(url) === new URL("numbers.json", config.published).href) return new Response(null, { status: 404 });
        if (url !== "https://api.github.com/graphql") throw new Error("Unexpected URL " + url);
        const { query } = JSON.parse(request.body);
        if (query.includes("history(")) {
          return Response.json({ data: { repository: { defaultBranchRef: { target: { history: page(commits.map((c) => ({
            oid: c.oid, committedDate: c.date, messageHeadline: c.head, authors: page(c.authors),
          }))) } } } } });
        }
        return Response.json({ data: { repository: { c: page(query.includes("issues(") ? issues : []) }, rateLimit: { remaining: 5000 } } });
      };
    `;
    execFileSync(process.execPath, ["--import", `data:text/javascript,${encodeURIComponent(preload)}`, path.join(source, "index.mjs")], {
      cwd: website,
      env: { ...process.env, HOME: repo, GIT_CONFIG_NOSYSTEM: "1", GITHUB_TOKEN: "fixture", OPENDAL_CONTRIBUTORS_STRICT: String(strict) },
      stdio: "pipe",
    });
    const published = await fs.readFile(path.join(cache, "static", numbersPath), "utf8");
    const numbers = JSON.parse(published);
    if (deploy) await publishNumbers(numbers);
    const output = await fs.readFile(path.join(cache, "contributors.json"), "utf8");
    return { cards: JSON.parse(output).cards, numbers, published: published + output };
  }

  async function websiteArtifacts() {
    const plugin = contributorsPlugin({ baseUrl: "/", siteDir: website });
    const routes = [];
    const modules = new Map();
    await plugin.contentLoaded({ content: await plugin.loadContent(), actions: {
      addRoute: ({ path }) => routes.push(path),
      async createData(name, json) {
        modules.set(name, JSON.parse(json));
        return name;
      },
    } });
    const imageFiles = (dir) => fs.readdir(path.join(cache, "static", "img", dir));
    return {
      routes,
      directory: modules.get("contributors-index.json").people.map(({ id }) => id),
      avatars: await imageFiles("contributors"),
      previews: await imageFiles("contributor-cards"),
    };
  }
  return { history, cache, build, publishNumbers, websiteArtifacts };
}

const unlinkedAuthor = { name: "Jules Porter", email: "jules@private.example", user: null };
const linkedAuthor = { ...unlinkedAuthor, user: { login: "julesp", name: "JP" } };
const issueAuthor = {
  number: 17, title: "A report", updatedAt: "2024-04-01T00:00:00Z", createdAt: "2024-04-01T00:00:00Z",
  state: "OPEN", author: { login: "jules-porter" }, labels: { nodes: [] },
};

function withAuthors(history, ...authors) {
  return history.map((commit, index) => ({ ...commit, authors: authors[index] ? [authors[index]] : [] }));
}

const cardNumbers = ({ cards }) => Object.fromEntries(cards.map(({ id, no }) => [id, no]));

test("linking the same commit author keeps the published number across builds", async (t) => {
  const { history, cache, build, publishNumbers } = await generator(t);
  const initial = await build({ commits: withAuthors(history, unlinkedAuthor) });
  assert.deepEqual(cardNumbers(initial), { "~jules-porter": 1 });

  const linked = withAuthors(history, linkedAuthor);
  // A weekly refresh may update history before a deploy from an older table.
  await publishNumbers({ next: 2, ids: { "~jules-porter": 1 } });
  const refreshed = await build({ commits: linked, deploy: false });
  assert.deepEqual(cardNumbers(refreshed), { julesp: 1 });
  const retried = await build({ commits: linked, refresh: false, deploy: false });
  assert.deepEqual(cardNumbers(retried), { julesp: 1 });

  // A clean runner only needs the public table written by the new generator.
  await publishNumbers(initial.numbers);
  await fs.rm(cache, { recursive: true });
  const restored = await build({ commits: linked });
  assert.deepEqual(cardNumbers(restored), { julesp: 1 });
  assert.deepEqual(restored.numbers.ids, { julesp: 1 });
  assert.equal(restored.numbers.next, 2);
  assert.ok(!initial.published.includes(unlinkedAuthor.email));
  assert.ok(!restored.published.includes(unlinkedAuthor.email));

  // The previously visible card also proves ownership for a new name opt-out.
  await publishNumbers(initial.numbers);
  await fs.rm(cache, { recursive: true });
  for (const refresh of [true, false, true]) {
    const optedOut = await build({ commits: linked, exclude: [unlinkedAuthor.name], refresh });
    assert.deepEqual(cardNumbers(optedOut), {});
    assert.deepEqual(optedOut.numbers.ids, {});
    assert.equal(optedOut.numbers.next, 2);
    assert.ok(!optedOut.published.includes(unlinkedAuthor.name));
    assert.ok(!optedOut.published.includes("julesp"));
    assert.ok(!optedOut.published.includes(history[0].oid));
  }
});

test("a name opt-out follows the same commit to its linked account across builds", async (t) => {
  const { history, cache, build, websiteArtifacts } = await generator(t);
  const commits = withAuthors(history, unlinkedAuthor);
  const initial = await build({ commits });
  assert.deepEqual(cardNumbers(initial), { "~jules-porter": 1 });
  assert.ok((await websiteArtifacts()).previews.includes("1.jpg"));

  const namesake = { ...unlinkedAuthor, email: "namesake@private.example", user: { login: "other-jules", name: "J. Porter" } };
  const exclude = [unlinkedAuthor.name];
  const optedOut = await build({ commits, exclude });
  assert.deepEqual(cardNumbers(optedOut), {});
  const historyFile = path.join(cache, "history.json");
  const preLinkHistory = await fs.readFile(historyFile);
  const linked = withAuthors(history, linkedAuthor, namesake);
  for (const refresh of [true, false, true]) {
    const result = await build({ commits: linked, exclude, refresh });
    assert.deepEqual(cardNumbers(result), { "other-jules": 2 });
    assert.deepEqual(result.numbers.ids, { "other-jules": 2 });
    assert.equal(result.cards[0].c, 1);
    assert.ok(!result.published.includes("julesp"));
    assert.ok(!result.published.includes(unlinkedAuthor.email));
    assert.ok(!result.published.includes(unlinkedAuthor.name));
    assert.deepEqual(await websiteArtifacts(), {
      routes: ["/community/contributors/other-jules"],
      directory: ["other-jules"],
      avatars: ["other-jules.png"],
      previews: ["2.jpg", "index.jpg"],
    });
  }

  // A new runner can restore just its pre-link history, without site outputs.
  await fs.rm(cache, { recursive: true });
  await fs.mkdir(cache, { recursive: true });
  await fs.writeFile(historyFile, preLinkHistory);
  assert.deepEqual(cardNumbers(await build({ commits: linked, exclude })), { "other-jules": 2 });

  // An explicit login works even when the runner has no history cache.
  await fs.rm(cache, { recursive: true });
  assert.deepEqual(cardNumbers(await build({ commits: linked, exclude: [linkedAuthor.user.login] })), { "other-jules": 2 });
});

test("an unlinked author's opt-out preserves a separate account's number", async (t) => {
  const { history, build } = await generator(t);
  const commits = withAuthors(history, unlinkedAuthor);
  const issues = [issueAuthor];
  const initial = await build({ commits, issues });
  assert.deepEqual(cardNumbers(initial), { "~jules-porter": 1, "jules-porter": 2 });
  for (const refresh of [true, false]) {
    const result = await build({ commits, issues, exclude: [unlinkedAuthor.name], refresh });
    assert.deepEqual(cardNumbers(result), { "jules-porter": 2 });
    assert.deepEqual(result.numbers.ids, { "jules-porter": 2 });
    assert.equal(result.numbers.next, 3);
  }
});

test("a vanished account keeps its number when an unlinked namesake first appears", async (t) => {
  const { history, build } = await generator(t);
  const earlier = { name: "Earlier", email: "earlier@example.invalid", user: { login: "earlier" } };
  const initial = await build({ commits: withAuthors(history, null, earlier), issues: [issueAuthor] });
  assert.deepEqual(cardNumbers(initial), { earlier: 1, "jules-porter": 2 });
  const commits = withAuthors(history, unlinkedAuthor, earlier);
  for (const refresh of [true, false]) {
    const absent = await build({ commits, refresh });
    assert.deepEqual(cardNumbers(absent), { earlier: 1, "~jules-porter": 3 });
    assert.deepEqual(absent.numbers.ids, { earlier: 1, "jules-porter": 2, "~jules-porter": 3 });
  }
  const returned = await build({ commits, issues: [issueAuthor] });
  assert.deepEqual(cardNumbers(returned), { earlier: 1, "jules-porter": 2, "~jules-porter": 3 });
});

test("a restored local bare-slug table can use its original card as ownership evidence", async (t) => {
  const { history, cache, build } = await generator(t);
  const commits = withAuthors(history, unlinkedAuthor);
  const prior = await build({ commits, strict: false, deploy: false });
  const output = path.join(cache, "contributors.json");
  const data = JSON.parse(await fs.readFile(output, "utf8"));
  data.cards = prior.cards.map((card) => ({ ...card, id: "jules-porter" }));
  await fs.writeFile(output, JSON.stringify(data));
  await fs.writeFile(path.join(cache, "numbers.json"), JSON.stringify({ next: 2, ids: { "jules-porter": 1 } }));
  const migrated = await build({ commits, strict: false, deploy: false });
  assert.deepEqual(cardNumbers(migrated), { "~jules-porter": 1 });
  assert.deepEqual(migrated.numbers.ids, { "~jules-porter": 1 });
});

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
  await fs.writeFile(index, JSON.stringify({ alice: { key, file: "alice.png" }, bob: { key: "x", file: "bob.png" } }));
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
    [],
    [smith("john-smith", "js1@example.net")],
  ]);
  const { cards } = model(config, repo, history, null);
  const ids = cards.map((c) => c.id);
  assert.ok(ids.includes("john-smith") && ids.includes("~john-smith"));
  assert.equal(cards.find((c) => c.id === "john-smith").c, 1);
  assert.ok(ids.includes("~someone"));
  assert.ok(ids.some((id) => /^~[0-9a-f]{10}$/.test(id))); // a name with no letters or digits
  assert.ok(ids.every((id) => id && id !== "~"));
});

test("people without an account keep a proven number previously issued under a bare slug", async (t) => {
  const { config, model } = await load();
  const { repo, history } = await authored(t, [
    [{ name: "Alice", email: "a@example.net", login: "alice" }],
    [{ name: "Zhang San", email: "zs@example.net", login: null }],
    [{ name: "Zhang San", email: "zs@example.net", login: null }],
    [{ name: "Alice", email: "a@example.net", login: "alice" }],
  ]);
  const published = { next: 4, ids: { "zhang-san": 1, alice: 2, bob: 3 } };
  const priorCard = { id: "zhang-san", no: 1, gh: 0, lines: [{ h: history[1].oid.slice(0, 10) }] };
  const { cards, numbers } = model(config, repo, history, null, published, [priorCard]);
  assert.deepEqual(cards.map((c) => [c.no, c.id]), [[1, "~zhang-san"], [2, "alice"]]);
  assert.equal(numbers.next, 4);
  assert.deepEqual(numbers.ids, { alice: 2, bob: 3, "~zhang-san": 1 });
  // A live account with the former bare id keeps its own number.
  const unlinkedAlice = { name: "Alice", email: "different-alice@example.net", login: null };
  history[1].authors.push(unlinkedAlice);
  const oldAlice = { ...priorCard, id: "alice", no: 2 };
  const both = model(config, repo, history, null, published, [oldAlice]);
  assert.equal(both.numbers.ids.alice, 2);
  assert.equal(both.numbers.ids["~alice"], 5);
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
  const priorCard = { id: "zhang-san", no: 1, gh: 0, lines: [{ h: history[1].oid.slice(0, 10) }] };
  const { cards, numbers } = model({ ...config, exclude: [history[1].authors[0].name] }, repo, history, null, published, [priorCard]);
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

test("builds the landing page, and a page per contributor, from the data", async () => {
  const card = (id, no) => ({ id, no, name: id, login: id, gh: 1, role: "Core Machinist", since: { v: "v0.1.0", t: 0 }, n: 1, c: 1, r: 0, i: 0, q: 0, pic: "", places: [], areas: { core: 1 }, lines: [], acts: [] });
  const data = { generatedAt: "2024-01-01T00:00:00Z", github: "https://github.com/apache/opendal", areas: [], kinds: [], releases: [], totals: {}, cards: [card("a", 1), card("b", 2), card("c", 3)] };
  data.cards[0].lines = [{ s: "bindings/java" }];
  const { index, shared, pages } = contributorsPlugin.routes(data);
  assert.ok(index.people[0].topics.includes("bindings/java"));
  assert.deepEqual(index.people.map((p) => p.id), ["a", "b", "c"]);
  assert.equal(index.people[0].lines, undefined); // the landing page carries no histories
  assert.deepEqual(shared.releases, data.releases);
  assert.deepEqual(pages.map((p) => p.data.card), data.cards);

  // without data there is still a landing page, and nothing else
  const empty = contributorsPlugin.routes(null);
  assert.deepEqual(empty.index.people, []);
  assert.equal(empty.shared, null);
  assert.deepEqual(empty.pages, []);
});

test("supplies the Community directory and registers individual profiles", async (t) => {
  const siteDir = await fs.mkdtemp(path.join(os.tmpdir(), "opendal-contributors-site-"));
  t.after(() => fs.rm(siteDir, { recursive: true, force: true }));
  const plugin = contributorsPlugin({ baseUrl: "/", siteDir });
  const routes = [];
  const modules = new Map();
  const actions = {
    async createData(name, json) {
      modules.set(name, JSON.parse(json));
      return name;
    },
    addRoute: (route) => routes.push(route),
  };

  const previews = path.join(siteDir, ".cache", "contributors", "static", "img", "contributor-cards");
  await plugin.contentLoaded({ content: await plugin.loadContent(), actions });
  assert.deepEqual(await fs.readdir(previews), ["index.jpg"]);
  assert.deepEqual(modules.get("contributors-index.json").people, []);
  assert.deepEqual(routes, []);

  const file = path.join(siteDir, ".cache", "contributors", "contributors.json");
  await fs.mkdir(path.dirname(file), { recursive: true });
  const card = { id: "xuanwo", no: 1, name: "Xuanwo", login: "Xuanwo", gh: 1, role: "Core Machinist", since: { v: "", t: 0 }, n: 0, c: 1, r: 0, i: 0, q: 0, pic: "", places: [], areas: {}, lines: [], acts: [] };
  await fs.writeFile(file, JSON.stringify({ generatedAt: "", github: "", areas: [], kinds: [], releases: [], totals: {}, cards: [card] }));
  routes.length = 0;
  await plugin.contentLoaded({ content: await plugin.loadContent(), actions });
  assert.equal(modules.get("contributors-index.json").people[0].name, "Xuanwo");
  assert.deepEqual(routes.map((r) => r.path), ["/community/contributors/xuanwo"]);
  assert.ok(routes.every((r) => r.exact && r.modules.shared === "contributors-shared.json"));
  const { loadImage } = require("@napi-rs/canvas");
  const image = await loadImage(path.join(previews, "1.jpg"));
  assert.deepEqual([image.width, image.height], [1200, 630]);

  // Removing a profile from the data also withdraws its publicly served image.
  await plugin.contentLoaded({ content: null, actions });
  assert.deepEqual(await fs.readdir(previews), ["index.jpg"]);
});
