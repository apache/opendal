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

// From the repository and what GitHub knows (github.mjs) to the
// contributors: who they are, in what order they arrived, what they landed
// and in which releases. Project specifics (which tags are releases, how a
// scope maps to an area, what the titles are) come from config.mjs.
//
// `numbers` is the numbering the page was last published with; everyone in
// it keeps their number (numbers.mjs).

import { execFileSync } from "node:child_process";
import { createHash } from "node:crypto";
import { migrate, number } from "./numbers.mjs";

export function model(P, repo, history, activity, numbers) {
  const git = (...args) => execFileSync("git", ["-C", repo, ...args], { encoding: "utf8", maxBuffer: 1 << 28 });

  // ---------------------------------------------------------------- releases
  // A commit is credited to the first release, in version order, that
  // contains it.
  const tagDate = new Map(
    git("for-each-ref", "--format=%(refname:short) %(creatordate:unix)", "refs/tags")
      .trim().split("\n").filter(Boolean).map((l) => { const [t, d] = l.split(" "); return [t, Number(d)]; })
  );
  const tags = releaseTags(tagDate, P.releaseTag);
  const releaseOf = new Map();
  for (const t of tags) for (const sha of git("rev-list", t).split("\n")) if (sha && !releaseOf.has(sha)) releaseOf.set(sha, t);
  const relIndex = new Map(tags.map((t, i) => [t, i]));
  const order = new Map(git("rev-list", "--reverse", "HEAD").trim().split("\n").map((s, i) => [s, i]));
  // GitHub cuts long headlines short; git has them whole
  const subject = new Map(git("log", "--format=%H%x00%s", "HEAD").split("\n").filter(Boolean).map((l) => l.split("\0")));
  const commits = history.filter((c) => order.has(c.oid));

  // -------------------------------------------------------------- identities
  // GitHub ties most authors to an account. For the rest: a noreply address
  // names its account; a name only one account also commits under is that
  // account's; anyone else is kept, by name, without an account. Their card
  // ids start with "~", which no GitHub login can, so the two never meet;
  // `legacy` is the id they had before that (a bare slug).
  const norm = (s) => s.toLowerCase().replace(/[^\p{L}\p{N}]+/gu, "");
  const slug = (s) => s.toLowerCase().normalize("NFKD").replace(/[^\p{L}\p{N}]+/gu, "-").replace(/^-|-$/g, "");
  const known = new Map();
  for (const c of commits) for (const a of c.authors) {
    if (!a.login || P.bots.test(a.login)) continue;
    for (const k of [a.login, a.name, a.uname]) if (k) {
      const key = norm(k);
      if (!known.has(key)) known.set(key, new Set());
      known.get(key).add(a.login);
    }
  }
  function who(a) {
    if (a.login) return P.bots.test(a.login) ? null : { login: a.login, linked: true };
    if (!a.name || P.bots.test(a.name) || P.junkName.test(a.name.trim()) || P.junkEmail.test(a.email || "")) return null;
    const noreply = (a.email || "").match(/^(?:\d+\+)?([^@]+)@users\.noreply\.github\.com$/i);
    if (noreply) return { login: noreply[1], linked: true };
    const same = known.get(norm(a.name));
    if (same && same.size === 1) return { login: [...same][0], linked: true };
    const was = a.name.includes("@") ? a.name.split("@")[0] : a.name.trim(); // how the id was made before
    const name = was.trim() || a.name.trim();
    // a name with no letters or digits in it still needs an id of its own
    const base = slug(name) || createHash("sha1").update(name).digest("hex").slice(0, 10);
    return { login: name, id: `~${base}`, legacy: slug(was), linked: false };
  }

  // ------------------------------------------------------------------ people
  // Everyone is ordered by their first contribution of any kind: a commit, a
  // review, an issue, a discussion. Ties go to commit order, then to the
  // order of authors on the commit.
  const people = new Map();
  const person = (id, login, linked) => {
    let p = people.get(id);
    if (!p) people.set(id, (p = { id, login, linked, name: null, names: new Map(), avatar: null, first: [Infinity, Infinity, 0], commits: [], acts: [] }));
    return p;
  };
  // An account's name and picture, from the newest thing that carries them:
  // caches are filled over time, so older entries hold older profiles.
  const profile = (p, t, name, avatar) => {
    if (name && !(t < p.nameAt)) Object.assign(p, { name, nameAt: t });
    if (avatar && !(t < p.avatarAt)) Object.assign(p, { avatar, avatarAt: t });
  };
  const before = (x, y) => x[0] - y[0] || x[1] - y[1] || x[2] - y[2];
  for (const c of commits) {
    const msg = parse(subject.get(c.oid) || c.head);
    const o = order.get(c.oid);
    const when = Math.floor(Date.parse(c.date) / 1000);
    const seen = new Set();
    c.authors.forEach((a, pos) => {
      const r = who(a);
      if (!r) return;
      const id = r.id || r.login.toLowerCase();
      if (seen.has(id)) return;
      seen.add(id);
      const p = person(id, r.login, r.linked);
      if (r.legacy !== undefined) p.legacy = r.legacy;
      if (r.linked && !p.linked) Object.assign(p, { linked: true, login: r.login });
      if (r.linked) profile(p, when, a.uname, a.avatar);
      if (a.name) p.names.set(a.name, (p.names.get(a.name) || 0) + 1);
      if (before([when, o, pos], p.first) < 0) p.first = [when, o, pos];
      p.commits.push({ o, oid: c.oid, when, rel: releaseOf.get(c.oid) || null, ...msg, area: P.area(msg.type, msg.scope, msg.subject) });
    });
  }

  // Contributions that are not commits: reviews on merged pull requests
  // (credited to the release that shipped the change; comment-only reviews
  // count, once per reviewer), issues (not duplicates, invalid or spam),
  // discussions started, and accepted answers to someone else's discussion.
  if (activity) {
    // issues transferred in from another repository keep their old dates;
    // nothing counts as earlier than the repository's first commit
    const start = Math.min(...commits.map((c) => Math.floor(Date.parse(c.date) / 1000)));
    const at = (s) => Math.max(start, Math.floor(Date.parse(s) / 1000));
    const add = (a, act) => {
      if (!a || !a.login || P.bots.test(a.login)) return;
      const p = person(a.login.toLowerCase(), a.login, true);
      if (!p.linked) Object.assign(p, { linked: true, login: a.login });
      profile(p, act.d, a.name, a.avatar);
      p.acts.push(act);
      if (before([act.d, Infinity, 0], p.first) < 0) p.first = [act.d, Infinity, 0];
    };
    for (const [n, pr] of Object.entries(activity.prs || {})) {
      const v = pr.merge ? releaseOf.get(pr.merge) || (order.has(pr.merge) ? "next" : "") : "";
      for (const r of pr.reviews) if (r.who.login !== pr.author) add(r.who, { k: "review", n: +n, t: pr.title, d: at(r.at || pr.merged), v });
    }
    for (const [n, is] of Object.entries(activity.issues || {})) {
      if (is.reason === "DUPLICATE" || is.labels.some((l) => /^(invalid|spam|duplicate)$/.test(l))) continue;
      add(is.who, { k: "issue", n: +n, t: is.title, d: at(is.at) });
    }
    for (const [n, d] of Object.entries(activity.discussions || {})) {
      add(d.who, { k: "discussion", n: +n, t: d.title, d: at(d.at) });
      if (d.answer && (!d.who || d.answer.who.login !== d.who.login)) add(d.answer.who, { k: "answer", n: +n, t: d.title, d: at(d.answer.at) });
    }
  }

  // People who asked to be left out are left out before anyone is numbered,
  // and every id they went by leaves the numbering with them.
  const everyone = [...people.values()];
  const arrivals = keep(everyone, P.exclude).sort((a, b) => before(a.first, b.first));
  const stays = new Set(arrivals);
  const gone = everyone.filter((p) => !stays.has(p)).flatMap((p) => [p.id, p.legacy]).filter(Boolean);
  // people without an account keep the number they had under a bare slug
  const present = new Set(arrivals.map((p) => p.id));
  const renamed = arrivals.filter((p) => p.legacy).map((p) => [p.id, p.legacy]);
  const numbered = number(arrivals.map((p) => p.id), migrate(numbers, renamed, present), [...(P.exclude || []), ...gone]);
  const cards = arrivals
    .map((p) => {
      p.commits.sort((a, b) => b.o - a.o);
      p.acts.sort((a, b) => b.d - a.d || b.n - a.n);
      const rels = [...new Set(p.commits.map((c) => c.rel).filter(Boolean))].sort(byVersion);
      const areas = {}, places = new Map(), kinds = { review: 0, issue: 0, discussion: 0 };
      for (const c of p.commits) {
        areas[c.area] = (areas[c.area] || 0) + 1;
        const pl = P.place(c.scope);
        if (pl) places.set(pl, (places.get(pl) || 0) + 1);
      }
      for (const a of p.acts) kinds[a.k === "answer" ? "discussion" : a.k]++;
      const t = title(P, areas, kinds);
      const oldest = p.commits[p.commits.length - 1];
      const usual = [...p.names.entries()].sort((a, b) => b[1] - a[1])[0];
      return {
        id: p.id,
        login: p.login,
        gh: p.linked ? 1 : 0,
        name: (p.name || (usual && usual[0]) || p.login).trim() || p.login,
        no: numbered.ids[p.id],
        avatar: p.avatar || (p.linked ? `https://avatars.githubusercontent.com/${encodeURIComponent(p.login)}` : ""),
        role: t.title,
        rk: t.key,
        n: rels.length,
        c: p.commits.length,
        r: kinds.review,
        i: kinds.issue,
        q: kinds.discussion,
        // since their first contribution; v is the release of their first commit
        since: { v: oldest ? oldest.rel || "next" : "", t: p.first[0] },
        last: Math.max(p.commits.length ? p.commits[0].when : 0, p.acts.length ? p.acts[0].d : 0),
        rel: rels.map((r) => relIndex.get(r)),
        areas,
        places: [...places.entries()].sort((a, b) => b[1] - a[1]).slice(0, 6),
        lines: p.commits.map((c) => ({
          v: c.rel || "next", s: c.scope || "", ty: c.type || "", t: c.subject, pr: c.pr,
          k: c.area, b: c.breaking ? 1 : 0, h: c.oid.slice(0, 10), d: c.when,
        })),
        acts: p.acts.map((a) => ({ k: a.k, n: a.n, t: a.t, d: a.d, v: a.v || "" })),
      };
    });

  cards.sort((a, b) => a.no - b.no);
  const releases = tags.map((t) => ({ v: t, t: tagDate.get(t) }));
  const sum = (k) => cards.reduce((s, c) => s + c[k], 0);
  const totals = {
    people: cards.length,
    commits: commits.length,
    reviews: sum("r"),
    issues: sum("i"),
    discussions: sum("q"),
    releases: tags.length,
    first: tags.length ? tagDate.get(tags[0]) : 0,
    lastAt: Math.max(0, ...cards.map((c) => c.last)),
  };
  return { cards, releases, totals, numbers: numbered };
}

// "v0.10.2" -> [0, 10, 2]
const version = (t) => t.match(/\d+/g).map(Number);
export function byVersion(a, b) {
  const x = version(a), y = version(b);
  for (let i = 0; i < Math.max(x.length, y.length); i++) if ((x[i] || 0) !== (y[i] || 0)) return (x[i] || 0) - (y[i] || 0);
  return 0;
}

// The release tags, in version order. A tag cut more than three days after
// the version that follows it is not a release of this line; left in, it
// would swallow every commit in between.
export function releaseTags(tagDate, pattern) {
  return [...tagDate.keys()].filter((t) => pattern.test(t)).sort(byVersion)
    .filter((t, i, all) => i === all.length - 1 || tagDate.get(t) <= tagDate.get(all[i + 1]) + 3 * 86400);
}

// A title from what someone did, never a rank: where their changes landed,
// or, when their other contributions outweigh their code three to one, what
// those mostly were.
export function title(P, areas, kinds) {
  const code = Object.values(areas).reduce((a, b) => a + b, 0);
  const other = Object.entries(kinds).filter(([, v]) => v).sort((a, b) => b[1] - a[1]);
  const all = code + other.reduce((sum, [, v]) => sum + v, 0);
  if (!code || all - code >= 3 * code) return { key: other[0][0], title: P.kinds.find((x) => x.key === other[0][0]).role };
  const ranked = Object.entries(areas).sort((a, b) => b[1] - a[1]);
  const broad = ranked.filter(([, v]) => v / code >= 0.08).length;
  const polymath = code >= 20 && ranked[0][1] / code < 0.4 && broad >= 4;
  const key = polymath ? "polymath" : ranked[0][0];
  return { key, title: polymath ? P.polymath : P.areas.find((x) => x.key === key).role };
}

// Everyone not on the exclude list: GitHub logins, or, for people without an
// account, their card id ("~zhang-san"), its old form ("zhang-san"), or their
// name.
export function keep(cards, exclude = []) {
  const out = new Set(exclude.map((x) => x.toLowerCase()));
  return cards.filter((c) => !out.has(c.id) && !out.has(c.login.toLowerCase()) && !(c.legacy && out.has(c.legacy)));
}

// A conventional-commit headline: "type(scope)!: subject (#123)".
export function parse(head) {
  let h = head.trim(), pr = null;
  const p = h.match(/\s*\(#(\d+)\)\s*$/);
  if (p) { pr = Number(p[1]); h = h.slice(0, p.index); }
  const m = h.match(/^([A-Za-z]+)(?:\(([^)]*)\))?(!)?:\s*(.*)$/);
  if (!m) return { type: null, scope: null, subject: h, pr, breaking: false };
  return { type: m[1], scope: m[2] ? m[2].trim() : null, subject: m[4], pr, breaking: !!m[3] };
}
