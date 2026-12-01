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

// Read what the contributors page is built from out of GitHub's GraphQL API,
// into JSON files under website/.cache/contributors/:
//
// - history.json: every commit on the default branch, with its authors
//   (co-authors included) resolved to GitHub accounts where GitHub can;
// - activity.json: reviews on merged pull requests, issues, and discussions
//   (who started each, and whose answer was accepted).
//
// Both are incremental: a re-run reads newest first and stops at what it has
// already seen, so a daily build costs a few requests. Once a week both are
// read again in full, so that what changed without touching an entry's
// timestamp still shows up: an issue deleted as spam disappears, and a
// commit whose author has since added its email to GitHub is linked. A
// commit's authors and a pull request's reviews are read to their last page,
// however many there are.

import { existsSync, mkdirSync, readFileSync, writeFileSync } from "node:fs";
import { dirname } from "node:path";

// 2: authors and reviews read in full (version 1 kept the first ten); a
// cache from before is read again from the start
const VERSION = 2;
const FULL_EVERY = 7 * 86400e3;
const due = (fullAt) => !fullAt || Date.now() - Date.parse(fullAt) > FULL_EVERY;

const read = (file, fallback) => (existsSync(file) ? JSON.parse(readFileSync(file, "utf8")) : fallback);
function write(file, data) {
  mkdirSync(dirname(file), { recursive: true });
  writeFileSync(file, JSON.stringify(data));
}

async function graphql(token, query, variables) {
  for (let attempt = 0; attempt < 5; attempt++) {
    let res;
    try {
      res = await fetch("https://api.github.com/graphql", {
        method: "POST",
        headers: { Authorization: `bearer ${token}`, "Content-Type": "application/json", "User-Agent": "opendal-website" },
        body: JSON.stringify({ query, variables }),
      });
    } catch (e) {
      // a dropped connection is worth another try, like a failed response
      console.error("network:", e.message);
      await new Promise((r) => setTimeout(r, 2000 * (attempt + 1)));
      continue;
    }
    if (res.ok) {
      const j = await res.json();
      if (!j.errors) return j.data;
      console.error("graphql errors:", JSON.stringify(j.errors).slice(0, 300));
    } else {
      console.error("http", res.status, (await res.text()).slice(0, 200));
    }
    await new Promise((r) => setTimeout(r, 2000 * (attempt + 1)));
  }
  throw new Error("the GitHub API kept failing");
}

// Every node of a connection nested in another: its first page came with its
// parent, and `next(cursor)` reads the page after `cursor`.
async function all(connection, next) {
  const nodes = [...connection.nodes];
  let page = connection.pageInfo;
  while (page.hasNextPage) {
    const more = await next(page.endCursor);
    nodes.push(...more.nodes);
    page = more.pageInfo;
  }
  return nodes;
}

const PAGE = "pageInfo { hasNextPage endCursor }";
const AUTHOR = "name email user { login name avatarUrl }";
const HISTORY = `
query($owner: String!, $name: String!, $cursor: String) {
  repository(owner: $owner, name: $name) {
    defaultBranchRef {
      target {
        ... on Commit {
          history(first: 100, after: $cursor) {
            ${PAGE}
            nodes { oid committedDate messageHeadline authors(first: 100) { ${PAGE} nodes { ${AUTHOR} } } }
          }
        }
      }
    }
  }
}`;
const AUTHORS = `
query($owner: String!, $name: String!, $oid: GitObjectID!, $cursor: String) {
  repository(owner: $owner, name: $name) {
    object(oid: $oid) { ... on Commit { authors(first: 100, after: $cursor) { ${PAGE} nodes { ${AUTHOR} } } } }
  }
}`;

export async function fetchHistory({ token, file, config }) {
  const cache = read(file, null);
  const full = !cache || cache.version !== VERSION || due(cache.fullAt);
  const kept = full ? [] : cache.commits;
  const known = new Set(kept.map((c) => c.oid));
  const previous = new Map(full ? (cache?.commits || []).map((c) => [c.oid, c.authors]) : []);
  const repo = { owner: config.owner, name: config.repo };
  const fresh = [];
  let cursor = null, done = false;
  while (!done) {
    const data = await graphql(token, HISTORY, { ...repo, cursor });
    const h = data.repository.defaultBranchRef.target.history;
    for (const c of h.nodes) {
      if (known.has(c.oid)) { done = true; break; }
      const authors = await all(c.authors, async (after) =>
        (await graphql(token, AUTHORS, { ...repo, oid: c.oid, cursor: after })).repository.object.authors);
      const oldAuthors = previous.get(c.oid) || [];
      fresh.push({
        oid: c.oid,
        date: c.committedDate,
        head: c.messageHeadline,
        authors: authors.map((a) => ({
          name: a.name, email: a.email,
          login: a.user?.login || null,
          uname: a.user?.name || null,
          avatar: a.user?.avatarUrl || null,
          // Keep opt-out evidence in the history cache when GitHub links the
          // same Git author. An opted-out author has no published card to read.
          ...(a.user?.login && a.email && oldAuthors.some((old) =>
            old.name === a.name && old.email === a.email && (!old.login || old.wasUnlinked))
            ? { wasUnlinked: true } : {}),
        })),
      });
    }
    if (!h.pageInfo.hasNextPage) done = true;
    cursor = h.pageInfo.endCursor;
  }
  const commits = fresh.concat(kept);
  const now = new Date().toISOString();
  write(file, { version: VERSION, fetchedAt: now, fullAt: full ? now : cache.fullAt, commits });
  console.log(`contributors: ${fresh.length} new commits, ${commits.length} in all`);
  return commits;
}

const WHO = "login avatarUrl ... on User { name }";
const who = (a) => ({ login: a.login, name: a.name || null, avatar: a.avatarUrl || null });
const REVIEW = `state submittedAt author { ${WHO} }`;
const REVIEWS = `
query($owner: String!, $name: String!, $number: Int!, $cursor: String) {
  repository(owner: $owner, name: $name) {
    pullRequest(number: $number) { latestReviews(first: 100, after: $cursor) { ${PAGE} nodes { ${REVIEW} } } }
  }
}`;
const COLLECTIONS = {
  prs: {
    field: "pullRequests(states: MERGED, first: 50, after: $cursor, orderBy: {field: UPDATED_AT, direction: DESC})",
    node: `number title updatedAt mergedAt mergeCommit { oid } author { login }
           latestReviews(first: 100) { ${PAGE} nodes { ${REVIEW} } }`,
    async keep(n, ask) {
      const reviews = await all(n.latestReviews, async (after) =>
        (await ask(REVIEWS, { number: n.number, cursor: after })).repository.pullRequest.latestReviews);
      return {
        title: n.title, merged: n.mergedAt, merge: n.mergeCommit && n.mergeCommit.oid, author: n.author && n.author.login,
        reviews: reviews.filter((r) => r.author && r.state !== "PENDING").map((r) => ({ at: r.submittedAt, state: r.state, who: who(r.author) })),
      };
    },
  },
  issues: {
    field: "issues(first: 100, after: $cursor, orderBy: {field: UPDATED_AT, direction: DESC})",
    node: `number title updatedAt createdAt state stateReason author { ${WHO} } labels(first: 100) { nodes { name } }`,
    keep: (n) => ({ title: n.title, at: n.createdAt, state: n.state, reason: n.stateReason, labels: n.labels.nodes.map((l) => l.name.toLowerCase()), who: n.author && who(n.author) }),
  },
  discussions: {
    field: "discussions(first: 100, after: $cursor, orderBy: {field: UPDATED_AT, direction: DESC})",
    node: `number title updatedAt createdAt category { name } author { ${WHO} } answer { createdAt author { ${WHO} } }`,
    keep: (n) => ({
      title: n.title, at: n.createdAt, category: n.category && n.category.name, who: n.author && who(n.author),
      answer: n.answer && n.answer.author ? { at: n.answer.createdAt, who: who(n.answer.author) } : null,
    }),
  },
};

// A refresh reads everything updated since the last one that finished (with
// two days' overlap), into a copy of that snapshot; once a week, or for a
// snapshot from an older version, it reads everything into an empty one. Only a refresh that
// finishes replaces it: if the API budget runs low part-way, the copy is
// dropped, and the page goes on using the last finished snapshot whole,
// rather than a mix in which some of what changed has been applied.
export async function fetchActivity({ token, file, config }) {
  const last = read(file, null);
  const current = !!last && last.version === VERSION && last.complete && !!last.fetchedAt;
  const full = !current || due(last.fullAt);
  const since = full ? 0 : Date.parse(last.fetchedAt) - 2 * 86400e3;
  const next = full ? {} : structuredClone(last);
  const started = new Date().toISOString();
  const repo = { owner: config.owner, name: config.repo };
  const ask = (query, variables) => graphql(token, query, { ...repo, ...variables });
  for (const [key, spec] of Object.entries(COLLECTIONS)) {
    const store = (next[key] = next[key] || {});
    const query = `query($owner: String!, $name: String!, $cursor: String) {
      repository(owner: $owner, name: $name) { c: ${spec.field} { ${PAGE} nodes { ${spec.node} } } }
      rateLimit { remaining }
    }`;
    let cursor = null, seen = 0;
    for (;;) {
      const data = await ask(query, { cursor });
      const page = data.repository.c;
      let older = false;
      for (const n of page.nodes) {
        if (Date.parse(n.updatedAt) < since) { older = true; break; }
        store[n.number] = await spec.keep(n, ask);
        seen++;
      }
      if (older || !page.pageInfo.hasNextPage) break;
      if (data.rateLimit.remaining < 30) {
        console.warn(`contributors: the API budget ran low; keeping the activity of ${last && last.complete ? last.fetchedAt : "no finished refresh (none yet)"}`);
        return last;
      }
      cursor = page.pageInfo.endCursor;
    }
    console.log(`contributors: ${seen} ${key} updated, ${Object.keys(store).length} in all`);
  }
  Object.assign(next, { version: VERSION, complete: true, fetchedAt: started, fullAt: full ? started : last.fullAt });
  write(file, next);
  return next;
}
