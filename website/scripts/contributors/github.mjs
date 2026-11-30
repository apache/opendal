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
// already seen, so a daily build costs a few requests.

import { existsSync, mkdirSync, readFileSync, writeFileSync } from "node:fs";
import { dirname } from "node:path";

const read = (file, fallback) => (existsSync(file) ? JSON.parse(readFileSync(file, "utf8")) : fallback);
function write(file, data) {
  mkdirSync(dirname(file), { recursive: true });
  writeFileSync(file, JSON.stringify(data));
}

async function graphql(token, query, variables) {
  for (let attempt = 0; attempt < 5; attempt++) {
    const res = await fetch("https://api.github.com/graphql", {
      method: "POST",
      headers: { Authorization: `bearer ${token}`, "Content-Type": "application/json", "User-Agent": "opendal-website" },
      body: JSON.stringify({ query, variables }),
    });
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

const HISTORY = `
query($owner: String!, $name: String!, $cursor: String) {
  repository(owner: $owner, name: $name) {
    defaultBranchRef {
      target {
        ... on Commit {
          history(first: 100, after: $cursor) {
            totalCount
            pageInfo { hasNextPage endCursor }
            nodes {
              oid
              committedDate
              messageHeadline
              authors(first: 10) {
                nodes { name email user { login name avatarUrl } }
              }
            }
          }
        }
      }
    }
  }
}`;

export async function fetchHistory({ token, file, config }) {
  const cache = read(file, { commits: [] });
  const known = new Set(cache.commits.map((c) => c.oid));
  const fresh = [];
  let cursor = null, done = false;
  while (!done) {
    const data = await graphql(token, HISTORY, { owner: config.owner, name: config.repo, cursor });
    const h = data.repository.defaultBranchRef.target.history;
    for (const c of h.nodes) {
      if (known.has(c.oid)) { done = true; break; }
      fresh.push({
        oid: c.oid,
        date: c.committedDate,
        head: c.messageHeadline,
        authors: c.authors.nodes.map((a) => ({
          name: a.name, email: a.email,
          login: a.user?.login || null,
          uname: a.user?.name || null,
          avatar: a.user?.avatarUrl || null,
        })),
      });
    }
    if (!h.pageInfo.hasNextPage) done = true;
    cursor = h.pageInfo.endCursor;
  }
  cache.commits = fresh.concat(cache.commits);
  cache.fetchedAt = new Date().toISOString();
  write(file, cache);
  console.log(`contributors: ${fresh.length} new commits, ${cache.commits.length} in all`);
  return cache.commits;
}

const WHO = "login avatarUrl ... on User { name }";
const who = (a) => ({ login: a.login, name: a.name || null, avatar: a.avatarUrl || null });
const COLLECTIONS = {
  prs: {
    field: "pullRequests(states: MERGED, first: 50, after: $cursor, orderBy: {field: UPDATED_AT, direction: DESC})",
    node: `number title updatedAt mergedAt mergeCommit { oid } author { login }
           latestReviews(first: 10) { nodes { state submittedAt author { ${WHO} } } }`,
    keep: (n) => ({
      title: n.title, merged: n.mergedAt, merge: n.mergeCommit && n.mergeCommit.oid, author: n.author && n.author.login,
      reviews: n.latestReviews.nodes.filter((r) => r.author && r.state !== "PENDING").map((r) => ({ at: r.submittedAt, state: r.state, who: who(r.author) })),
    }),
  },
  issues: {
    field: "issues(first: 100, after: $cursor, orderBy: {field: UPDATED_AT, direction: DESC})",
    node: `number title updatedAt createdAt state stateReason author { ${WHO} } labels(first: 10) { nodes { name } }`,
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

// If the API budget runs low part-way, what was read is kept and the cache
// is marked incomplete; the page leaves activity out until a run finishes.
export async function fetchActivity({ token, file, config }) {
  const cache = read(file, {});
  // only trust the last run's cut-off if that run finished (two days' overlap)
  const since = cache.complete && cache.fetchedAt ? Date.parse(cache.fetchedAt) - 2 * 86400e3 : 0;
  const started = new Date().toISOString();
  let complete = true;
  for (const [key, spec] of Object.entries(COLLECTIONS)) {
    const store = (cache[key] = cache[key] || {});
    const query = `query($owner: String!, $name: String!, $cursor: String) {
      repository(owner: $owner, name: $name) { c: ${spec.field} { pageInfo { hasNextPage endCursor } nodes { ${spec.node} } } }
      rateLimit { remaining }
    }`;
    let cursor = null, seen = 0;
    for (;;) {
      const data = await graphql(token, query, { owner: config.owner, name: config.repo, cursor });
      const page = data.repository.c;
      let older = false;
      for (const n of page.nodes) {
        if (Date.parse(n.updatedAt) < since) { older = true; break; }
        store[n.number] = spec.keep(n);
        seen++;
      }
      if (older || !page.pageInfo.hasNextPage) break;
      if (data.rateLimit.remaining < 30) { complete = false; break; }
      cursor = page.pageInfo.endCursor;
    }
    console.log(`contributors: ${seen} ${key} updated, ${Object.keys(store).length} in all`);
    if (!complete) { console.warn("contributors: the API budget ran low; activity is left out until a run finishes"); break; }
  }
  cache.complete = complete;
  if (complete) cache.fetchedAt = started;
  write(file, cache);
  return cache;
}
