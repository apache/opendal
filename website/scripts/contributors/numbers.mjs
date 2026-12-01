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

import { execFileSync } from "node:child_process";

// Card numbers. A number, once published, stays with its contributor.
// Production reads the latest gh-pages tree: the public site and the daily
// Actions cache can both be behind a successful deployment.

// Someone keeps their number even when something that counts later (a review
// on a pull request merged today, say) puts their first contribution after
// someone numbered since. Newcomers are numbered after everyone numbered
// before, in the order they first showed up. The table keeps people who are
// missing from this build, so they come back with their number, but not
// people who asked to be left out: their logins are not kept, and their
// numbers are not given again.
//
//   ids: everyone in this build, in first-contribution order
//   previous: the last published table, if any
export function number(ids, previous, exclude = []) {
  const out = new Set(exclude.map((x) => x.toLowerCase()));
  const was = Object.entries((previous && previous.ids) || {});
  // a Map, not an object: an id can be any name, "constructor" included
  const kept = new Map(was.filter(([id]) => !out.has(id)));
  let next = Math.max((previous && previous.next) || 1, ...was.map(([, n]) => n + 1));
  for (const id of ids) if (!kept.has(id)) kept.set(id, next++);
  return { next, ids: Object.fromEntries(kept) };
}

// Rebind only ids whose previous owner was identified from their commits.
// If that account already has a number, keep it and retire the old alias.
export function migrate(previous, renamed) {
  if (!previous || !renamed.length) return previous;
  const ids = new Map(Object.entries(previous.ids));
  renamed.sort(([, a], [, b]) => ids.get(a) - ids.get(b));
  for (const [to, from] of renamed) {
    if (!ids.has(from) || to === from) continue;
    if (!ids.has(to)) ids.set(to, ids.get(from));
    ids.delete(from);
  }
  return { next: previous.next, ids: Object.fromEntries(ids) };
}

function valid(t) {
  if (!t || !Number.isInteger(t.next) || !t.ids || typeof t.ids !== "object"
    || !Object.values(t.ids).every((n) => Number.isInteger(n) && n > 0 && n < t.next)) return false;
  if (t.unlinkedCommits === undefined) return true;
  return !!t.unlinkedCommits && typeof t.unlinkedCommits === "object" && !Array.isArray(t.unlinkedCommits)
    && Object.entries(t.unlinkedCommits).every(([id, oids]) => id.startsWith("~") && Object.hasOwn(t.ids, id)
      && Array.isArray(oids) && oids.length > 0 && oids.every((oid) => typeof oid === "string" && /^[0-9a-f]{40}$/.test(oid)));
}

export function publishedNumbers(repo) {
  // LC_ALL=C: git's messages in English whatever the machine's language, for
  // the deploy log and the tests that read them
  const git = (...args) => execFileSync("git", ["-C", repo, ...args], { encoding: "utf8", stdio: ["ignore", "pipe", "pipe"], env: { ...process.env, LC_ALL: "C" } });
  git("fetch", "--quiet", "--no-tags", "--depth=1", "--filter=blob:none", "--refmap=", "origin", "refs/heads/gh-pages");
  const commit = git("rev-parse", "--verify", "FETCH_HEAD^{commit}").trim();
  const path = "community/contributors/numbers.json";
  // An empty tree lookup permits the first deployment. Fetching the branch or
  // reading an existing file can fail independently and must stop the deploy.
  if (!git("ls-tree", "--full-tree", commit, "--", path)) return null;
  const table = JSON.parse(git("show", `${commit}:${path}`));
  if (!valid(table)) throw new Error(`gh-pages:${path} is not a numbering table`);
  return table;
}

export async function previewNumbers({ url, cached }) {
  const fallback = (why) => {
    console.warn(`contributors: ${why}; numbering from the cache`);
    return valid(cached) ? cached : null;
  };
  let res;
  try {
    res = await fetch(url, { signal: AbortSignal.timeout(20000), headers: { "User-Agent": "opendal-website" } });
  } catch (e) {
    return fallback(`could not read ${url} (${e.message})`);
  }
  if (res.status === 404) return valid(cached) ? cached : null;
  if (!res.ok) return fallback(`${url} answered ${res.status}`);
  let table = null;
  try {
    table = await res.json();
  } catch {
    // not JSON: handled below
  }
  return valid(table) ? table : fallback(`${url} is not a numbering table`);
}
