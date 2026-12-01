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

// Card numbers. A number, once published, stays with its contributor.
//
// The numbering is published with the site as
// /community/contributors/numbers.json ({ next, ids: { id: no } }). Each
// build numbers newcomers after the last published table, read back from
// the live site: a build cache may be older than the last deploy (it is
// saved once a day and never updated), so it is only a fallback.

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

const valid = (t) => !!t && Number.isInteger(t.next) && !!t.ids && typeof t.ids === "object"
  && Object.values(t.ids).every((n) => Number.isInteger(n) && n > 0 && n < t.next);

// The table to number from: the one on the live site; before anything is
// published there, the cache's. `strict` is for a deploy: if the site has a
// table that cannot be read, it throws rather than number from an older one.
// Any other build falls back to the cache.
export async function lastNumbers({ url, cached, strict }) {
  const fallback = (why) => {
    if (strict) throw new Error(`${why}; a deploy numbers from the published table`);
    console.warn(`contributors: ${why}; numbering from the cache`);
    return valid(cached) ? cached : null;
  };
  let res;
  try {
    res = await fetch(url, { signal: AbortSignal.timeout(20000), headers: { "User-Agent": "opendal-website" } });
  } catch (e) {
    return fallback(`could not read ${url} (${e.message})`);
  }
  if (res.status === 404) return valid(cached) ? cached : null; // nothing published yet
  if (!res.ok) return fallback(`${url} answered ${res.status}`);
  let table = null;
  try {
    table = await res.json();
  } catch {
    // not JSON: handled below
  }
  return valid(table) ? table : fallback(`${url} is not a numbering table`);
}
