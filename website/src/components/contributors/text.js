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

// Words about a contributor, for the server-rendered parts of the pages.

export const no4 = (n) => String(n).padStart(4, "0");
export const plural = (n, w) => `${n.toLocaleString("en")} ${w}${n === 1 ? "" : "s"}`;
export const month = (t) => new Date(t * 1000).toLocaleString("en", { month: "short", year: "numeric", timeZone: "UTC" });

// What someone did, in words: "Landed 255 commits, reviewed 314 pull
// requests and opened 43 issues; credited in 46 releases since v0.29.0".
export function summary(c) {
  const did = [
    c.c && `landed ${plural(c.c, "commit")}`,
    c.r && `reviewed ${plural(c.r, "pull request")}`,
    c.i && `opened ${plural(c.i, "issue")}`,
    c.q && `took part in ${plural(c.q, "discussion")}`,
  ].filter(Boolean);
  const list = did.length > 1 ? `${did.slice(0, -1).join(", ")} and ${did[did.length - 1]}` : did[0];
  const tail = c.n ? `credited in ${plural(c.n, "release")} since ${c.since.v}` : `since ${month(c.since.t)}`;
  return `${list[0].toUpperCase()}${list.slice(1)}; ${tail}`;
}

// Use the same dated record for the physical card and its link in the archive.
export function firstContribution(card) {
  const entry = [...card.lines, ...card.acts].reduce((first, item) => !first || item.d < first.d ? item : first, null);
  if (!entry) return null;
  const kinds = { review: ["Review", "pull"], issue: ["Issue", "issues"], discussion: ["Discussion", "discussions"], answer: ["Answer", "discussions"] };
  let kind, path, title = entry.t;
  if (entry.h) {
    kind = entry.pr ? "PR" : "Commit";
    path = entry.pr ? "pull/" + entry.pr : "commit/" + entry.h;
    if (entry.ty) {
      const scope = entry.s ? "(" + entry.s + ")" : "";
      title = entry.ty + scope + (entry.b ? "!" : "") + ": " + entry.t;
    }
  } else {
    const [label, route] = kinds[entry.k];
    kind = label;
    path = route + "/" + entry.n;
  }
  const number = entry.pr || entry.n;
  return { title, path, reference: kind + " " + (number ? "#" + number : entry.h), date: entry.d, version: entry.v === "next" ? "" : entry.v };
}

export function cardText(c, first) {
  const front = c.name + ", contributor No. " + no4(c.no) + ", " + c.role + ". Joined " + month(c.since.t) + ".";
  const mark = first ? " First mark, " + first.reference + ". " + first.title + "." : "";
  const places = c.places.map(([name]) => name).join(", ");
  return front + mark + (places ? " Shaped " + places + "." : "") + " One Layer, All Storage.";
}
