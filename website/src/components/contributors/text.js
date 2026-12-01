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

// The card is drawn on a canvas; this is what it shows, in words.
export function cardText(c) {
  const places = c.places.map((p) => p[0]);
  const latest = c.lines[0];
  return `Front: ${c.name}, contributor No. ${no4(c.no)}, ${c.role}. ${summary(c)}.`
    + (places.length && latest ? ` Back: shaped ${places.join(", ")}; latest change: ${latest.s ? `${latest.s}: ` : ""}${latest.t}.` : "");
}
