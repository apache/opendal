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

// Pictures are served with the site rather than fetched from GitHub by each
// reader: no third-party requests from the page, no cross-origin trouble
// when a card is drawn on a canvas, and saved images always have their
// faces. Downloads are kept between builds and checked again once a week (a
// conditional request: unchanged pictures aren't sent again), so a changed
// picture shows up within a week. `dir` is published as it is, so it holds the pictures of
// the people with a card and nothing else: anyone left out since the last
// build (they asked to be) has theirs removed.

import { createHash } from "node:crypto";
import { existsSync, mkdirSync, readdirSync, readFileSync, rmSync, writeFileSync } from "node:fs";
import { join } from "node:path";

const SIZE = 160; // the card draws its picture at 84 units, so 168px at 2x
const RECHECK = 7 * 86400e3;

export async function avatars(cards, { dir, index: indexFile }) {
  mkdirSync(dir, { recursive: true });
  const index = existsSync(indexFile) ? JSON.parse(readFileSync(indexFile, "utf8")) : {};
  let fetched = 0, failed = 0;

  async function one(c) {
    const src = c.avatar + (c.avatar.includes("?") ? "&" : "?") + `s=${SIZE}`;
    const key = createHash("sha1").update(src).digest("hex").slice(0, 12);
    const had = Object.hasOwn(index, c.id) ? index[c.id] : null; // ids can be any name, "constructor" too
    const have = had && had.key === key && existsSync(join(dir, had.file)) ? had : null;
    if (have && Date.now() - (have.at || 0) < RECHECK) return have.file;
    try {
      const headers = have && have.etag ? { "If-None-Match": have.etag } : {};
      const res = await fetch(src, { redirect: "follow", headers, signal: AbortSignal.timeout(15000) });
      if (have && res.status === 304) {
        have.at = Date.now();
        return have.file;
      }
      if (!res.ok) throw new Error(`HTTP ${res.status}`);
      const buf = Buffer.from(await res.arrayBuffer());
      const file = `${c.id}.${kind(buf)}`;
      writeFileSync(join(dir, file), buf);
      index[c.id] = { key, file, at: Date.now(), etag: res.headers.get("etag") || "" };
      fetched++;
      return file;
    } catch {
      failed++;
      return had && existsSync(join(dir, had.file)) ? had.file : "";
    }
  }

  // a few at a time
  const queue = cards.filter((c) => c.avatar);
  await Promise.all(Array.from({ length: 12 }, async () => {
    for (let c; (c = queue.shift()); ) c.pic = await one(c);
  }));
  for (const c of cards) { if (c.pic === undefined) c.pic = ""; delete c.avatar; }

  const ids = new Set(cards.map((c) => c.id));
  for (const id of Object.keys(index)) if (!ids.has(id)) delete index[id];
  writeFileSync(indexFile, JSON.stringify(index));
  const shown = new Set(cards.map((c) => c.pic).filter(Boolean));
  let removed = 0;
  for (const file of readdirSync(dir)) {
    if (!shown.has(file)) { rmSync(join(dir, file), { force: true, recursive: true }); removed++; }
  }
  return { fetched, failed, removed };
}

function kind(buf) {
  if (buf[0] === 0x89 && buf[1] === 0x50) return "png";
  if (buf[0] === 0xff && buf[1] === 0xd8) return "jpg";
  if (buf.slice(0, 4).toString() === "RIFF") return "webp";
  if (buf.slice(0, 3).toString() === "GIF") return "gif";
  return "img";
}
