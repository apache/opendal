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

// Gather the data for /community/contributors into website/.cache/contributors/
// (read by plugins/contributors-plugin.js):
//
//   GITHUB_TOKEN=... pnpm contributors
//
// It needs a token for the GitHub API ($GITHUB_TOKEN, or a signed-in `gh`),
// and a clone of the repository with its tags. Without a token it rebuilds
// from whatever is already cached, and without that the page says there is
// nothing to show. A failed fetch never fails the build.
//
// OPENDAL_CONTRIBUTORS_STRICT=true is for the deploy of opendal.apache.org:
// it reads card numbers from gh-pages, and stops if it can't read them, if
// there is no contributor data at all, or if making the data fails. A failed
// fetch from GitHub still falls back to the cache.

import { execFileSync } from "node:child_process";
import { existsSync, mkdirSync, readFileSync, writeFileSync } from "node:fs";
import { dirname, join } from "node:path";
import { fileURLToPath } from "node:url";
import config from "./config.mjs";
import { fetchActivity, fetchHistory } from "./github.mjs";
import { model } from "./model.mjs";
import { previewNumbers, publishedNumbers } from "./numbers.mjs";
import { avatars } from "./avatars.mjs";

const WEBSITE = join(dirname(fileURLToPath(import.meta.url)), "..", "..");
const REPO = join(WEBSITE, "..");
const CACHE = join(WEBSITE, ".cache", "contributors");
const files = {
  history: join(CACHE, "history.json"),
  activity: join(CACHE, "activity.json"),
  avatars: join(CACHE, "avatars.json"),
  numbers: join(CACHE, "numbers.json"),
  out: join(CACHE, "contributors.json"),
};
// served with the site (staticDirectories in docusaurus.config.js): the
// pictures as /img/contributors/<file>, and the numbering as
// /community/contributors/numbers.json
const STATIC = join(CACHE, "static");
const PICTURES = join(STATIC, "img", "contributors");
const PUBLISHED = join(STATIC, "community", "contributors", "numbers.json");

function token() {
  if (process.env.GITHUB_TOKEN) return process.env.GITHUB_TOKEN;
  try {
    return execFileSync("gh", ["auth", "token"], { encoding: "utf8", stdio: ["ignore", "pipe", "ignore"] }).trim();
  } catch {
    return "";
  }
}

const read = (file) => (existsSync(file) ? JSON.parse(readFileSync(file, "utf8")) : null);
function write(file, data) {
  mkdirSync(dirname(file), { recursive: true });
  writeFileSync(file, JSON.stringify(data));
}

const strict = process.env.OPENDAL_CONTRIBUTORS_STRICT === "true";
// for a deploy: stop, rather than publish numbers it can't vouch for
function stop(why, error) {
  console.error(`contributors: ${why}; stopping the deploy`);
  if (error) console.error(error);
  process.exit(1);
}
mkdirSync(CACHE, { recursive: true });

const t = token();
if (t) {
  try {
    await fetchHistory({ token: t, file: files.history, config });
    await fetchActivity({ token: t, file: files.activity, config });
  } catch (e) {
    console.warn(`contributors: fetching from GitHub failed (${e.message}); building from the cache`);
  }
} else {
  console.warn("contributors: no GITHUB_TOKEN; building from the cache");
}

const history = read(files.history);
if (!history) {
  if (strict) stop("there is no contributor data");
  console.warn("contributors: nothing cached yet; the page will say there is nothing to show");
  process.exit(0);
}
// the last activity snapshot that a refresh finished (github.mjs)
const activity = read(files.activity);
let numbers = null;
let cachedCards;
try {
  if (strict) {
    numbers = publishedNumbers(REPO);
  } else {
    const cached = read(files.numbers);
    numbers = await previewNumbers({ url: new URL("numbers.json", config.published), cached });
    if (numbers && numbers === cached && !numbers.unlinkedCommits) {
      try {
        const cards = read(files.out)?.cards;
        if (Array.isArray(cards)) cachedCards = cards;
      } catch {
        // A damaged local output leaves its old numbers reserved.
      }
    }
  }
} catch (e) {
  stop(e.message);
}
try {
  const data = model(config, REPO, history.commits, activity && activity.complete ? activity : null, numbers, cachedCards);
  // When the previous published card supplied the link, remember it before
  // replacing that table. Later builds still need it for name opt-outs.
  if (data.linkedAuthors.length) {
    for (const author of data.linkedAuthors) author.wasUnlinked = true;
    write(files.history, history);
  }
  const pics = await avatars(data.cards, { dir: PICTURES, index: files.avatars });
  write(files.numbers, data.numbers);
  write(PUBLISHED, data.numbers);
  writeFileSync(files.out, JSON.stringify({
    generatedAt: new Date().toISOString(),
    github: config.github,
    areas: config.areas.map(({ key, label }) => [key, label]),
    kinds: config.kinds.map(({ key, label }) => [key, label]),
    cards: data.cards,
    releases: data.releases,
    totals: data.totals,
  }));
  const { totals } = data;
  console.log(`contributors: ${totals.people} people, ${totals.commits} commits, ${totals.reviews} reviews, ${totals.issues} issues, ${totals.discussions} discussions, ${totals.releases} releases`
    + `${activity && activity.complete ? "" : " (no reviews, issues or discussions yet)"}; ${pics.fetched} pictures fetched${pics.failed ? `, ${pics.failed} failed` : ""}${pics.removed ? `, ${pics.removed} removed` : ""}`);
} catch (e) {
  if (strict) stop("building the data failed", e);
  // the rest of the site still builds, with the last data that was made
  console.error("contributors: building the data failed; keeping what was there before");
  console.error(e);
}
