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

// Supplies the Community directory and adds a page per contributor at
// /community/contributors/<login>, from the data `pnpm contributors` gathers
// into .cache/contributors/contributors.json (see scripts/contributors/).
// Without that file the landing page is still built, and says so.

const path = require("path");
const fs = require("fs");
const writeShareImages = require("./contributor-share-images");

// Join path segments under the site's baseUrl, collapsing duplicate slashes.
function joinUrl(parts) {
  const joined = parts.join("/").replace(/\/{2,}/g, "/");
  return joined.startsWith("/") ? joined : `/${joined}`;
}

// Match text.js firstContribution() so directory 3D card backs show the exact same First mark.
function firstMark(lines = [], acts = []) {
  const entry = [...lines, ...acts].reduce((first, item) => (!first || item.d < first.d ? item : first), null);
  if (!entry) return null;
  const kinds = { review: "Review", issue: "Issue", discussion: "Discussion", answer: "Answer" };
  let kind;
  let title = entry.t;
  if (entry.h) {
    kind = entry.pr ? "PR" : "Commit";
    if (entry.ty) {
      const scope = entry.s ? `(${entry.s})` : "";
      title = `${entry.ty}${scope}${entry.b ? "!" : ""}: ${entry.t}`;
    }
  } else {
    kind = kinds[entry.k] || "Activity";
  }
  const number = entry.pr || entry.n;
  return {
    title,
    reference: `${kind} ${number ? "#" + number : entry.h}`,
    date: entry.d,
    version: entry.v === "next" ? "" : entry.v,
  };
}

// Search every commit scope, including work outside the highlights on a card.
function brief({ id, login, gh, name, no, role, rk, rel, pic, places, areas, since, n, c, r, i, q, lines, acts }) {
  const topics = new Set(places.map(([place]) => place));
  for (const line of lines) {
    if (line.s) topics.add(line.s);
  }
  return {
    id, login, gh, name, no, role, rk, rel, pic, since, n, c, r, i, q,
    places: places.slice(0, 6), areas: places.length ? undefined : areas, topics: [...topics],
    first: firstMark(lines, acts),
  };
}

// The routes, from the data file's contents (null when there is none).
function routes(data) {
  if (!data) return { index: { people: [] }, shared: null, pages: [] };
  const { cards } = data;
  const shared = {
    generatedAt: data.generatedAt,
    github: data.github,
    areas: data.areas,
    kinds: data.kinds,
    releases: data.releases,
    totals: data.totals,
  };
  const pages = cards.map((card) => ({ id: card.id, data: { card } }));
  const releaseSpan = data.releases.length
    ? [data.releases[0], data.releases[data.releases.length - 1]]
    : [];
  return { index: { people: cards.map(brief), releaseCount: data.releases.length, releaseSpan, totals: data.totals, generatedAt: data.generatedAt }, shared, pages };
}

module.exports = function contributorsPlugin(context) {
  const { baseUrl, siteDir } = context;
  const file = path.join(siteDir, ".cache", "contributors", "contributors.json");

  return {
    name: "opendal-contributors",

    getPathsToWatch() {
      return [file];
    },

    async loadContent() {
      return fs.existsSync(file) ? JSON.parse(fs.readFileSync(file, "utf8")) : null;
    },

    async contentLoaded({ content, actions }) {
      const { createData, addRoute } = actions;
      const base = joinUrl([baseUrl, "community", "contributors"]);
      const { index, shared, pages } = routes(content);
      await writeShareImages(path.join(path.dirname(file), "static"), content?.cards ?? [], content?.releases.length ?? 0);

      // The Community document imports this even in builds without a cache.
      await createData("contributors-index.json", JSON.stringify(index));
      if (!shared) return;
      const sharedData = await createData("contributors-shared.json", JSON.stringify(shared));

      for (const page of pages) {
        addRoute({
          path: joinUrl([base, page.id]),
          component: "@site/src/components/contributors/ContributorPage.jsx",
          modules: {
            data: await createData(`contributor-${page.id}.json`, JSON.stringify(page.data)),
            shared: sharedData,
          },
          exact: true,
        });
      }
    },
  };
};

module.exports.routes = routes;
