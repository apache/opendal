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

// Adds /community/contributors, and a page per contributor at
// /community/contributors/<login>, from the data `pnpm contributors` gathers
// into .cache/contributors/contributors.json (see scripts/contributors/).
// Without that file the landing page is still built, and says so.

const path = require("path");
const fs = require("fs");

// Join path segments under the site's baseUrl, collapsing duplicate slashes.
function joinUrl(parts) {
  const joined = parts.join("/").replace(/\/{2,}/g, "/");
  return joined.startsWith("/") ? joined : `/${joined}`;
}

// What a landing page needs about each person: enough to draw the front of a
// card and to search. No order beyond arrival (the number), never a rank.
function brief(c) {
  return {
    id: c.id, login: c.login, gh: c.gh, name: c.name, no: c.no, role: c.role, since: c.since,
    n: c.n, c: c.c, r: c.r, i: c.i, q: c.q, pic: c.pic,
    places: c.places.slice(0, 3), areas: c.places.length ? undefined : c.areas,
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
    ids: cards.map((c) => c.id),
  };
  const near = (c) => ({ id: c.id, no: c.no, name: c.name });
  const pages = cards.map((card, i) => ({
    id: card.id,
    data: {
      card,
      // the cards either side, by number (arrival, not rank), wrapping round
      near: { prev: near(cards[(i - 1 + cards.length) % cards.length]), next: near(cards[(i + 1) % cards.length]) },
    },
  }));
  return { index: { people: cards.map(brief) }, shared, pages };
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

      // a module's value may not be null, so without data there is none
      const sharedData = shared && (await createData("contributors-shared.json", JSON.stringify(shared)));
      addRoute({
        path: base,
        component: "@site/src/components/contributors/ContributorsIndex.jsx",
        modules: {
          data: await createData("contributors-index.json", JSON.stringify(index)),
          ...(sharedData ? { shared: sharedData } : {}),
        },
        exact: true,
      });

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
