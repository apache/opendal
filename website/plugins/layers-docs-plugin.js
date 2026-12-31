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

// Generates the `/layers` documentation section from `data/layers.json`
// (produced by `just generate docs`). Every layer gets a page with language
// tabs and a language-aware configuration reference, plus deep-linkable URLs
// such as `/layers/retry/python`.

const fs = require("node:fs");
const path = require("node:path");

const layersPath = path.resolve(__dirname, "../data/layers.json");

module.exports = function layersDocsPlugin({ baseUrl }) {
  return {
    name: "opendal-layers-docs",

    getPathsToWatch() {
      return [layersPath];
    },

    loadContent() {
      return JSON.parse(fs.readFileSync(layersPath, "utf8"));
    },

    async contentLoaded({ content, actions }) {
      const { bindings, layers } = content;
      const { createData, addRoute } = actions;
      const root = `${baseUrl}layers`;
      const labels = Object.fromEntries(bindings.map((b) => [b.id, b.label]));
      const summaries = [];

      for (const layer of layers) {
        const ids = layer.examples.map((e) => e.binding);
        summaries.push({
          slug: layer.slug,
          description: layer.description,
          bindings: ids,
          configCount: layer.configs.length,
          deprecated: Boolean(layer.deprecated),
        });
        const data = await createData(
          `layer-${layer.slug}.json`,
          JSON.stringify({ ...layer, labels })
        );
        for (const suffix of ["", ...ids.map((id) => `/${id}`)]) {
          addRoute({
            path: `${root}/${layer.slug}${suffix}`,
            component: "@site/src/components/layers/LayerPage.jsx",
            modules: { data },
            exact: true,
          });
        }
      }

      const data = await createData(
        "layers-index.json",
        JSON.stringify({ bindings, layers: summaries })
      );
      addRoute({
        path: root,
        component: "@site/src/components/layers/LayersIndex.jsx",
        modules: { data },
        exact: true,
      });
    },
  };
};
