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

const fs = require("node:fs");

const layersPath = require.resolve("../data/layers");
const servicesPath = require.resolve("../data/services.json");

module.exports = function layersDocsPlugin({ baseUrl }) {
  return {
    name: "opendal-layers-docs",

    getPathsToWatch() {
      return [layersPath, servicesPath];
    },

    loadContent() {
      delete require.cache[layersPath];
      const layers = require(layersPath);
      const { bindings } = JSON.parse(fs.readFileSync(servicesPath, "utf8"));
      bindings.push({ id: "dotnet", label: ".NET", language: "csharp" });
      return { bindings, layers };
    },

    async contentLoaded({ content, actions }) {
      const { bindings, layers } = content;
      const { createData, addRoute } = actions;
      const root = `${baseUrl}layers`;
      const labels = Object.fromEntries(bindings.map((b) => [b.id, b.label]));
      const summaries = [];

      for (const { slug, description, note, ...snippets } of layers) {
        const name = slug
          .split("-")
          .map((s) => s[0].toUpperCase() + s.slice(1))
          .join("") + "Layer";
        const feature = ["capability-override", "simulate"].includes(slug)
          ? null
          : `layers-${slug}`;
        const examples = bindings
          .filter(({ id }) => snippets[id])
          .map(({ id, language }) => ({
            binding: id,
            language,
            minimal: id === "rust"
              ? `use opendal::layers::${name};\n\n${snippets.rust}`
              : snippets[id],
          }));
        const ids = examples.map((e) => e.binding);
        summaries.push({ slug, name, description, bindings: ids });
        const data = await createData(
          `layer-${slug}.json`,
          JSON.stringify({ slug, name, description, note, feature, examples, labels })
        );
        for (const suffix of ["", ...ids.map((id) => `/${id}`)]) {
          addRoute({
            path: `${root}/${slug}${suffix}`,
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
