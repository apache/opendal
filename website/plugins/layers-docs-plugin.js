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

function layerPage({ slug, description, note, ...snippets }, bindings) {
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
  return { slug, name, description, note, feature, examples };
}

module.exports = function layersDocsPlugin({ baseUrl }) {
  return {
    name: "opendal-layers-docs",

    getPathsToWatch() {
      return [layersPath, servicesPath];
    },

    loadContent() {
      delete require.cache[layersPath];
      const { layers, categories } = require(layersPath);
      const { bindings } = JSON.parse(fs.readFileSync(servicesPath, "utf8"));
      bindings.push({ id: "dotnet", label: ".NET", language: "csharp" });
      return { bindings, layers, categories };
    },

    async contentLoaded({ content, actions }) {
      const { bindings, layers, categories } = content;
      const { createData, addRoute } = actions;
      const root = `${baseUrl}layers`;
      const labels = Object.fromEntries(bindings.map((b) => [b.id, b.label]));
      const summaries = [];

      for (const layer of layers) {
        const page = layerPage(layer, bindings);
        const { slug, description } = page;
        const ids = page.examples.map((e) => e.binding);
        summaries.push({ slug, description, bindings: ids });
        const data = await createData(
          `layer-${slug}.json`,
          JSON.stringify({ ...page, labels })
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
        JSON.stringify({ bindings, categories, layers: summaries })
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

module.exports.layerPage = layerPage;
