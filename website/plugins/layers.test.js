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

const assert = require("node:assert/strict");
const fs = require("node:fs");
const path = require("node:path");
const test = require("node:test");
const { parse } = require("smol-toml");
const layersDocsPlugin = require("./layers-docs-plugin");

test("the catalog covers the facade's layer features and both core layers", () => {
  const manifest = path.resolve(__dirname, "../../rust/opendal/Cargo.toml");
  const { features } = parse(fs.readFileSync(manifest, "utf8"));
  const slugs = Object.keys(features)
    .filter((key) => key.startsWith("layers-"))
    .map((key) => key.slice("layers-".length));
  const { layers } = layersDocsPlugin({ baseUrl: "/" }).loadContent();
  assert.deepEqual(
    layers.map((layer) => layer.slug),
    [...slugs, "capability-override", "simulate"].sort()
  );
});

test("language filters lead to exactly the published layer examples under the site base URL", async () => {
  const plugin = layersDocsPlugin({ baseUrl: "/preview/" });
  const content = plugin.loadContent();
  const routes = new Map();
  await plugin.contentLoaded({
    content,
    actions: {
      createData: (_, json) => JSON.parse(json),
      addRoute({ path, modules }) {
        assert.ok(!routes.has(path), `Duplicate route ${path}`);
        routes.set(path, modules.data);
      },
    },
  });

  const index = routes.get("/preview/layers");
  assert.equal(new Set(index.categories.map(({ id }) => id)).size, index.categories.length);
  assert.deepEqual(
    index.categories.flatMap(({ slugs }) => slugs).sort(),
    index.layers.map(({ slug }) => slug).sort(),
    "Each layer appears in exactly one category"
  );
  for (const { slug, description, note, ...snippets } of content.layers) {
    const page = `/preview/layers/${slug}`;
    const layer = routes.get(page);
    const summary = index.layers.find((entry) => entry.slug === slug);
    assert.ok(snippets.rust);
    assert.deepEqual([...summary.bindings].sort(), Object.keys(snippets).sort());
    assert.deepEqual(summary.bindings, layer.examples.map((e) => e.binding));
    for (const { id } of index.bindings) {
      const route = routes.get(`${page}/${id}`);
      assert.equal(route, snippets[id] ? layer : undefined);
    }
  }

  assert.ok(routes.has("/preview/layers/retry/python"));
  assert.ok(!routes.has("/preview/layers/tracing/python"));
});
