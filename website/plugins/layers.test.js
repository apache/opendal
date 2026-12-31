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

test("the catalog covers the facade's layer features and core layer", () => {
  const manifest = path.resolve(__dirname, "../../rust/opendal/Cargo.toml");
  const { features } = parse(fs.readFileSync(manifest, "utf8"));
  const slugs = Object.keys(features)
    .filter((key) => key.startsWith("layers-"))
    .map((key) => key.slice("layers-".length));
  const { layers } = layersDocsPlugin({ baseUrl: "/" }).loadContent();
  assert.deepEqual(
    layers.map((layer) => layer.slug),
    [...slugs, "capability-override"].sort()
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
  for (const entry of content.layers) {
    const page = `/preview/layers/${entry.slug}`;
    const layer = routes.get(page);
    const summary = index.layers.find((item) => item.slug === entry.slug);
    const bindingIds = entry.examples.map((e) => e.binding);
    assert.equal(bindingIds[0], "rust");
    assert.deepEqual(summary.bindings, bindingIds);
    assert.deepEqual(
      summary.bindings,
      layer.examples.map((e) => e.binding)
    );
    for (const { id } of index.bindings) {
      const route = routes.get(`${page}/${id}`);
      assert.equal(route, bindingIds.includes(id) ? layer : undefined);
    }
  }

  assert.ok(routes.has("/preview/layers/retry/python"));
  assert.ok(!routes.has("/preview/layers/tracing/python"));
});

test("layers.json provides per-language configuration projections for multi-binding layers", () => {
  const { layers } = layersDocsPlugin({ baseUrl: "/" }).loadContent();
  const retry = layers.find((layer) => layer.slug === "retry");
  assert.ok(retry);
  assert.equal(retry.registry_name, "retry");
  assert.ok(retry.configs.some((c) => c.name === "min_delay" && c.type === "duration"));

  const python = retry.examples.find((e) => e.binding === "python");
  assert.equal(python.configs.min_delay.name, "min_delay");
  assert.equal(python.configs.min_delay.unit, "seconds");

  const nodejs = retry.examples.find((e) => e.binding === "nodejs");
  assert.equal(nodejs.configs.min_delay.name, "minDelay");
  assert.equal(nodejs.configs.min_delay.unit, "ms");

  const dotnet = retry.examples.find((e) => e.binding === "dotnet");
  assert.equal(dotnet.configs.min_delay.name, "MinDelay");
  assert.equal(dotnet.configs.min_delay.type, "TimeSpan");

  const timeout = layers.find((layer) => layer.slug === "timeout");
  for (const binding of ["go", "cpp", "ruby"]) {
    const { configs } = timeout.examples.find((e) => e.binding === binding);
    for (const key of ["timeout", "io_timeout"]) {
      assert.equal(configs[key].required, true);
      assert.equal(configs[key].default, undefined);
    }
  }
  for (const binding of ["go", "cpp"]) {
    const { configs, full } = retry.examples.find((e) => e.binding === binding);
    assert.match(configs.max_times.comments, /positive/);
    assert.doesNotMatch(full, /Zero disables retries/);
  }
});

test("hedge examples disable operations that are enabled by default", () => {
  const { layers } = layersDocsPlugin({ baseUrl: "/" }).loadContent();
  const hedge = layers.find((layer) => layer.slug === "hedge");
  const java = hedge.examples.find((e) => e.binding === "java");
  assert.ok(java.full.includes(".hedgeStat(false)"));
  assert.ok(java.full.includes(".hedgeRead(false)"));
  for (const option of ["hedge_stat", "hedge_read"]) {
    assert.equal(hedge.configs.find((c) => c.name === option).default, "true");
    for (const { registry } of hedge.examples) {
      assert.ok(registry.split("\n").some((line) => line.includes(option) && line.includes('"false"')));
    }
  }
});
