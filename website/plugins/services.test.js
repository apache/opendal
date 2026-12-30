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
const test = require("node:test");
const { services } = require("../data/services.json");
const { categories, builtins } = require("../data/service-catalog");
const servicesDocsPlugin = require("./services-docs-plugin");

test("the catalog covers exactly the generated services in known categories", () => {
  assert.deepEqual(Object.keys(builtins).sort(), services.map((s) => s.scheme).sort());
  for (const [scheme, { category, title }] of Object.entries(builtins)) {
    assert.ok(Object.hasOwn(categories, category), scheme);
    assert.ok(title.trim(), scheme);
  }
});

test("the directory lists community services alongside built-ins with independent routes", async () => {
  const plugin = servicesDocsPlugin({ baseUrl: "/opendal/" });
  const files = new Map();
  const routes = new Map();
  await plugin.contentLoaded({
    content: await plugin.loadContent(),
    actions: {
      createData: async (name, data) => {
        files.set(name, JSON.parse(data));
        return name;
      },
      addRoute: ({ path, modules }) => {
        assert.ok(!routes.has(path), path);
        routes.set(path, files.get(modules.data));
      },
    },
  });

  const index = routes.get("/opendal/services");
  assert.equal(Object.keys(index.categories)[0], "object");
  assert.equal(index.capabilityServiceCount, routes.get("/opendal/services/capabilities").services.length);
  const builtin = index.services.filter((s) => s.source === "builtin");
  assert.deepEqual(builtin.map((s) => s.scheme).sort(), services.map((s) => s.scheme).sort());
  assert.equal(routes.get("/opendal/services/s3/python").service.scheme, "s3");

  const card = index.services.find((s) => s.scheme === "aistore");
  assert.equal(card.source, "community");
  assert.equal(card.category, "object");
  assert.equal(card.maintainer, "opendal-contrib");
  assert.equal(card.quickstart, undefined);
  const { entry } = routes.get("/opendal/services/aistore");
  assert.equal(entry.package.coordinate, "opendal-service-aistore");
  assert.ok(entry.quickstart.length > 0);
});
