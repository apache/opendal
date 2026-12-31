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
const os = require("node:os");
const path = require("node:path");
const test = require("node:test");
const ecosystemDocsPlugin = require("./ecosystem-docs-plugin");
const { loadEcosystem } = ecosystemDocsPlugin;

function validEntry() {
  return {
    name: "example-integration",
    title: "Example integration",
    kind: "integration",
    language: "rust",
    maintainer: "example-org",
    status: "community",
    summary: "Connects OpenDAL to an example framework.",
    verifiedVersion: "1.2.0",
    compatibleOpendal: "opendal 0.60",
    package: {
      ecosystem: "crates.io",
      coordinate: "example-integration",
      version: "1.2.0",
      published: true,
    },
    links: {
      repo: "https://github.com/example-org/example-integration",
      readme: "https://github.com/example-org/example-integration/blob/main/README.md",
      registry: "https://crates.io/crates/example-integration",
      files: [
        {
          label: "src/lib.rs",
          url: "https://github.com/example-org/example-integration/blob/main/src/lib.rs",
        },
      ],
    },
    installation: [
      "Add the crate with `cargo`.",
      { language: "toml", title: "Cargo.toml", code: '[dependencies]\nexample-integration = "1.2"' },
    ],
    quickstart: [
      { language: "rust", code: "let op = opendal::Operator::new(opendal::services::Memory::default())?;" },
    ],
  };
}

// Writes one project module (plus a README the loader must skip) to a fresh
// directory and returns the directory.
function withEntry(t, name, entry) {
  const dir = fs.mkdtempSync(path.join(os.tmpdir(), "opendal-ecosystem-"));
  t.after(() => fs.rmSync(dir, { recursive: true, force: true }));
  fs.writeFileSync(path.join(dir, `${name}.js`), `module.exports = ${JSON.stringify(entry)};\n`);
  fs.writeFileSync(path.join(dir, "README.md"), "# Not a project\n");
  return dir;
}

test("every shipped ecosystem entry passes validation", () => {
  const entries = loadEcosystem();
  assert.ok(entries.length > 0);
  for (const entry of entries) {
    assert.equal(entry.slug, entry.name);
  }
});

test("a valid entry loads with its slug", (t) => {
  const [entry] = loadEcosystem(withEntry(t, "example-integration", validEntry()));
  assert.equal(entry.slug, "example-integration");
  assert.deepEqual(entry.installation, validEntry().installation);
});

test("invalid entries fail with the offending field", (t) => {
  const change = (edit) => {
    const entry = validEntry();
    edit(entry);
    return entry;
  };
  const longQuickstart = Array.from({ length: 16 }, (_, i) => `let v${i} = ${i};`).join("\n");
  const cases = [
    ["name must match the file", "other-name", validEntry(), /`name` must equal the file name/],
    [
      "unpublished packages are rejected",
      "example-integration",
      change((e) => {
        e.package.published = false;
      }),
      /`package\.published` must be true/,
    ],
    [
      "unreleased verifiedVersion is rejected",
      "example-integration",
      change((e) => {
        e.verifiedVersion = "unreleased";
      }),
      /`verifiedVersion` must be a published release version/,
    ],
    [
      "published packages need a registry link",
      "example-integration",
      change((e) => {
        delete e.links.registry;
      }),
      /`links.registry` must be an https:\/\/ URL/,
    ],
    [
      "storage services belong in the services directory",
      "example-integration",
      change((e) => {
        e.kind = "service";
      }),
      /`kind` must be one of integration, extension, tool/,
    ],
    [
      "quickstart is limited to 15 non-blank lines",
      "example-integration",
      change((e) => {
        e.quickstart = [{ language: "rust", code: longQuickstart }];
      }),
      /`quickstart` has 16 non-blank code lines/,
    ],
    [
      "installation needs a code block",
      "example-integration",
      change((e) => {
        e.installation = ["Prose only."];
      }),
      /`installation` must contain a code block/,
    ],
    [
      "code blocks need a language",
      "example-integration",
      change((e) => {
        delete e.quickstart[0].language;
      }),
      /`quickstart\[0\]` must be a paragraph string or \{ language, code \}/,
    ],
  ];
  for (const [label, name, entry, message] of cases) {
    assert.throws(() => loadEcosystem(withEntry(t, name, entry)), message, label);
  }
});

test("the plugin registers ecosystem routes under baseUrl and slim global data", async () => {
  const routes = [];
  let globalData;
  const plugin = ecosystemDocsPlugin({ baseUrl: "/opendal/" });
  const entries = await plugin.loadContent();
  await plugin.contentLoaded({
    content: entries,
    actions: {
      addRoute: (route) => routes.push(route.path),
      createData: async (name) => name,
      setGlobalData: (data) => {
        globalData = data;
      },
    },
  });

  assert.deepEqual(routes, [
    "/opendal/ecosystem",
    ...entries.map((entry) => `/opendal/ecosystem/${entry.slug}`),
  ]);
  assert.deepEqual(
    globalData.entries.map((entry) => entry.slug),
    entries.map((entry) => entry.slug),
  );
  for (const card of globalData.entries) {
    assert.equal(card.quickstart, undefined, card.slug);
    assert.equal(card.links, undefined, card.slug);
  }
});
