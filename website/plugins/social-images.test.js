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
const fs = require("node:fs/promises");
const os = require("node:os");
const path = require("node:path");
const { test } = require("node:test");
const { loadImage } = require("@napi-rs/canvas");
const socialImages = require("./social-images");
const { publicationUrl } = require("../config/publication");

test("local social images use the publication host without moving explicit URLs", () => {
  const url = "https://opendal.apache.org";
  const image = "/img/social/site.png";
  assert.equal(publicationUrl({ url, baseUrl: "/" }, image), url + image);
  for (const baseUrl of ["/opendal/opendal-docs-stable/", "/opendal/opendal-docs-release-v0.60.0/"]) {
    const site = { url, baseUrl };
    const asset = baseUrl + "assets/images/cover-abc.png";
    assert.equal(publicationUrl(site, asset), "https://nightlies.apache.org" + asset);
    assert.equal(publicationUrl(site, url + asset), url + asset);
    assert.equal(publicationUrl(site, "https://example.org/cover.jpg"), "https://example.org/cover.jpg");
  }
});

test("blog cards use resolved metadata and leave custom images to Docusaurus", async (t) => {
  const siteDir = await fs.mkdtemp(path.join(os.tmpdir(), "opendal-social-"));
  t.after(() => fs.rm(siteDir, { recursive: true, force: true }));
  const title = "Release #1: Reading data from multiple object stores through a single interface";
  const post = {
    title,
    authors: [{ name: "Alice" }, { name: "Bob" }],
    date: new Date("2026-11-11T00:00:00Z"),
    frontMatter: {},
    permalink: "/stable/blog/release",
  };
  const blogPosts = [
    { metadata: post },
    { metadata: { ...post, title: "Another release", permalink: "/stable/blog/next/" } },
    { metadata: { permalink: "/stable/blog/custom", frontMatter: { image: "./cover.jpg" } } },
  ];
  const doc = { permalink: "/stable/docs/intro", frontMatter: { image: "/img/intro.jpg" } };
  let images;
  await socialImages({ siteDir }).allContentLoaded({
    allContent: {
      "docusaurus-plugin-content-blog": { default: { blogPosts } },
      "docusaurus-plugin-content-docs": { default: { loadedVersions: [{ docs: [doc] }] } },
      "docusaurus-plugin-content-pages": { default: [] },
    },
    actions: { setGlobalData(data) { images = data; } },
  });
  assert.equal(images["/stable/blog/custom/"], null);
  assert.equal(images["/stable/docs/intro/"], null);
  const release = images["/stable/blog/release/"];
  assert.equal(release.alt, title + " — Alice, Bob — 2026-11-11");
  const paths = ["/img/social/site.png", release.image, images["/stable/blog/next/"].image];
  assert.equal(new Set(paths).size, 3);
  for (const src of paths) {
    const image = await loadImage(path.join(siteDir, ".cache/social", src));
    assert.deepEqual([image.width, image.height], [1200, 630]);
  }
});
