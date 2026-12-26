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

const test = require("node:test");
const assert = require("node:assert/strict");
const { buildBlogTagsIndex } = require("./blog-tags-index");
const rehypeBlogFigure = require("./rehype-blog-figure");

test("buildBlogTagsIndex orders canonical tags and excludes unlisted or empty tags", () => {
  const index = buildBlogTagsIndex({
    blogPosts: [
      { id: "p1", metadata: { unlisted: false } },
      { id: "p2", metadata: { unlisted: false } },
      { id: "p3", metadata: { unlisted: true } },
    ],
    blogTags: {
      announcement: {
        label: "Announcement",
        permalink: "/blog/tags/announcement",
        description: "News",
        items: ["p2"],
      },
      "use-case": {
        label: "Use Case",
        permalink: "/blog/tags/use-case",
        description: "Stories",
        items: ["p1", "p3"],
      },
      empty: {
        label: "Empty",
        permalink: "/blog/tags/empty",
        items: ["p3"],
      },
    },
  });

  assert.equal(index.totalPosts, 2);
  assert.deepEqual(
    index.tags.map((t) => [t.slug, t.count]),
    [
      ["use-case", 1],
      ["announcement", 1],
    ],
  );
});

test("rehypeBlogFigure wraps standalone images into numbered figures and leaves mixed paragraphs intact", () => {
  const tree = {
    type: "root",
    children: [
      {
        type: "element",
        tagName: "p",
        properties: {},
        children: [
          {
            type: "element",
            tagName: "img",
            properties: { src: "/img/a.png", alt: "Architecture overview" },
            children: [],
          },
        ],
      },
      {
        type: "element",
        tagName: "p",
        properties: {},
        children: [
          { type: "text", value: "Inline text " },
          {
            type: "element",
            tagName: "img",
            properties: { src: "/img/inline.png", alt: "Icon" },
            children: [],
          },
        ],
      },
      {
        type: "element",
        tagName: "p",
        properties: {},
        children: [
          {
            type: "mdxJsxFlowElement",
            name: "img",
            attributes: [
              { type: "mdxJsxAttribute", name: "alt", value: "" },
              { type: "mdxJsxAttribute", name: "src", value: "/img/b.png" },
            ],
            children: [],
          },
        ],
      },
    ],
  };

  rehypeBlogFigure()(tree);

  assert.equal(tree.children[0].tagName, "figure");
  assert.equal(tree.children[0].children.length, 2);
  assert.equal(tree.children[0].children[1].tagName, "figcaption");
  assert.equal(
    tree.children[0].children[1].children[0].children[0].value,
    "Fig. 1",
  );
  assert.equal(
    tree.children[0].children[1].children[1].children[0].value,
    "Architecture overview",
  );

  // Mixed text + img paragraph stays a <p>
  assert.equal(tree.children[1].tagName, "p");

  // Standalone MDX img without alt/title gets framed figure without figcaption
  assert.equal(tree.children[2].tagName, "figure");
  assert.equal(tree.children[2].children.length, 1);
});
