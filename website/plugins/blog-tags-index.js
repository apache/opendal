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

// Publishes the full blog tag catalog and post counts as global plugin data so
// both /blog/ and /blog/tags/<slug>/ render the same filter bar with counts.

const TAG_ORDER = [
  "use-case",
  "engineering",
  "release",
  "community",
  "announcement",
];

function tagSlug(permalink) {
  const parts = String(permalink || "")
    .split("/")
    .filter(Boolean);
  return parts[parts.length - 1] || "";
}

function buildBlogTagsIndex(blogContent) {
  if (!blogContent) {
    return { totalPosts: 0, tags: [] };
  }

  const listedPosts = (blogContent.blogPosts || []).filter(
    (post) => !post?.metadata?.unlisted,
  );
  const listedIds = new Set(listedPosts.map((post) => post.id));

  const tags = Object.values(blogContent.blogTags || {})
    .map((tag) => {
      const count = (tag.items || []).filter((id) => listedIds.has(id)).length;
      return {
        label: tag.label,
        permalink: tag.permalink,
        description: tag.description || "",
        slug: tagSlug(tag.permalink),
        count,
      };
    })
    .filter((tag) => tag.count > 0)
    .sort((a, b) => {
      const ai = TAG_ORDER.indexOf(a.slug);
      const bi = TAG_ORDER.indexOf(b.slug);
      if (ai !== -1 && bi !== -1) return ai - bi;
      if (ai !== -1) return -1;
      if (bi !== -1) return 1;
      return a.label.localeCompare(b.label);
    });

  return {
    totalPosts: listedPosts.length,
    tags,
  };
}

module.exports = function blogTagsIndexPlugin() {
  const blogClientPath = require.resolve(
    "@docusaurus/plugin-content-blog/client",
    { paths: [require.resolve("@docusaurus/preset-classic")] },
  );

  return {
    name: "opendal-blog-tags-index",

    configureWebpack() {
      return {
        resolve: {
          alias: {
            "@docusaurus/plugin-content-blog/client": blogClientPath,
          },
        },
      };
    },

    async allContentLoaded({ allContent, actions }) {
      const blogContent =
        allContent?.["docusaurus-plugin-content-blog"]?.default;
      actions.setGlobalData(buildBlogTagsIndex(blogContent));
    },
  };
};

module.exports.buildBlogTagsIndex = buildBlogTagsIndex;
