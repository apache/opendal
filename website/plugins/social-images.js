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

const { createHash } = require("node:crypto");
const fs = require("node:fs/promises");
const path = require("node:path");
const { createCanvas, loadImage } = require("@napi-rs/canvas");

const ink = "#0a0d11";
const blue = "#1e54e0";

function drawTitle(ctx, title) {
  for (let size = 76; size >= 32; size -= 2) {
    ctx.font = "bold " + size + "px sans-serif";
    const lines = [];
    let line = "";
    for (const word of title.trim().split(/\s+/)) {
      // At the smallest readable size, allow breaks inside oversized tokens.
      if (size === 32 && ctx.measureText(word).width > 1040) {
        if (line) lines.push(line);
        line = "";
        for (const char of word) {
          if (ctx.measureText(line + char).width > 1040) {
            lines.push(line);
            line = "";
          }
          line += char;
        }
        continue;
      }
      const next = line ? line + " " + word : word;
      if (line && ctx.measureText(next).width > 1040) {
        lines.push(line);
        line = word;
      } else {
        line = next;
      }
    }
    lines.push(line);
    const leading = size * 1.16;
    if (lines.length * leading > 316 || lines.some((s) => ctx.measureText(s).width > 1040)) continue;
    ctx.textBaseline = "middle";
    lines.forEach((s, i) => ctx.fillText(s, 76, 316 + (i - (lines.length - 1) / 2) * leading));
    ctx.textBaseline = "alphabetic";
    return;
  }
  throw new Error("Blog title is too long for a readable social image: " + title);
}

function render(mark, post) {
  const canvas = createCanvas(1200, 630);
  const ctx = canvas.getContext("2d");
  ctx.fillStyle = "white";
  ctx.fillRect(0, 0, 1200, 630);
  ctx.drawImage(mark, 76, 52, 216, 70);
  ctx.fillStyle = "#d8dee8";
  ctx.fillRect(80, 151, 1040, 2);
  ctx.fillRect(80, 481, 1040, 2);
  ctx.fillStyle = blue;
  ctx.fillRect(80, 481, 100, 5);
  ctx.font = "bold 26px monospace";
  ctx.textAlign = "right";
  ctx.fillText(post ? "APACHE OPENDAL  /  BLOG" : "APACHE OPENDAL", 1120, 100);
  ctx.textAlign = "left";
  ctx.fillStyle = ink;
  if (post) {
    drawTitle(ctx, post.title);
    ctx.font = "bold 34px sans-serif";
    ctx.fillText(post.byline, 80, 558, 710);
    ctx.textAlign = "right";
    ctx.font = "28px monospace";
    ctx.fillText(post.date, 1120, 558);
  } else {
    ctx.font = "bold 106px sans-serif";
    ctx.fillText("One Layer,", 74, 293);
    ctx.fillText("All Storage.", 74, 413);
    ctx.font = "30px monospace";
    ctx.fillText("opendal.apache.org", 80, 558);
    for (const y of [360, 310, 260]) {
      ctx.beginPath();
      ctx.moveTo(798, y);
      ctx.lineTo(956, y - 72);
      ctx.lineTo(1114, y);
      ctx.lineTo(956, y + 72);
      ctx.closePath();
      ctx.fillStyle = y === 260 ? "#edf3ff" : "white";
      ctx.fill();
      ctx.lineWidth = 7;
      ctx.strokeStyle = y === 260 ? blue : ink;
      ctx.stroke();
    }
  }
  return canvas.encode("png");
}

module.exports = function socialImages({ siteDir }) {
  return {
    name: "opendal-social-images",
    async allContentLoaded({ allContent, actions }) {
      const dir = path.join(siteDir, ".cache/social/img/social");
      await fs.rm(dir, { recursive: true, force: true });
      await fs.mkdir(dir, { recursive: true });
      const mark = await loadImage(path.join(__dirname, "../static/img/logo.svg"));
      await fs.writeFile(path.join(dir, "site.png"), await render(mark));

      // A null entry leaves both the asset URL and its metadata to the page.
      const images = {};
      // Docusaurus applies trailingSlash to routes after content loading.
      const route = (url) => url.replace(/\/?$/, "/");
      for (const { loadedVersions } of Object.values(allContent["docusaurus-plugin-content-docs"])) {
        for (const { docs } of loadedVersions) {
          for (const doc of docs) {
            if (doc.frontMatter.image) images[route(doc.permalink)] = null;
          }
        }
      }
      for (const page of allContent["docusaurus-plugin-content-pages"].default) {
        if (page.frontMatter?.image) images[route(page.permalink)] = null;
      }
      for (const { metadata } of allContent["docusaurus-plugin-content-blog"].default.blogPosts) {
        const { title, authors, date, permalink, frontMatter } = metadata;
        if (frontMatter.image) {
          images[route(permalink)] = null;
          continue;
        }
        const byline = authors.map((author) => author.name).filter(Boolean).join(", ");
        const published = date.toISOString().slice(0, 10);
        const png = await render(mark, { title, byline, date: published });
        const file = createHash("sha256").update(png).digest("hex").slice(0, 16) + ".png";
        await fs.writeFile(path.join(dir, file), png);
        images[route(permalink)] = {
          image: "/img/social/" + file,
          alt: [title, byline, published].filter(Boolean).join(" — "),
        };
      }
      actions.setGlobalData(images);
    },
  };
};
