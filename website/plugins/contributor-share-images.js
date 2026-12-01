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

const fs = require("node:fs/promises");
const path = require("node:path");
const { createCanvas, GlobalFonts, loadImage } = require("@napi-rs/canvas");
const { W, H, drawShareCard } = require("../src/components/contributors/lib/card.js");

const WIDTH = 1200, HEIGHT = 630;
// Supply the scripts used in contributor names even on Latin-only build hosts.
for (const family of [
  "@fontsource-variable/noto-sans-sc",
  "@fontsource-variable/noto-sans-kr",
  "@fontsource-variable/noto-sans-devanagari",
  "@fontsource-variable/noto-sans-telugu",
  "@fontsource/noto-sans-math",
]) {
  const fontDir = path.dirname(require.resolve(family + "/package.json"));
  GlobalFonts.loadFontsFromDir(path.join(fontDir, "files"));
}

function backdrop() {
  const canvas = createCanvas(WIDTH, HEIGHT);
  const ctx = canvas.getContext("2d");
  const gradient = ctx.createLinearGradient(0, 0, WIDTH, HEIGHT);
  gradient.addColorStop(0, "#344352");
  gradient.addColorStop(1, "#0a0d11");
  ctx.fillStyle = gradient;
  ctx.fillRect(0, 0, WIDTH, HEIGHT);
  return canvas;
}

// Build from the same front as the interactive card and the downloadable image.
// Keep separate output from the avatar cache, which prunes its own directory.
module.exports = async function writeShareImages(staticDir, cards, releaseCount) {
  const dir = path.join(staticDir, "img", "contributor-cards");
  await fs.mkdir(dir, { recursive: true });
  const mark = await loadImage(path.join(__dirname, "../static/img/logo_dark.svg"));
  const cover = backdrop();
  const coverCtx = cover.getContext("2d");
  const faces = new Set([0, Math.floor(cards.length / 2), cards.length - 1]);
  const front = createCanvas(W, H);
  const ink = front.getContext("2d");
  const preview = createCanvas(WIDTH, HEIGHT);
  const ctx = preview.getContext("2d");
  const background = backdrop();
  const current = new Set(["index.jpg"]);

  let slot = 0;
  for (const [index, card] of cards.entries()) {
    // Match the browser's initials fallback for a missing or unreadable avatar.
    const face = card.pic ? await loadImage(path.join(staticDir, "img", "contributors", card.pic)).catch(() => null) : null;
    ink.clearRect(0, 0, W, H);
    drawShareCard(ink, card, { createCanvas, mark, face, releaseCount });
    ctx.drawImage(background, 0, 0);
    const width = 940, height = width * H / W;
    ctx.drawImage(front, (WIDTH - width) / 2, (HEIGHT - height) / 2, width, height);
    const filename = card.no + ".jpg";
    await fs.writeFile(path.join(dir, filename), await preview.encode("jpeg", 88));
    current.add(filename);

    if (faces.has(index)) {
      coverCtx.save();
      coverCtx.translate(675 + slot * 40, 125 + slot * 31);
      coverCtx.rotate((-11 + slot * 6) * Math.PI / 180);
      coverCtx.drawImage(front, -50, 0, 440, 440 * H / W);
      coverCtx.restore();
      slot++;
    }
  }

  coverCtx.fillStyle = "#eff3f8";
  coverCtx.font = "600 28px sans-serif";
  coverCtx.fillText("Apache OpenDAL", 72, 166);
  coverCtx.font = "bold 76px sans-serif";
  coverCtx.fillText("One Layer,", 72, 295);
  coverCtx.fillText("Many Hands.", 72, 387);
  coverCtx.font = "32px sans-serif";
  coverCtx.fillText(cards.length ? cards.length.toLocaleString("en") + " contributors" : "Contributors", 72, 493);
  await fs.writeFile(path.join(dir, "index.jpg"), await cover.encode("jpeg", 88));
  // A contributor who opts out must also disappear from previously cached previews.
  for (const file of await fs.readdir(dir)) {
    if (!current.has(file)) await fs.unlink(path.join(dir, file));
  }
};
