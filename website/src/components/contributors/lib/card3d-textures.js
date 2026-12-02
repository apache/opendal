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

// Layered procedural 2D texture generator for OpenDAL's equal theme-aware 3D metallic cards:
// - Front: OpenDAL wordmark, gilded crimson Apache feather emblem in the left focal slot,
//   top-right portrait + canonical eyebrow, No., name, engraving/contours, release bar, 26px 3-bar seal.
// - Back: Original OpenDAL release-barcode stripe, First mark (first contribution), Shaped module chips,
//   mirrored engraving watermark, and footer hallmark.

export const W = 1000;
export const H = 631;
export const R = 32;
export const M = 64;
const SCALE = 2;

const SANS =
  'system-ui, -apple-system, BlinkMacSystemFont, "Segoe UI", Roboto, "Helvetica Neue", Arial, "PingFang SC", "Microsoft YaHei", sans-serif';
const MONO =
  'ui-monospace, "SF Mono", SFMono-Regular, "JetBrains Mono", "Cascadia Code", Menlo, Consolas, monospace';

const WIDE = /[\u3000-\u9fff\uac00-\ud7af\uff00-\uffef]/;
const LABEL_TRACK = 0.12;
const no4 = (n) => String(n).padStart(4, "0");

function makeCanvas(w = W * SCALE, h = H * SCALE) {
  const c = document.createElement("canvas");
  c.width = w;
  c.height = h;
  const ctx = c.getContext("2d");
  ctx.setTransform(w / W, 0, 0, h / H, 0, 0);
  return { canvas: c, ctx };
}

function rng(s) {
  let a = 0x811c9dc5;
  for (const ch of s) a = Math.imul(a ^ ch.codePointAt(0), 0x01000193);
  return () => {
    a = (a + 0x6d2b79f5) | 0;
    let t = Math.imul(a ^ (a >>> 15), 1 | a);
    t = (t + Math.imul(t ^ (t >>> 7), 61 | t)) ^ t;
    return ((t ^ (t >>> 14)) >>> 0) / 4294967296;
  };
}

function rrect(x, px, py, pw, ph, r) {
  x.beginPath();
  if (x.roundRect) x.roundRect(px, py, pw, ph, r);
  else {
    x.moveTo(px + r, py);
    x.lineTo(px + pw - r, py);
    x.quadraticCurveTo(px + pw, py, px + pw, py + r);
    x.lineTo(px + pw, py + ph - r);
    x.quadraticCurveTo(px + pw, py + ph, px + pw - r, py + ph);
    x.lineTo(px + r, py + ph);
    x.quadraticCurveTo(px, py + ph, px, py + ph - r);
    x.lineTo(px, py + r);
    x.quadraticCurveTo(px, py, px + r, py);
    x.closePath();
  }
}

const upper = (s) => (WIDE.test(s) ? s : s.toUpperCase());
const bump = (px, s) => (WIDE.test(s) ? Math.round(px * 1.2) : px);

function track(x, s, px, py, gap, align = "left", measure = false) {
  if (WIDE.test(s)) gap = 0;
  const glyphs = [...s];
  const w =
    glyphs.reduce((sum, ch) => sum + x.measureText(ch).width, 0) +
    gap * Math.max(0, glyphs.length - 1);
  if (!measure) {
    const start = align === "right" ? px - w : align === "center" ? px - w / 2 : px;
    const prev = x.textAlign;
    x.textAlign = "left";
    let at = start;
    for (const ch of glyphs) {
      x.fillText(ch, at, py);
      at += x.measureText(ch).width + gap;
    }
    x.textAlign = prev;
  }
  return w;
}

function clipText(x, s, max) {
  if (x.measureText(s).width <= max) return s;
  const g = [...s];
  let lo = 0;
  let hi = g.length;
  while (lo < hi) {
    const mid = (lo + hi + 1) >> 1;
    if (x.measureText(g.slice(0, mid).join("") + "…").width <= max) lo = mid;
    else hi = mid - 1;
  }
  return g.slice(0, lo).join("").trimEnd() + "…";
}

function inset(x, paint, ink, etch) {
  x.save();
  x.shadowColor = etch;
  x.shadowOffsetY = 1.6;
  x.shadowBlur = 1.8;
  x.fillStyle = ink;
  paint();
  x.restore();
}

function label(x, s, px, py, size, color, align = "left") {
  x.font = `500 ${bump(size, s)}px ${MONO}`;
  x.fillStyle = color;
  return track(x, upper(s), px, py, size * LABEL_TRACK, align);
}

function eyebrow(x, C, s, px, py, align = "left") {
  const size = 12;
  const bw = 22;
  const bh = 7;
  const gap = 12;
  x.font = `500 ${size}px ${MONO}`;
  const w = track(x, upper(s), 0, 0, size * LABEL_TRACK, "left", true);
  const left = align === "right" ? px - w - gap - bw : px;
  x.fillStyle = C.accent;
  x.fillRect(left, py - bh - 1, bw, bh);
  label(x, s, left + bw + gap, py, size, C.muted);
}

const tintCache = new Map();
function tintImage(x, im, px, py, pw, ph, ink) {
  const key = `${im.src || ""}|${pw}x${ph}|${ink}`;
  let o = tintCache.get(key);
  if (!o) {
    const k = 2;
    o = document.createElement("canvas");
    o.width = Math.ceil(pw * k);
    o.height = Math.ceil(ph * k);
    const ox = o.getContext("2d");
    ox.drawImage(im, 0, 0, o.width, o.height);
    ox.globalCompositeOperation = "source-in";
    ox.fillStyle = ink;
    ox.fillRect(0, 0, o.width, o.height);
    if (im.src) tintCache.set(key, o);
  }
  x.drawImage(o, px, py, pw, ph);
}

const imageCache = new Map();
export function loadImageAsset(src) {
  if (!src) return Promise.resolve(null);
  if (imageCache.has(src)) return imageCache.get(src);
  const promise = new Promise((resolve) => {
    const im = new Image();
    im.decoding = "async";
    im.onload = () => resolve(im);
    im.onerror = () => resolve(null);
    im.src = src;
  });
  imageCache.set(src, promise);
  return promise;
}

function terrainField(c) {
  const rand = rng("terrain/" + c.id);
  const G = 24;
  const lat = Array.from({ length: G * G }, () => rand());
  const at = (i, j) => lat[(((j % G) + G) % G) * G + (((i % G) + G) % G)];
  const sstep = (t) => t * t * (3 - 2 * t);
  const noise = (u, v) => {
    const i = Math.floor(u);
    const j = Math.floor(v);
    const fu = sstep(u - i);
    const fv = sstep(v - j);
    const a = at(i, j);
    const b = at(i + 1, j);
    const cc = at(i, j + 1);
    const d = at(i + 1, j + 1);
    return a + (b - a) * fu + (cc - a) * fv + (a - b - cc + d) * fu * fv;
  };
  const ox = rand() * 50;
  const oy = rand() * 50;
  const fbm = (x, y) => {
    const wx = x + 90 * (noise(ox + 7 + (x * 1.3) / W, oy + (y * 1.3) / W) - 0.5);
    const wy = y + 90 * (noise(ox + (y * 1.3) / W, oy + 11 + (x * 1.3) / W) - 0.5);
    let s = 0;
    let amp = 0.5;
    let freq = 3.4 / W;
    for (let o = 0; o < 5; o++) {
      s += amp * noise(ox + wx * freq, oy + wy * freq);
      freq *= 2.07;
      amp *= 0.48;
    }
    return s;
  };

  const places = (
    c.places && c.places.length
      ? c.places
      : Object.entries(c.areas || { core: 1 }).sort((a, b) => b[1] - a[1])
  ).slice(0, 3);
  const peaks = [];
  const top = places.length ? places[0][1] : 1;

  for (let k = 0; k < Math.max(2, places.length); k++) {
    let best = null;
    for (let tries = 0; tries < 40; tries++) {
      const px = W * (0.55 + rand() * 0.32);
      const py = H * (0.24 + rand() * 0.34);
      const clear = Math.min(Infinity, ...peaks.map((p) => Math.hypot(p.x - px, (p.y - py) * 1.3)));
      if (!best || clear > best.clear) best = { x: px, y: py, clear };
      if (clear > 180) break;
    }
    const pl = places[k];
    const weight = pl ? 0.5 + 0.5 * Math.sqrt(pl[1] / top) : 0.3 + rand() * 0.2;
    peaks.push({
      x: best.x,
      y: best.y,
      r: 58 + 52 * weight + rand() * 20,
      h: 0.5 * weight + 0.24,
      s: 0.75 + rand() * 0.5,
      name: pl ? pl[0] : null,
    });
  }

  const f = (x, y) => {
    let v = fbm(x, y) * 0.62;
    for (const p of peaks) {
      const d2 = ((x - p.x) ** 2 / p.s + (y - p.y) ** 2 * p.s * 1.1) / (p.r * p.r);
      v += p.h * Math.exp(-d2);
    }
    return v + 0.05 * (x / W);
  };

  for (const p of peaks) {
    const reach = p.r * 0.5;
    let x = p.x;
    let y = p.y;
    let z = f(x, y);
    for (let step = 6; step >= 0.5; step /= 2) {
      for (let moved = true, guard = 0; moved && guard < 80; guard++) {
        moved = false;
        for (const [dx, dy] of [
          [1, 0], [-1, 0], [0, 1], [0, -1],
          [1, 1], [-1, -1], [1, -1], [-1, 1],
        ]) {
          const nx = x + dx * step;
          const ny = y + dy * step;
          if (Math.hypot(nx - p.x, ny - p.y) > reach) continue;
          const nz = f(nx, ny);
          if (nz > z) {
            z = nz;
            x = nx;
            y = ny;
            moved = true;
            break;
          }
        }
      }
    }
    p.x = x;
    p.y = y;
  }

  return { f, peaks };
}

function drawContours(x, field, opts) {
  const S = 7;
  const GX = Math.ceil(W / S) + 1;
  const GY = Math.ceil(H / S) + 1;
  const v = new Float32Array(GX * GY);
  let lo = Infinity;
  let hi = -Infinity;
  for (let j = 0; j < GY; j++) {
    for (let i = 0; i < GX; i++) {
      const px = opts.mirror ? W - i * S : i * S;
      const z = field.f(px, j * S);
      v[j * GX + i] = z;
      if (z < lo) lo = z;
      if (z > hi) hi = z;
    }
  }
  const N = 30;
  for (let l = 1; l < N; l++) {
    const t = lo + (hi - lo) * (l / N);
    const index = l % 5 === 0;
    x.beginPath();
    for (let j = 0; j < GY - 1; j++) {
      for (let i = 0; i < GX - 1; i++) {
        const a = v[j * GX + i];
        const b = v[j * GX + i + 1];
        const cc = v[(j + 1) * GX + i + 1];
        const d = v[(j + 1) * GX + i];
        const k = (a > t) | ((b > t) << 1) | ((cc > t) << 2) | ((d > t) << 3);
        if (k === 0 || k === 15) continue;
        const X = i * S;
        const Y = j * S;
        const e = [
          [X + (S * (t - a)) / (b - a), Y],
          [X + S, Y + (S * (t - b)) / (cc - b)],
          [X + (S * (t - d)) / (cc - d), Y + S],
          [X, Y + (S * (t - a)) / (d - a)],
        ];
        const seg = (p, q) => {
          x.moveTo(e[p][0], e[p][1]);
          x.lineTo(e[q][0], e[q][1]);
        };
        switch (k) {
          case 1: case 14: seg(3, 0); break;
          case 2: case 13: seg(0, 1); break;
          case 3: case 12: seg(3, 1); break;
          case 4: case 11: seg(1, 2); break;
          case 6: case 9: seg(0, 2); break;
          case 7: case 8: seg(3, 2); break;
          case 5: seg(3, 0); seg(1, 2); break;
          case 10: seg(0, 1); seg(2, 3); break;
        }
      }
    }
    const lift = l / N;
    x.strokeStyle = opts.mono
      ? `rgba(255,0,0,${(index ? 0.85 : 0.42) * opts.alpha})`
      : index
      ? `rgba(${opts.line},${(0.16 + 0.09 * lift) * opts.alpha})`
      : `rgba(${opts.line},${(0.055 + 0.045 * lift) * opts.alpha})`;
    x.lineWidth = index ? 1.25 : 0.85;
    x.stroke();
  }
}

function drawEngraving(x, c, back, C, monoRed = false) {
  const rand = rng("engraving/" + c.id);
  const cx = 735 + rand() * 38;
  const cy = 278 + rand() * 28;
  x.save();
  if (back) {
    x.translate(W, 0);
    x.scale(-1, 1);
  }
  x.translate(cx, cy);
  x.strokeStyle = monoRed
    ? `rgba(255,0,0,${back ? 0.28 : 0.90})`
    : `rgba(${C.line},${back ? 0.11 : 0.36})`;
  x.lineWidth = 1.6;
  const count = 7 + Math.floor(rand() * 5);
  x.beginPath();
  if (c.rk === "core" || c.rk === "polymath") {
    for (let i = 0; i < count; i++) {
      const r = 28 + i * 11;
      const angle = rand() * Math.PI * 2;
      x.moveTo(r * Math.cos(angle), r * Math.sin(angle));
      x.arc(0, 0, r, angle, angle + Math.PI * (1.15 + rand() * 0.7));
    }
    for (let tick = 0; tick < 48; tick++) {
      const a = (tick * Math.PI) / 24;
      x.moveTo(155 * Math.cos(a), 155 * Math.sin(a));
      const r = tick % 4 ? 150 : 142;
      x.lineTo(r * Math.cos(a), r * Math.sin(a));
    }
  } else if (c.rk === "binding" || c.rk === "integration") {
    const ports = Math.max(3, Math.min(8, count - 3));
    for (let i = 0; i < ports; i++) {
      const y = (i - (ports - 1) / 2) * 34;
      const end = 105 + rand() * 42;
      x.moveTo(-140, c.rk === "binding" ? 0 : -y * 0.7);
      x.bezierCurveTo(-25, -y * 0.3, -25, y, end, y);
      x.moveTo(end + 5, y);
      x.arc(end, y, 5, 0, Math.PI * 2);
    }
  } else {
    for (let i = 0; i < count; i++) {
      const y = (i - count / 2) * 16;
      x.moveTo(-142, y);
      x.lineTo(-40, y - 36);
      x.lineTo(124, y + 8);
      x.lineTo(44, y + 42);
    }
  }
  x.stroke();
  x.restore();
}

function drawSummits(x, peaks, C) {
  const used = [];
  const free = (b) =>
    !used.some((u) => b.x < u.x + u.w && b.x + b.w > u.x && b.y < u.y + u.h && b.y + b.h > u.y);
  x.save();
  for (const p of peaks) {
    if (!p.name) continue;
    const name = upper(p.name);
    x.font = `500 ${bump(11, p.name)}px ${MONO}`;
    const w = track(x, name, 0, 0, 11 * LABEL_TRACK, "left", true);
    const tri = { x: p.x - 7, y: p.y - 7, w: 14, h: 13 };
    const spot = [
      [p.x + 13, p.y + 4],
      [p.x - 13 - w, p.y + 4],
      [p.x - w / 2, p.y - 14],
      [p.x - w / 2, p.y + 24],
    ]
      .map(([sx, sy]) => ({ sx, sy, box: { x: sx - 4, y: sy - 13, w: w + 8, h: 17 } }))
      .find((s) => s.sx > M + 20 && s.sx + w < W - 46 && free(s.box) && free(tri));
    x.fillStyle = C.accent;
    x.beginPath();
    x.moveTo(p.x, p.y - 5.5);
    x.lineTo(p.x + 5.2, p.y + 3.5);
    x.lineTo(p.x - 5.2, p.y + 3.5);
    x.fill();
    used.push(tri);
    if (!spot) continue;
    used.push(spot.box);
    x.font = `500 ${bump(11, p.name)}px ${MONO}`;
    x.fillStyle = C.fg;
    track(x, name, spot.sx, spot.sy, 11 * LABEL_TRACK);
  }
  x.restore();
}

function drawHairlineFrame(x, color, lineWidthScale = 1) {
  x.save();
  rrect(x, 20, 20, W - 40, H - 40, R - 12);
  x.strokeStyle = color;
  x.lineWidth = 0.9 * lineWidthScale;
  x.stroke();
  x.restore();
}

// Whisper-faint monochrome etched ASF feather watermark placed quietly on the back face
function drawBackFeatherWatermark(x, maskCtx, featherWatermark, C, isDark) {
  if (!featherWatermark) return;
  const fh = 156;
  const fw = fh * (218 / 326);
  const fx = W - M - fw - 12;
  const fy = 368;

  x.save();
  x.globalAlpha = isDark ? 0.11 : 0.10;
  tintImage(x, featherWatermark, fx, fy, fw, fh, `rgb(${C.line})`);
  x.restore();

  if (maskCtx) {
    maskCtx.save();
    maskCtx.globalCompositeOperation = "lighter";
    tintImage(maskCtx, featherWatermark, fx, fy, fw, fh, "rgba(0, 0, 255, 0.9)");
    maskCtx.restore();
  }
}

// Canonical OpenDAL contributor avatar: left reading axis directly above No. XXXX
function drawContributorBadge(x, c, C, avatarImg) {
  const size = 84;
  const ax = M;
  const ay = 178;
  const cr = 10;

  x.save();
  rrect(x, ax, ay, size, size, cr);
  x.clip();
  x.fillStyle = C.surface2;
  x.fillRect(ax, ay, size, size);

  if (avatarImg && avatarImg.width && avatarImg.height) {
    const side = Math.min(avatarImg.width, avatarImg.height);
    const sx = (avatarImg.width - side) * 0.5;
    const sy = (avatarImg.height - side) * 0.5;
    x.imageSmoothingEnabled = true;
    x.imageSmoothingQuality = "high";
    x.drawImage(avatarImg, sx, sy, side, side, ax, ay, size, size);
  } else {
    const initial = [...(c.name || "O").trim()][0]?.toUpperCase() || "O";
    x.fillStyle = C.muted;
    x.font = `600 36px ${MONO}`;
    x.textAlign = "center";
    x.textBaseline = "middle";
    x.fillText(initial, ax + size * 0.5, ay + size * 0.52);
  }
  x.restore();

  x.save();
  rrect(x, ax + 0.5, ay + 0.5, size - 1, size - 1, cr);
  x.strokeStyle = C.borderStrong;
  x.lineWidth = 1;
  x.stroke();
  x.restore();
}

const metalBaseCache = new Map();
function getMetalBaseCanvas(C, scale) {
  const key = `${C.bg}|${C.surface}|${scale}`;
  const cached = metalBaseCache.get(key);
  if (cached) return cached;

  const { canvas, ctx: x } = makeCanvas(Math.round(W * scale), Math.round(H * scale));
  const g = x.createLinearGradient(0, 0, W * 0.65, H);
  g.addColorStop(0, C.surface2);
  g.addColorStop(0.25, C.surface);
  g.addColorStop(0.46, C.surface2);
  g.addColorStop(0.72, C.surface);
  g.addColorStop(1, C.bg);
  x.fillStyle = g;
  x.fillRect(0, 0, W, H);

  const rand = rng("brush/" + C.bg);
  for (let y = 0; y < H; y += 2) {
    const a = (rand() - 0.5) * 0.55 + 0.45;
    x.fillStyle = C.brush;
    x.globalAlpha = 0.12 + a * 0.22;
    x.fillRect(0, y, W, 1);
  }
  x.globalAlpha = 1;

  const o = document.createElement("canvas");
  o.width = W;
  o.height = H;
  const ox = o.getContext("2d");
  ox.fillStyle = C.grid;
  for (let gx = 0; gx <= W; gx += 44) ox.fillRect(gx, 0, 1, H);
  for (let gy = 0; gy <= H; gy += 44) ox.fillRect(0, gy, W, 1);
  ox.globalCompositeOperation = "destination-in";
  const wash = ox.createRadialGradient(W * 0.72, 0, 0, W * 0.72, 0, W * 0.92);
  wash.addColorStop(0, "#000");
  wash.addColorStop(0.74, "rgba(0,0,0,0)");
  ox.fillStyle = wash;
  ox.fillRect(0, 0, W, H);
  x.drawImage(o, 0, 0, W, H);

  const fall = x.createRadialGradient(W * 0.5, H * 0.46, H * 0.28, W * 0.5, H * 0.5, W * 0.76);
  fall.addColorStop(0, "rgba(0,0,0,0)");
  fall.addColorStop(1, `rgba(0,0,0,${C.falloff})`);
  x.fillStyle = fall;
  x.fillRect(0, 0, W, H);

  metalBaseCache.set(key, canvas);
  return canvas;
}

function drawMetalBase(x, C, scale = 1.5) {
  x.drawImage(getMetalBaseCanvas(C, scale), 0, 0, W, H);
}

function paintRedMaskFromLayer(maskCtx, sourceCanvas) {
  const tmp = makeCanvas(W, H);
  tmp.ctx.drawImage(sourceCanvas, 0, 0, W, H);
  tmp.ctx.globalCompositeOperation = "source-in";
  tmp.ctx.fillStyle = "rgba(255, 0, 0, 0.92)";
  tmp.ctx.fillRect(0, 0, W, H);
  maskCtx.save();
  maskCtx.globalCompositeOperation = "lighter";
  maskCtx.drawImage(tmp.canvas, 0, 0, W, H);
  maskCtx.restore();
}

function paintCardArtwork(ctx, card, field, usesTerrain, C, isBack, scale) {
  if (!usesTerrain) {
    drawEngraving(ctx, card, isBack, C, false);
  } else {
    const o = makeCanvas(Math.round(W * scale), Math.round(H * scale));
    drawContours(o.ctx, field, {
      alpha: isBack ? 0.42 : 0.9,
      mirror: isBack,
      line: C.line,
      mono: false,
    });
    o.ctx.globalCompositeOperation = "destination-in";
    const g = isBack
      ? o.ctx.createLinearGradient(W, 0, 0, 0)
      : o.ctx.createLinearGradient(0, 0, W, 0);
    const stops = isBack
      ? [[0, 0.85], [0.55, 0.28], [1, 0.08]]
      : [[0, 0], [0.36, 0.06], [0.66, 1], [1, 1]];
    for (const [at, a] of stops) g.addColorStop(at, `rgba(0,0,0,${a})`);
    o.ctx.fillStyle = g;
    o.ctx.fillRect(0, 0, W, H);
    ctx.drawImage(o.canvas, 0, 0, W, H);
  }
  drawHairlineFrame(ctx, C.hairline, 1.0);
}

export function drawFrontCanvases(card, finish, releaseCount, assets, opts = {}) {
  const scale = opts.scale ?? 1.5;
  const includeMask = opts.includeMask !== false;
  const brandMark = assets?.brandMark ?? null;
  const avatarImg = assets?.avatar ?? null;
  const C = finish.palette;

  const cw = Math.round(W * scale);
  const ch = Math.round(H * scale);
  const frontBase = makeCanvas(cw, ch);
  const frontTopo = makeCanvas(cw, ch);
  const frontInk = makeCanvas(cw, ch);
  const frontMask = includeMask ? makeCanvas(W, H) : null;
  if (frontMask) frontMask.ctx.clearRect(0, 0, W, H);

  drawMetalBase(frontBase.ctx, C, scale);

  const usesTerrain = !card.rk || card.rk === "service";
  const field = usesTerrain ? terrainField(card) : null;

  paintCardArtwork(frontTopo.ctx, card, field, usesTerrain, C, false, scale);
  if (frontMask) {
    paintRedMaskFromLayer(frontMask.ctx, frontTopo.canvas);
    drawHairlineFrame(frontMask.ctx, "rgba(255,0,0,0.65)", 1.1);
  }
  if (usesTerrain) drawSummits(frontTopo.ctx, field.peaks, C);

  const ix = frontInk.ctx;
  if (brandMark) {
    tintImage(ix, brandMark, M, 62, 152, 152 * (95.53 / 293.03), C.bar);
  } else {
    ix.font = `700 24px ${SANS}`;
    ix.fillStyle = C.strong;
    track(ix, "Apache OpenDAL", M, 94, -0.4);
  }

  // Canonical OpenDAL top-right role eyebrow & left-column 84x84 contributor portrait
  eyebrow(ix, C, card.role || "Contributor", W - M, 96, "right");
  drawContributorBadge(ix, card, C, avatarImg);

  // Etched No. & contributor name (aligned along the left reading axis)
  ix.font = `400 34px ${MONO}`;
  inset(ix, () => ix.fillText("No.", M, 352), C.subtle, C.etch);
  ix.font = `600 40px ${MONO}`;
  inset(ix, () => track(ix, no4(card.no), M + 82, 352, 10), C.strong, C.etch);

  let nameSize = 46;
  let displayName = card.name || card.login;
  const maxNameW = W - 2 * M;
  const tight = () => -0.022 * nameSize;
  ix.font = `700 ${nameSize}px ${SANS}`;
  while (nameSize > 26 && track(ix, displayName, 0, 0, tight(), "left", true) > maxNameW) {
    ix.font = `700 ${(nameSize -= 2)}px ${SANS}`;
  }
  if (track(ix, displayName, 0, 0, tight(), "left", true) > maxNameW) {
    displayName = clipText(ix, displayName, maxNameW);
  }
  inset(ix, () => track(ix, displayName, M, 432, tight()), C.strong, C.etch);

  // Release engraved tick timeline
  ix.fillStyle = C.border;
  ix.fillRect(M, 508, W - 2 * M, 1);
  const relTotal = Math.max(releaseCount || 48, card.rel?.length ? Math.max(...card.rel) + 1 : 0);
  if (relTotal) {
    const pitch = (W - 2 * M) / relTotal;
    ix.fillStyle = C.accent;
    for (const i of card.rel || []) {
      ix.fillRect(M + i * pitch, 505, Math.max(1.5, pitch * 0.68), 5);
    }
  }

  const joined = card.since?.t
    ? new Date(card.since.t * 1000).toLocaleDateString("en", { month: "short", year: "numeric", timeZone: "UTC" })
    : "";
  const version = card.since?.v === "next" ? "" : card.since?.v;
  ix.font = `500 20px ${MONO}`;
  ix.fillStyle = C.fg;
  ix.fillText([version, joined].filter(Boolean).join(" · "), M, 564);

  ix.textAlign = "right";
  ix.font = `500 17px ${MONO}`;
  ix.fillStyle = C.muted;
  ix.fillText(clipText(ix, card.gh ? "@" + card.login : card.login, 320), W - M, 564);
  ix.textAlign = "left";

  return {
    frontBase: frontBase.canvas,
    frontTopo: frontTopo.canvas,
    frontInk: frontInk.canvas,
    frontMask: frontMask?.canvas ?? null,
    field,
    usesTerrain,
    relTotal,
  };
}

export function drawBackCanvases(card, finish, releaseCount, releaseSpan = [], shared = null, opts = {}) {
  const scale = opts.scale ?? 1.5;
  const featherWatermark = opts.featherWatermark ?? null;
  const C = finish.palette;
  const cw = Math.round(W * scale);
  const ch = Math.round(H * scale);
  const usesTerrain = shared ? shared.usesTerrain : !card.rk || card.rk === "service";
  const field = shared ? shared.field : usesTerrain ? terrainField(card) : null;
  const relTotal =
    shared?.relTotal ?? Math.max(releaseCount || 48, card.rel?.length ? Math.max(...card.rel) + 1 : 0);

  const backBase = makeCanvas(cw, ch);
  const backArt = makeCanvas(cw, ch);
  const backInk = makeCanvas(cw, ch);
  const backMask = makeCanvas(W, H);
  backMask.ctx.clearRect(0, 0, W, H);

  drawMetalBase(backBase.ctx, C, scale);
  paintCardArtwork(backArt.ctx, card, field, usesTerrain, C, true, scale);
  backBase.ctx.drawImage(backArt.canvas, 0, 0, W, H);
  paintRedMaskFromLayer(backMask.ctx, backArt.canvas);
  drawHairlineFrame(backMask.ctx, "rgba(255,0,0,0.65)", 1.1);

  // Subtle monochrome etched ASF feather watermark in the back quiet corner
  drawBackFeatherWatermark(backBase.ctx, backMask.ctx, featherWatermark, C, finish.mode === "dark");

  const bx = backInk.ctx;
  const sy = 56;
  const sh = 82;
  bx.fillStyle = C.inset;
  bx.fillRect(0, sy, W, sh);
  bx.fillStyle = "rgba(246, 248, 250, 0.06)";
  bx.fillRect(0, sy, W, 1);
  bx.fillRect(0, sy + sh - 1, W, 1);

  if (relTotal) {
    const mine = new Set(card.rel || []);
    const firstIdx = card.rel?.length ? Math.min(...card.rel) : -1;
    const step = (W - 2 * M) / relTotal;
    const bw = Math.max(1.5, step * 0.5);
    for (let i = 0; i < relTotal; i++) {
      const barX = M + i * step + (step - bw) / 2;
      if (mine.has(i)) {
        bx.fillStyle = i === firstIdx ? C.accent : C.bar;
        bx.fillRect(barX, sy + 18, bw, sh - 36);
        backMask.ctx.fillStyle = "rgba(0,255,0,0.75)";
        backMask.ctx.fillRect(barX, sy + 18, bw, sh - 36);
      } else {
        bx.fillStyle = C.borderStrong;
        bx.fillRect(barX, sy + sh - 30, bw, 13);
      }
    }
    if (releaseSpan && releaseSpan.length === 2) {
      const yr = (r) => new Date(r.t * 1000).getUTCFullYear();
      const [a, z] = releaseSpan;
      bx.font = `400 12px ${MONO}`;
      bx.fillStyle = C.subtle;
      bx.fillText(`${a.v} · ${yr(a)}`, M, sy + sh + 26);
      bx.textAlign = "right";
      bx.fillText(`${z.v} · ${yr(z)}`, W - M, sy + sh + 26);
      bx.textAlign = "left";
    }
  }

  // Commemorative First Mark (their very first contribution to Apache OpenDAL!)
  if (card.first) {
    const { title, reference, version: fVer, date } = card.first;
    const monthStr = date
      ? new Date(date * 1000).toLocaleDateString("en", { month: "short", year: "numeric", timeZone: "UTC" })
      : "";
    eyebrow(bx, C, "First mark", M, 242);
    bx.font = `500 18px ${MONO}`;
    bx.fillStyle = C.muted;
    bx.fillText([fVer || monthStr, reference].filter(Boolean).join(" · "), M, 284);

    bx.font = `600 32px ${SANS}`;
    bx.fillStyle = C.strong;
    const words = String(title || "").split(/\s+/u).filter(Boolean);
    for (let row = 0; row < 3 && words.length; row++) {
      let line = words.shift();
      while (words.length && bx.measureText(line + " " + words[0]).width <= W - 2 * M) {
        line += " " + words.shift();
      }
      if (row === 2 && words.length) line += " " + words.join(" ");
      inset(bx, () => bx.fillText(clipText(bx, line, W - 2 * M), M, 346 + row * 42), C.strong, C.etch);
    }
  }

  // Shaped modules as OpenDAL crisp chips
  const places = (card.places || []).slice(0, 6);
  if (places.length) {
    label(bx, "Shaped", M, 510, 11, C.subtle);
    bx.font = `400 14px ${MONO}`;
    let px = M + 94;
    for (const [name] of places) {
      const w = bx.measureText(name).width + 22;
      if (px + w > W - M) break;
      rrect(bx, px + 0.5, 488.5, w - 1, 31, 5);
      bx.fillStyle = C.bg;
      bx.fill();
      bx.strokeStyle = C.border;
      bx.lineWidth = 1;
      bx.stroke();
      bx.fillStyle = C.fg;
      bx.fillText(name, px + 11, 509);
      px += w + 8;
    }
  }

  // Footer: One Layer, All Storage. + canonical sharp bar + No.
  bx.fillStyle = C.border;
  bx.fillRect(M, 548, W - 2 * M, 1);
  bx.font = `400 14px ${MONO}`;
  bx.fillStyle = C.subtle;
  bx.fillText("One Layer, All Storage.  ·  opendal.apache.org", M, 584);

  const noText = `No. ${no4(card.no)}`;
  bx.font = `600 14px ${MONO}`;
  bx.fillStyle = C.fg;
  bx.textAlign = "right";
  bx.fillText(noText, W - M, 584);
  bx.fillStyle = C.bar;
  bx.fillRect(W - M - bx.measureText(noText).width - 44, 575, 30, 8);
  bx.textAlign = "left";

  return {
    backBase: backBase.canvas,
    backInk: backInk.canvas,
    backMask: backMask.canvas,
  };
}

export function drawCardCanvases(card, finish, releaseCount, assets, releaseSpan = [], opts = {}) {
  const front = drawFrontCanvases(card, finish, releaseCount, assets, opts);
  const back = drawBackCanvases(card, finish, releaseCount, releaseSpan, front, {
    ...opts,
    featherWatermark: assets?.featherWatermark ?? null,
  });
  return { ...front, ...back };
}

export function buildThreeTextures(THREE, card, finish, releaseCount, assets, releaseSpan = [], opts = {}) {
  const scale = opts.scale ?? 1.5;
  const useMipmaps = opts.mipmaps !== false;
  const front = drawFrontCanvases(card, finish, releaseCount, assets, { scale, includeMask: true });
  const backOpts = { scale, featherWatermark: assets?.featherWatermark ?? null };
  const toTex = (canvas, srgb, mipmaps = useMipmaps) => {
    const tex = new THREE.CanvasTexture(canvas);
    tex.colorSpace = srgb ? THREE.SRGBColorSpace : THREE.NoColorSpace;
    tex.generateMipmaps = mipmaps;
    tex.anisotropy = mipmaps ? 4 : 1;
    tex.minFilter = mipmaps ? THREE.LinearMipmapLinearFilter : THREE.LinearFilter;
    tex.magFilter = THREE.LinearFilter;
    tex.needsUpdate = true;
    return tex;
  };

  let backCanvases = null;
  const bundle = {
    tBase: toTex(front.frontBase, true, true),
    tTopo: toTex(front.frontTopo, true, true),
    tInk: toTex(front.frontInk, true, true),
    tMask: toTex(front.frontMask, false, false),
    tBackBase: null,
    tBackInk: null,
    tBackMask: null,
    backReady: false,
    ensureBackTextures(uniforms) {
      if (this.backReady) return;
      backCanvases = drawBackCanvases(card, finish, releaseCount, releaseSpan, front, backOpts);
      this.tBackBase = toTex(backCanvases.backBase, true, true);
      this.tBackInk = toTex(backCanvases.backInk, true, true);
      this.tBackMask = toTex(backCanvases.backMask, false, false);
      this.backReady = true;
      if (uniforms) {
        uniforms.tBackBase.value = this.tBackBase;
        uniforms.tBackInk.value = this.tBackInk;
        uniforms.tBackMask.value = this.tBackMask;
      }
    },
    async saveBothFacesPng(filename) {
      if (typeof document === "undefined" || !HTMLCanvasElement.prototype.toBlob) return;
      if (!backCanvases) {
        backCanvases = drawBackCanvases(card, finish, releaseCount, releaseSpan, front, backOpts);
      }
      const k = 2;
      const pad = 80;
      const gap = 56;
      const out = document.createElement("canvas");
      out.width = (W + pad * 2) * k;
      out.height = (H * 2 + gap + pad * 2) * k;
      const x = out.getContext("2d");
      x.scale(k, k);
      const dark = finish.mode === "dark";
      x.fillStyle = dark ? "#0a0d11" : "#f6f8fa";
      x.fillRect(0, 0, W + pad * 2, H * 2 + gap + pad * 2);

      const faces = [
        [front.frontBase, front.frontTopo, front.frontInk],
        [backCanvases.backBase, backCanvases.backInk],
      ];
      faces.forEach((layers, side) => {
        const y = pad + side * (H + gap);
        x.save();
        x.shadowColor = dark ? "rgba(0,0,0,.6)" : "rgba(10,13,17,.22)";
        x.shadowBlur = 60;
        x.shadowOffsetY = 28;
        rrect(x, pad, y, W, H, R);
        x.fillStyle = dark ? "#0a0d11" : "#d4dbe3";
        x.fill();
        x.restore();

        x.save();
        rrect(x, pad, y, W, H, R);
        x.clip();
        for (const layer of layers) x.drawImage(layer, pad, y, W, H);
        x.restore();
      });

      x.fillStyle = dark ? "#a1acb9" : "#475569";
      x.font = "20px system-ui, sans-serif";
      x.textAlign = "center";
      x.fillText(`opendal.apache.org/community/contributors/${card.id}`, W / 2 + pad, H * 2 + gap + pad * 1.57, W);

      const blob = await new Promise((done) => out.toBlob(done, "image/png"));
      if (!blob) return;
      const a = Object.assign(document.createElement("a"), {
        href: URL.createObjectURL(blob),
        download: filename || `opendal-card-${card.id}.png`,
      });
      document.body.appendChild(a);
      a.click();
      a.remove();
      setTimeout(() => URL.revokeObjectURL(a.href), 4000);
    },
    dispose() {
      this.tBase?.dispose();
      this.tTopo?.dispose();
      this.tInk?.dispose();
      this.tMask?.dispose();
      this.tBackBase?.dispose();
      this.tBackInk?.dispose();
      this.tBackMask?.dispose();
    },
  };
  return bundle;
}

function drawStaticMetallicOverlay(ctx, card, finish) {
  const dark = finish.id === "dark";
  const C = finish.palette;

  // 1. Forged directional metallic sheen (matches the 3D shader's diagonal cold-steel light sweep)
  ctx.save();
  ctx.globalCompositeOperation = dark ? "screen" : "soft-light";
  const sweep = ctx.createLinearGradient(0, H * 0.12, W, H * 0.88);
  if (dark) {
    sweep.addColorStop(0, "rgba(130, 155, 188, 0.03)");
    sweep.addColorStop(0.28, "rgba(182, 206, 236, 0.09)");
    sweep.addColorStop(0.46, "rgba(232, 242, 255, 0.16)");
    sweep.addColorStop(0.62, "rgba(138, 168, 208, 0.07)");
    sweep.addColorStop(0.84, "rgba(205, 224, 248, 0.11)");
    sweep.addColorStop(1, "rgba(120, 145, 178, 0.02)");
  } else {
    sweep.addColorStop(0, "rgba(255, 255, 255, 0.06)");
    sweep.addColorStop(0.32, "rgba(255, 255, 255, 0.22)");
    sweep.addColorStop(0.52, "rgba(215, 232, 255, 0.14)");
    sweep.addColorStop(0.76, "rgba(255, 255, 255, 0.18)");
    sweep.addColorStop(1, "rgba(180, 198, 220, 0.06)");
  }
  ctx.fillStyle = sweep;
  ctx.fillRect(0, 0, W, H);
  ctx.restore();

  // 2. Subtle forged metal micro-speckle (quiet zones only, matching WebGL resting luster)
  if (dark) {
    const rand = rng("glint/" + (card.id || card.no));
    ctx.save();
    for (let i = 0; i < 42; i++) {
      const gx = 32 + rand() * (W - 64);
      const gy = 32 + rand() * (H - 64);
      // Keep text & avatar zone calm
      if (gx < 460 && gy > 155 && gy < 480) continue;
      const alpha = 0.08 + rand() * 0.22;
      const rad = 0.65 + rand() * 0.95;
      ctx.fillStyle = i % 3 === 0 ? `rgba(174, 204, 245, ${alpha})` : `rgba(238, 245, 255, ${alpha})`;
      ctx.beginPath();
      ctx.arc(gx, gy, rad, 0, Math.PI * 2);
      ctx.fill();
    }
    ctx.restore();
  }

  // 3. Machined chamfered metallic rim highlight (top-left catch light -> bottom-right subtle reflection)
  ctx.save();
  rrect(ctx, 1.2, 1.2, W - 2.4, H - 2.4, R - 1);
  const rim = ctx.createLinearGradient(0, 0, W, H);
  if (dark) {
    rim.addColorStop(0, "rgba(235, 244, 255, 0.36)");
    rim.addColorStop(0.32, "rgba(162, 186, 214, 0.14)");
    rim.addColorStop(0.68, "rgba(120, 140, 168, 0.10)");
    rim.addColorStop(1, "rgba(210, 228, 252, 0.28)");
  } else {
    rim.addColorStop(0, "rgba(255, 255, 255, 0.92)");
    rim.addColorStop(0.35, "rgba(145, 166, 192, 0.26)");
    rim.addColorStop(0.7, "rgba(110, 130, 155, 0.20)");
    rim.addColorStop(1, "rgba(255, 255, 255, 0.65)");
  }
  ctx.strokeStyle = rim;
  ctx.lineWidth = 2.2;
  ctx.stroke();

  // Inner architectural hairline bevel
  rrect(ctx, 20, 20, W - 40, H - 40, R - 12);
  ctx.strokeStyle = C.hairline;
  ctx.lineWidth = 0.9;
  ctx.stroke();
  ctx.restore();
}

export function drawRackFrontInto(canvas, card, finish, releaseCount, assets, scale = 1.5) {
  const front = drawFrontCanvases(card, finish, releaseCount, assets, { scale, includeMask: false });
  const cw = Math.round(W * scale);
  const ch = Math.round(H * scale);
  canvas.width = cw;
  canvas.height = ch;
  const ctx = canvas.getContext("2d");
  ctx.setTransform(scale, 0, 0, scale, 0, 0);
  ctx.clearRect(0, 0, W, H);
  rrect(ctx, 0, 0, W, H, R);
  ctx.clip();
  ctx.drawImage(front.frontBase, 0, 0, W, H);
  ctx.drawImage(front.frontTopo, 0, 0, W, H);
  drawStaticMetallicOverlay(ctx, card, finish);
  ctx.drawImage(front.frontInk, 0, 0, W, H);
}

export async function exportBothFacesPng(card, finish, releaseCount, assets, releaseSpan = [], filename) {
  if (typeof document === "undefined" || !HTMLCanvasElement.prototype.toBlob) return;
  const front = drawFrontCanvases(card, finish, releaseCount, assets, { scale: 2, includeMask: false });
  const back = drawBackCanvases(card, finish, releaseCount, releaseSpan, front, {
    scale: 2,
    featherWatermark: assets?.featherWatermark ?? null,
  });
  const k = 2;
  const pad = 80;
  const gap = 56;
  const out = document.createElement("canvas");
  out.width = (W + pad * 2) * k;
  out.height = (H * 2 + gap + pad * 2) * k;
  const x = out.getContext("2d");
  x.scale(k, k);
  const dark = finish.id === "dark";
  x.fillStyle = dark ? "#0a0d11" : "#f6f8fa";
  x.fillRect(0, 0, W + pad * 2, H * 2 + gap + pad * 2);

  const faces = [
    [front.frontBase, front.frontTopo, front.frontInk],
    [back.backBase, back.backInk],
  ];
  faces.forEach((layers, side) => {
    const y = pad + side * (H + gap);
    x.save();
    x.shadowColor = dark ? "rgba(0,0,0,.6)" : "rgba(10,13,17,.22)";
    x.shadowBlur = 60;
    x.shadowOffsetY = 28;
    rrect(x, pad, y, W, H, R);
    x.fillStyle = dark ? "#0a0d11" : "#d4dbe3";
    x.fill();
    x.restore();

    x.save();
    rrect(x, pad, y, W, H, R);
    x.clip();
    for (const layer of layers) x.drawImage(layer, pad, y, W, H);
    x.restore();
  });

  x.fillStyle = dark ? "#a1acb9" : "#475569";
  x.font = "20px system-ui, sans-serif";
  x.textAlign = "center";
  x.fillText(`opendal.apache.org/community/contributors/${card.id}`, W / 2 + pad, H * 2 + gap + pad * 1.57, W);

  const blob = await new Promise((done) => out.toBlob(done, "image/png"));
  if (!blob) return;
  const a = Object.assign(document.createElement("a"), {
    href: URL.createObjectURL(blob),
    download: filename || `opendal-card-${card.id}.png`,
  });
  document.body.appendChild(a);
  a.click();
  a.remove();
  setTimeout(() => URL.revokeObjectURL(a.href), 4000);
}
