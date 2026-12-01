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

// Layered procedural 2D texture generator for OpenDAL's 3D metallic contributor cards.

export const W = 1000;
export const H = 631;
export const R = 32;
export const M = 68;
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

function tintImage(x, im, px, py, pw, ph, ink) {
  const k = 3;
  const o = document.createElement("canvas");
  o.width = Math.ceil(pw * k);
  o.height = Math.ceil(ph * k);
  const ox = o.getContext("2d");
  ox.drawImage(im, 0, 0, o.width, o.height);
  ox.globalCompositeOperation = "source-in";
  ox.fillStyle = ink;
  ox.fillRect(0, 0, o.width, o.height);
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
    ? `rgba(255,0,0,${back ? 0.35 : 0.92})`
    : `rgba(${C.line},${back ? 0.1 : 0.38})`;
  x.lineWidth = 1.65;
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

function drawApacheFeather(x, cx, cy, size, strokeColor, fillColor) {
  x.save();
  x.translate(cx, cy);
  x.rotate(-0.42);
  x.beginPath();
  x.moveTo(0, -size * 0.56);
  x.bezierCurveTo(size * 0.36, -size * 0.28, size * 0.38, size * 0.22, 0, size * 0.56);
  x.bezierCurveTo(-size * 0.34, size * 0.24, -size * 0.32, -size * 0.26, 0, -size * 0.56);
  x.closePath();
  x.fillStyle = fillColor;
  x.fill();
  x.strokeStyle = strokeColor;
  x.lineWidth = 1.25;
  x.stroke();

  x.beginPath();
  x.moveTo(0, -size * 0.48);
  x.lineTo(0, size * 0.68);
  for (let i = -2; i <= 2; i++) {
    const yy = i * size * 0.14;
    x.moveTo(0, yy);
    x.lineTo(size * 0.22, yy - size * 0.1);
    x.moveTo(0, yy + size * 0.04);
    x.lineTo(-size * 0.2, yy - size * 0.06);
  }
  x.lineWidth = 1.05;
  x.stroke();
  x.restore();
}

function drawApacheChip(x, maskCtx, C) {
  const cx = M;
  const cy = 178;
  const cw = 114;
  const ch = 86;
  const cr = 13;

  if (maskCtx) {
    maskCtx.save();
    rrect(maskCtx, cx, cy, cw, ch, cr);
    maskCtx.fillStyle = "rgba(0, 0, 255, 0.95)";
    maskCtx.fill();
    maskCtx.restore();
  }

  x.save();
  rrect(x, cx - 1.5, cy - 1.5, cw + 3, ch + 3, cr + 1);
  x.fillStyle = "rgba(0, 0, 0, 0.32)";
  x.fill();

  rrect(x, cx, cy, cw, ch, cr);
  x.clip();
  const mg = x.createLinearGradient(cx, cy, cx + cw, cy + ch);
  mg.addColorStop(0, C.chipMetalA);
  mg.addColorStop(0.32, C.chipMetalB);
  mg.addColorStop(0.55, C.chipMetalA);
  mg.addColorStop(0.84, C.chipMetalB);
  mg.addColorStop(1, C.chipMetalA);
  x.fillStyle = mg;
  x.fillRect(cx, cy, cw, ch);

  x.fillStyle = "rgba(255,255,255,0.14)";
  for (let y = cy; y < cy + ch; y += 3) x.fillRect(cx, y, cw, 1);

  x.strokeStyle = C.chipLine;
  x.lineWidth = 1.4;
  const midX = cx + cw * 0.5;
  const midY = cy + ch * 0.5;
  x.beginPath();
  x.moveTo(cx + 34, cy);
  x.lineTo(cx + 34, cy + ch);
  x.moveTo(cx + cw - 34, cy);
  x.lineTo(cx + cw - 34, cy + ch);
  for (const yy of [cy + 27, cy + ch - 27]) {
    x.moveTo(cx, yy);
    x.lineTo(cx + 34, yy);
    x.moveTo(cx + cw - 34, yy);
    x.lineTo(cx + cw, yy);
  }
  x.moveTo(cx + 34, cy + 16);
  x.quadraticCurveTo(midX, cy + 12, cx + cw - 34, cy + 16);
  x.moveTo(cx + 34, cy + ch - 16);
  x.quadraticCurveTo(midX, cy + ch - 12, cx + cw - 34, cy + ch - 16);
  x.stroke();

  drawApacheFeather(x, midX, midY, 44, C.chipLine, "rgba(255,255,255,0.22)");
  x.restore();

  x.save();
  rrect(x, cx + 0.5, cy + 0.5, cw - 1, ch - 1, cr);
  x.strokeStyle = C.chipLine;
  x.lineWidth = 1.1;
  x.stroke();
  x.restore();
}

function drawSecurityHoloSeal(x, maskCtx, C) {
  const cx = W - M - 30;
  const cy = 446;
  const rad = 26;

  if (maskCtx) {
    maskCtx.save();
    maskCtx.beginPath();
    maskCtx.arc(cx, cy, rad + 1, 0, Math.PI * 2);
    maskCtx.fillStyle = "rgba(0, 255, 0, 1.0)";
    maskCtx.fill();
    maskCtx.restore();
  }

  x.save();
  const dg = x.createRadialGradient(cx - 6, cy - 6, 3, cx, cy, rad);
  dg.addColorStop(0, "rgba(255, 255, 255, 0.72)");
  dg.addColorStop(0.65, "rgba(180, 198, 220, 0.36)");
  dg.addColorStop(1, "rgba(110, 130, 155, 0.28)");
  x.beginPath();
  x.arc(cx, cy, rad, 0, Math.PI * 2);
  x.fillStyle = dg;
  x.fill();

  x.beginPath();
  x.arc(cx, cy, rad, 0, Math.PI * 2);
  x.strokeStyle = `rgba(${C.line}, 0.55)`;
  x.lineWidth = 1.1;
  x.stroke();

  x.fillStyle = C.strong;
  for (let i = -1; i <= 1; i++) {
    const bw = i === 0 ? 22 : 15;
    x.fillRect(cx - bw / 2, cy + i * 6.0 - 1.8, bw, 3.6);
  }
  x.restore();
}

function drawContributorBadge(x, maskCtx, c, C, avatarImg) {
  const size = 72;
  const ax = W - M - size;
  const ay = 58;
  const cr = 10;

  x.save();
  rrect(x, ax, ay, size, size, cr);
  x.clip();
  const hue = ((c.no || 1) * 47) % 360;
  const bg = x.createLinearGradient(ax, ay, ax + size, ay + size);
  bg.addColorStop(0, `hsl(${hue}, 26%, 22%)`);
  bg.addColorStop(1, `hsl(${(hue + 24) % 360}, 22%, 12%)`);
  x.fillStyle = bg;
  x.fillRect(ax, ay, size, size);

  if (avatarImg && avatarImg.width && avatarImg.height) {
    const side = Math.min(avatarImg.width, avatarImg.height);
    const sx = (avatarImg.width - side) * 0.5;
    const sy = (avatarImg.height - side) * 0.5;
    x.imageSmoothingEnabled = true;
    x.imageSmoothingQuality = "high";
    x.drawImage(avatarImg, sx, sy, side, side, ax, ay, size, size);
  } else {
    const initials = [...(c.name || "O").trim()].slice(0, 2).join("").toUpperCase();
    x.fillStyle = "#f8fafc";
    x.font = `600 24px ${MONO}`;
    x.textAlign = "center";
    x.textBaseline = "middle";
    x.fillText(initials, ax + size * 0.5, ay + size * 0.52);
  }
  x.restore();

  x.save();
  rrect(x, ax + 0.5, ay + 0.5, size - 1, size - 1, cr);
  x.strokeStyle = C.borderStrong;
  x.lineWidth = 1.25;
  x.stroke();
  x.restore();

  if (maskCtx) {
    maskCtx.save();
    rrect(maskCtx, ax, ay, size, size, cr);
    maskCtx.strokeStyle = "rgba(0, 0, 255, 0.72)";
    maskCtx.lineWidth = 1.8;
    maskCtx.stroke();
    maskCtx.restore();
  }
}

function drawMetalBase(x, C) {
  x.save();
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
    const a = (rand() - 0.5) * 0.6 + 0.5;
    x.fillStyle = C.brush;
    x.globalAlpha = 0.25 + a * 0.45;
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
  x.restore();
}

export function drawCardCanvases(card, tier, releaseCount, assets) {
  const brandMark = assets?.brandMark ?? null;
  const apacheFeather = assets?.apacheFeather ?? null;
  const apacheFeatherMask = assets?.apacheFeatherMask ?? null;
  const avatarImg = assets?.avatar ?? null;
  const C = tier.palette;

  const frontBase = makeCanvas();
  const frontTopo = makeCanvas();
  const frontInk = makeCanvas();
  const frontMask = makeCanvas();
  frontMask.ctx.clearRect(0, 0, W, H);

  drawMetalBase(frontBase.ctx, C);

  const field = terrainField(card);
  const usesTerrain = !card.rk || card.rk === "service";
  const paintArtwork = (ctx, monoRed) => {
    if (!usesTerrain) {
      drawEngraving(ctx, card, false, C, monoRed);
    } else {
      const o = makeCanvas();
      drawContours(o.ctx, field, { alpha: 0.9, mirror: false, line: C.line, mono: monoRed });
      o.ctx.globalCompositeOperation = "destination-in";
      const g = o.ctx.createLinearGradient(0, 0, W, 0);
      g.addColorStop(0, "rgba(0,0,0,0)");
      g.addColorStop(0.36, "rgba(0,0,0,0.06)");
      g.addColorStop(0.66, "rgba(0,0,0,1)");
      g.addColorStop(1, "rgba(0,0,0,1)");
      o.ctx.fillStyle = g;
      o.ctx.fillRect(0, 0, W, H);
      ctx.drawImage(o.canvas, 0, 0, W, H);
    }
    drawHairlineFrame(ctx, monoRed ? "rgba(255,0,0,0.72)" : C.guilloche, monoRed ? 1.15 : 1.0);
  };

  paintArtwork(frontTopo.ctx, false);
  if (usesTerrain) drawSummits(frontTopo.ctx, field.peaks, C);

  frontMask.ctx.save();
  frontMask.ctx.globalCompositeOperation = "lighter";
  paintArtwork(frontMask.ctx, true);
  frontMask.ctx.restore();

  const ix = frontInk.ctx;
  if (brandMark) {
    tintImage(ix, brandMark, M, 62, 152, 152 * (95.53 / 293.03), C.bar);
  } else {
    ix.font = `700 24px ${SANS}`;
    ix.fillStyle = C.strong;
    track(ix, "Apache OpenDAL", M, 94, -0.4);
  }

  drawContributorBadge(ix, frontMask.ctx, card, C, avatarImg);
  const roleRight = W - M - 88;
  ix.font = `500 12px ${MONO}`;
  const roleW = track(ix, upper(card.role || "Contributor"), 0, 0, 12 * LABEL_TRACK, "left", true);
  ix.fillStyle = C.accent;
  ix.fillRect(roleRight - roleW - 34, 88, 22, 7);
  label(ix, card.role || "Contributor", roleRight, 96, 12, C.fg, "right");

  drawApacheChip(ix, frontMask.ctx, C);
  drawSecurityHoloSeal(ix, frontMask.ctx, C);

  ix.font = `400 32px ${MONO}`;
  inset(ix, () => ix.fillText("No.", M, 352), C.subtle, C.etch);
  ix.font = `600 40px ${MONO}`;
  inset(ix, () => track(ix, no4(card.no), M + 78, 352, 10), C.strong, C.etch);

  let nameSize = 46;
  let displayName = card.name || card.login;
  const maxNameW = W - 2 * M - 135;
  const tight = () => -0.022 * nameSize;
  ix.font = `700 ${nameSize}px ${SANS}`;
  while (nameSize > 26 && track(ix, displayName, 0, 0, tight(), "left", true) > maxNameW) {
    ix.font = `700 ${(nameSize -= 2)}px ${SANS}`;
  }
  if (track(ix, displayName, 0, 0, tight(), "left", true) > maxNameW) {
    displayName = clipText(ix, displayName, maxNameW);
  }
  inset(ix, () => track(ix, displayName, M, 428, tight()), C.strong, C.etch);

  ix.fillStyle = C.border;
  ix.fillRect(M, 508, W - 2 * M, 1);
  const relTotal = Math.max(releaseCount || 48, (card.rel?.length ? Math.max(...card.rel) + 1 : 0));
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
  ix.font = `500 18px ${MONO}`;
  ix.fillStyle = C.fg;
  ix.fillText([version, joined].filter(Boolean).join(" · "), M, 558);

  ix.textAlign = "right";
  ix.font = `500 16px ${MONO}`;
  ix.fillStyle = C.muted;
  ix.fillText(clipText(ix, card.gh ? "@" + card.login : card.login, 300), W - M, 558);
  ix.textAlign = "left";

  // --- BACK ---
  const backBase = makeCanvas();
  const backInk = makeCanvas();
  const backMask = makeCanvas();
  backMask.ctx.clearRect(0, 0, W, H);

  drawMetalBase(backBase.ctx, C);
  const drawBackDoubleHairline = (ctx, color, lw = 1) => {
    ctx.save();
    rrect(ctx, 18, 18, W - 36, H - 36, R - 10);
    ctx.strokeStyle = color;
    ctx.lineWidth = 0.85 * lw;
    ctx.stroke();
    rrect(ctx, 26, 26, W - 52, H - 52, R - 16);
    ctx.lineWidth = 0.65 * lw;
    ctx.stroke();
    ctx.restore();
  };
  drawBackDoubleHairline(backBase.ctx, C.guilloche, 0.85);
  drawBackDoubleHairline(backMask.ctx, "rgba(255,0,0,0.45)", 0.9);

  const bx = backInk.ctx;
  const sy = 56;
  const sh = 74;
  bx.fillStyle = C.inset;
  bx.fillRect(0, sy, W, sh);
  bx.fillStyle = "rgba(255,255,255,0.06)";
  bx.fillRect(0, sy, W, 1);
  bx.fillRect(0, sy + sh - 1, W, 1);

  if (relTotal) {
    const mine = new Set(card.rel || []);
    const firstIdx = card.rel?.length ? Math.min(...card.rel) : -1;
    const step = (W - 2 * M) / relTotal;
    const bw = Math.max(1.4, step * 0.5);
    for (let i = 0; i < relTotal; i++) {
      const barX = M + i * step + (step - bw) / 2;
      if (mine.has(i)) {
        bx.fillStyle = i === firstIdx ? C.accent : C.bar;
        bx.fillRect(barX, sy + 16, bw, sh - 32);
        backMask.ctx.fillStyle = "rgba(0,255,0,0.75)";
        backMask.ctx.fillRect(barX, sy + 16, bw, sh - 32);
      } else {
        bx.fillStyle = C.borderStrong;
        bx.fillRect(barX, sy + sh - 28, bw, 12);
      }
    }
  }

  const centerY = 324;
  if (apacheFeather) {
    const fh = 198;
    const fw = fh * (218 / 326);
    const fx = 204;
    const fy = centerY - fh * 0.54;

    bx.save();
    bx.shadowColor = "rgba(0, 0, 0, 0.55)";
    bx.shadowBlur = 14;
    bx.shadowOffsetY = 5;
    bx.drawImage(apacheFeather, fx, fy, fw, fh);
    bx.restore();

    if (apacheFeatherMask) {
      backMask.ctx.save();
      backMask.ctx.globalCompositeOperation = "lighter";
      backMask.ctx.drawImage(apacheFeatherMask, fx, fy, fw, fh);
      backMask.ctx.restore();
    }

    const divX = fx + fw + 26;
    const dg = bx.createLinearGradient(divX, centerY - 62, divX, centerY + 52);
    dg.addColorStop(0, "rgba(229, 193, 118, 0)");
    dg.addColorStop(0.5, "rgba(229, 193, 118, 0.65)");
    dg.addColorStop(1, "rgba(229, 193, 118, 0)");
    bx.fillStyle = dg;
    bx.fillRect(divX, centerY - 62, 1.4, 114);

    if (brandMark) {
      const lw = 408;
      const lh = lw * (95.53 / 293.03);
      const lx = divX + 28;
      const ly = centerY - lh * 0.54;
      bx.save();
      bx.globalAlpha = 0.55;
      tintImage(bx, brandMark, lx, ly + 2.5, lw, lh, C.etch);
      bx.restore();
      bx.save();
      bx.globalAlpha = 0.9;
      tintImage(bx, brandMark, lx, ly, lw, lh, C.bar);
      bx.restore();

      backMask.ctx.save();
      backMask.ctx.globalCompositeOperation = "lighter";
      tintImage(backMask.ctx, brandMark, lx, ly, lw, lh, "rgba(255,0,0,1.0)");
      backMask.ctx.restore();
    }
  }

  bx.font = `500 15.5px ${MONO}`;
  bx.fillStyle = C.muted;
  track(
    bx,
    `${card.gh ? "@" + card.login : card.login}  ·  ${(card.role || "CONTRIBUTOR").toUpperCase()}`,
    W * 0.5,
    centerY + 124,
    2.4,
    "center"
  );

  const placesList = (card.places || []).slice(0, 4).map(([p]) => p).join(" · ");
  if (placesList) {
    bx.font = `400 12.5px ${MONO}`;
    bx.fillStyle = C.subtle;
    bx.fillText(clipText(bx, `SHAPED · ${placesList.toUpperCase()}`, W - 2 * M), M, 514);
  }

  bx.fillStyle = C.border;
  bx.fillRect(M, 536, W - 2 * M, 1);
  bx.font = `400 13px ${MONO}`;
  bx.fillStyle = C.subtle;
  bx.fillText("One Layer, All Storage.  ·  opendal.apache.org", M, 574);

  const noText = `NO. ${no4(card.no)}`;
  bx.font = `600 13.5px ${MONO}`;
  bx.fillStyle = C.fg;
  bx.textAlign = "right";
  bx.fillText(noText, W - M, 574);
  bx.fillStyle = C.accent;
  bx.fillRect(W - M - bx.measureText(noText).width - 42, 565, 28, 7);
  bx.textAlign = "left";

  return {
    frontBase: frontBase.canvas,
    frontTopo: frontTopo.canvas,
    frontInk: frontInk.canvas,
    frontMask: frontMask.canvas,
    backBase: backBase.canvas,
    backInk: backInk.canvas,
    backMask: backMask.canvas,
  };
}

export function buildThreeTextures(THREE, card, tier, releaseCount, assets) {
  const c = drawCardCanvases(card, tier, releaseCount, assets);
  const toTex = (canvas, srgb) => {
    const tex = new THREE.CanvasTexture(canvas);
    tex.colorSpace = srgb ? THREE.SRGBColorSpace : THREE.NoColorSpace;
    tex.anisotropy = 8;
    tex.minFilter = THREE.LinearMipmapLinearFilter;
    tex.magFilter = THREE.LinearFilter;
    tex.needsUpdate = true;
    return tex;
  };
  return {
    tBase: toTex(c.frontBase, true),
    tTopo: toTex(c.frontTopo, true),
    tInk: toTex(c.frontInk, true),
    tMask: toTex(c.frontMask, false),
    tBackBase: toTex(c.backBase, true),
    tBackInk: toTex(c.backInk, true),
    tBackMask: toTex(c.backMask, false),
    dispose() {
      this.tBase.dispose();
      this.tTopo.dispose();
      this.tInk.dispose();
      this.tMask.dispose();
      this.tBackBase.dispose();
      this.tBackInk.dispose();
      this.tBackMask.dispose();
    },
  };
}

export function drawRackFrontInto(canvas, card, tier, releaseCount, assets) {
  const c = drawCardCanvases(card, tier, releaseCount, assets);
  canvas.width = W;
  canvas.height = H;
  const ctx = canvas.getContext("2d");
  ctx.clearRect(0, 0, W, H);
  rrect(ctx, 0, 0, W, H, R);
  ctx.clip();
  ctx.drawImage(c.frontBase, 0, 0, W, H);
  ctx.drawImage(c.frontTopo, 0, 0, W, H);
  ctx.drawImage(c.frontInk, 0, 0, W, H);
}
