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

// A contributor's card, drawn on canvas.
//
// Built from the OpenDAL design system (website/DESIGN_SYSTEM.md): the dark
// ink ramp, one precise-blue accent, the solid bar from the wordmark, system
// type with monospace for labels and figures, the faint blueprint grid.
//
// Each face is three layers, as OpenDAL is layered: the body; the owner's
// terrain (contour lines grown from their id, with summits named after the
// places in the code they changed most, e.g. "S3 412"); and the ink. The
// back carries the release stripe (a bar for every release, solid where
// they are credited), their latest changes and the places they shaped.
//
//   ready(src)                         resolves when the mark is loaded
//   face(src)                          -> Promise<canvas|null>, square
//   render(layers, card, side, env, w) draw into { base, topo, ink }
//   composite(card, side, env, k)      -> one flattened canvas
//
// env: { releases, face, name, github }

const W = 1000, H = 631, R = 32, M = 64;
const SANS = 'system-ui, -apple-system, BlinkMacSystemFont, "Segoe UI", Roboto, "Helvetica Neue", Arial, "Noto Sans", "PingFang SC", "Hiragino Sans", "Microsoft YaHei", sans-serif';
const MONO = 'ui-monospace, "SF Mono", SFMono-Regular, "Cascadia Code", "JetBrains Mono", "Roboto Mono", Menlo, Consolas, "Liberation Mono", monospace';
// the website's dark roles (--odl-*): the card is a dark object in either theme
const C = {
  bg: "#0a0d11", surface: "#11161c", surface2: "#161c24", inset: "#06080b",
  fg: "#e7ebf0", strong: "#f6f8fa", muted: "#9aa6b3", subtle: "#76828f",
  border: "#242c35", borderStrong: "#313b46", bar: "#f6f8fa", accent: "#85a9ff",
};
const LABEL_TRACK = 0.12; // --odl-tracking-label, in ems
const WIDE = /[　-鿿가-힯＀-￯]/; // scripts set without tracking or capitals
const no4 = (n) => String(n).padStart(4, "0");

// ------------------------------------------------------------- drawing
// FNV-1a over the string seeds mulberry32: the same id, the same card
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
export function rrect(x, px, py, pw, ph, r) {
  x.beginPath();
  if (x.roundRect) x.roundRect(px, py, pw, ph, r);
  else { // older engines
    x.moveTo(px + r, py); x.lineTo(px + pw - r, py); x.quadraticCurveTo(px + pw, py, px + pw, py + r);
    x.lineTo(px + pw, py + ph - r); x.quadraticCurveTo(px + pw, py + ph, px + pw - r, py + ph);
    x.lineTo(px + r, py + ph); x.quadraticCurveTo(px, py + ph, px, py + ph - r);
    x.lineTo(px, py + r); x.quadraticCurveTo(px, py, px + r, py); x.closePath();
  }
}
const upper = (s) => (WIDE.test(s) ? s : s.toUpperCase());
const bump = (px, s) => (WIDE.test(s) ? Math.round(px * 1.2) : px); // wide scripts read small
// Text with tracking (px between glyphs; negative tightens). Uses the
// context's own letterSpacing where there is one, glyph by glyph if not.
// Returns the drawn width; `measure` only measures.
function track(x, s, px, py, gap, align, measure) {
  if (WIDE.test(s)) gap = 0;
  const native = "letterSpacing" in x;
  let w;
  if (native) {
    x.letterSpacing = `${gap}px`;
    w = x.measureText(s).width - (s.length ? gap : 0);
  } else {
    w = [...s].reduce((sum, ch) => sum + x.measureText(ch).width, 0) + gap * Math.max(0, [...s].length - 1);
  }
  if (!measure) {
    const start = align === "right" ? px - w : align === "center" ? px - w / 2 : px;
    const was = x.textAlign;
    x.textAlign = "left";
    if (native || !gap) x.fillText(s, start, py);
    else { let at = start; for (const ch of s) { x.fillText(ch, at, py); at += x.measureText(ch).width + gap; } }
    x.textAlign = was;
  }
  if (native) x.letterSpacing = "0px";
  return w;
}
// cut to fit `max`, with an ellipsis, by halving
function clip(x, s, max) {
  if (x.measureText(s).width <= max) return s;
  const g = [...s];
  let lo = 0, hi = g.length;
  while (lo < hi) {
    const mid = (lo + hi + 1) >> 1;
    if (x.measureText(g.slice(0, mid).join("") + "…").width <= max) lo = mid; else hi = mid - 1;
  }
  return g.slice(0, lo).join("").trimEnd() + "…";
}
// set into the surface: a dark shadow below, then the ink
function inset(x, paint, ink) {
  x.save();
  x.shadowColor = "rgba(0,0,0,0.85)";
  x.shadowOffsetY = 1.5;
  x.shadowBlur = 1.5;
  x.fillStyle = ink;
  paint();
  x.restore();
}
// a monospace label in capitals at the website's label tracking
function label(x, s, px, py, size, color, align) {
  x.font = `500 ${bump(size, s)}px ${MONO}`;
  x.fillStyle = color;
  return track(x, upper(s), px, py, size * LABEL_TRACK, align);
}
// the website's eyebrow: a small accent bar, then a label
function eyebrow(x, s, px, py, align) {
  const size = 12, bw = 24, bh = 8, gap = 12;
  x.font = `500 ${size}px ${MONO}`;
  const w = track(x, upper(s), 0, 0, size * LABEL_TRACK, "left", true);
  const left = align === "right" ? px - w - gap - bw : px;
  x.fillStyle = C.accent;
  x.fillRect(left, py - bh - 1, bw, bh);
  label(x, s, left + bw + gap, py, size, C.muted);
}
// an image recoloured to one ink
function tint(x, im, px, py, pw, ph, ink) {
  if (!im) return;
  const k = 3, o = document.createElement("canvas");
  o.width = Math.ceil(pw * k); o.height = Math.ceil(ph * k);
  const ox = o.getContext("2d");
  ox.drawImage(im, 0, 0, o.width, o.height);
  ox.globalCompositeOperation = "source-in";
  ox.fillStyle = ink;
  ox.fillRect(0, 0, o.width, o.height);
  x.drawImage(o, px, py, pw, ph);
}
// an offscreen canvas at the same pixel density as `x`
function offscreen(x) {
  const k = x.getTransform().a || 1, o = document.createElement("canvas");
  o.width = Math.round(W * k); o.height = Math.round(H * k);
  const ox = o.getContext("2d");
  ox.setTransform(k, 0, 0, k, 0, 0);
  return o;
}
function blit(x, o) {
  x.save();
  x.setTransform(1, 0, 0, 1, 0, 0);
  x.drawImage(o, 0, 0);
  x.restore();
}

// -------------------------------------------------------------- assets
function image(src) {
  return new Promise((done) => {
    const im = new Image();
    im.decoding = "async";
    im.onload = () => done(im);
    im.onerror = () => done(null);
    im.src = src;
  });
}
// the project's mark (the dark wordmark), from the site's own logo file
let mark = null, marked = null;
export function ready(src) {
  if (!marked) marked = image(src).then((im) => { mark = im; });
  return marked;
}
// their picture, cropped square (pictures are served with the site)
const faces = new Map();
export function face(src) {
  if (!src) return Promise.resolve(null);
  if (!faces.has(src)) faces.set(src, image(src).then((im) => {
    if (!im) return null;
    const s = 256, o = document.createElement("canvas");
    o.width = o.height = s;
    const k = Math.min(im.naturalWidth, im.naturalHeight);
    o.getContext("2d").drawImage(im, (im.naturalWidth - k) / 2, (im.naturalHeight - k) / 2, k, k, 0, 0, s, s);
    return o;
  }));
  return faces.get(src);
}

// ------------------------------------------------------------- terrain
// value noise on a seeded lattice, a few octaves of it, and a massif for
// each place they worked most, so its summit sits where it is named
function terrain(c) {
  const rand = rng("terrain/" + c.id);
  const G = 24, lat = [];
  for (let i = 0; i < G * G; i++) lat.push(rand());
  const at = (i, j) => lat[((j % G) + G) % G * G + ((i % G) + G) % G];
  const sstep = (t) => t * t * (3 - 2 * t);
  const noise = (u, v) => {
    const i = Math.floor(u), j = Math.floor(v), fu = sstep(u - i), fv = sstep(v - j);
    const a = at(i, j), b = at(i + 1, j), cc = at(i, j + 1), d = at(i + 1, j + 1);
    return a + (b - a) * fu + (cc - a) * fv + (a - b - cc + d) * fu * fv;
  };
  const ox = rand() * 50, oy = rand() * 50;
  // a little domain warp, so ridges wander as real ones do
  const fbm = (x, y) => {
    const wx = x + 90 * (noise(ox + 7 + x * 1.3 / W, oy + y * 1.3 / W) - 0.5);
    const wy = y + 90 * (noise(ox + y * 1.3 / W, oy + 11 + x * 1.3 / W) - 0.5);
    let s = 0, amp = 0.5, f = 3.4 / W;
    for (let o = 0; o < 5; o++) { s += amp * noise(ox + wx * f, oy + wy * f); f *= 2.07; amp *= 0.48; }
    return s;
  };
  const places = (c.places && c.places.length ? c.places : Object.entries(c.areas || { core: 1 }).sort((a, b) => b[1] - a[1]))
    .slice(0, 3);
  const peaks = [];
  const top = places.length ? places[0][1] : 1;
  for (let k = 0; k < Math.max(2, places.length); k++) {
    let best = null;
    for (let tries = 0; tries < 40; tries++) {
      const px = W * (0.54 + rand() * 0.36), py = H * (0.22 + rand() * 0.38);
      const clear = Math.min(Infinity, ...peaks.map((p) => Math.hypot(p.x - px, (p.y - py) * 1.3)));
      if (!best || clear > best.clear) best = { x: px, y: py, clear };
      if (clear > 190) break;
    }
    const pl = places[k];
    const weight = pl ? 0.5 + 0.5 * Math.sqrt(pl[1] / top) : 0.3 + rand() * 0.2;
    peaks.push({ x: best.x, y: best.y, r: 58 + 52 * weight + rand() * 20, h: 0.5 * weight + 0.24, s: 0.75 + rand() * 0.5, name: pl ? pl[0] : null, n: pl ? pl[1] : 0 });
  }
  const f = (x, y) => {
    let v = fbm(x, y) * 0.62;
    for (const p of peaks) {
      const d2 = ((x - p.x) ** 2 / p.s + ((y - p.y) ** 2) * p.s * 1.1) / (p.r * p.r);
      v += p.h * Math.exp(-d2);
    }
    return v + 0.05 * (x / W);
  };
  // climb from where each summit was meant to be to where it is, but not
  // so far it walks onto another's
  for (const p of peaks) {
    const reach = p.r * 0.5;
    let x = p.x, y = p.y, z = f(x, y);
    for (let step = 6; step >= 0.5; step /= 2) {
      for (let moved = true, guard = 0; moved && guard < 80; guard++) {
        moved = false;
        for (const [dx, dy] of [[1, 0], [-1, 0], [0, 1], [0, -1], [1, 1], [-1, -1], [1, -1], [-1, 1]]) {
          const nx = x + dx * step, ny = y + dy * step;
          if (Math.hypot(nx - p.x, ny - p.y) > reach) continue;
          const nz = f(nx, ny);
          if (nz > z) { z = nz; x = nx; y = ny; moved = true; break; }
        }
      }
    }
    p.x = x; p.y = y;
  }
  return { f, peaks };
}

// marching squares over the field, one path per level
function contours(x, field, opts) {
  const S = 7, GX = Math.ceil(W / S) + 1, GY = Math.ceil(H / S) + 1;
  const v = new Float32Array(GX * GY);
  let lo = Infinity, hi = -Infinity;
  for (let j = 0; j < GY; j++) for (let i = 0; i < GX; i++) {
    const px = opts.mirror ? W - i * S : i * S;
    const z = field.f(px, j * S);
    v[j * GX + i] = z;
    if (z < lo) lo = z;
    if (z > hi) hi = z;
  }
  const N = 32;
  for (let l = 1; l < N; l++) {
    const t = lo + (hi - lo) * (l / N);
    const index = l % 5 === 0;
    x.beginPath();
    for (let j = 0; j < GY - 1; j++) for (let i = 0; i < GX - 1; i++) {
      const a = v[j * GX + i], b = v[j * GX + i + 1], cc = v[(j + 1) * GX + i + 1], d = v[(j + 1) * GX + i];
      const k = (a > t) | ((b > t) << 1) | ((cc > t) << 2) | ((d > t) << 3);
      if (k === 0 || k === 15) continue;
      const X = i * S, Y = j * S;
      const e = [
        [X + S * (t - a) / (b - a), Y],
        [X + S, Y + S * (t - b) / (cc - b)],
        [X + S * (t - d) / (cc - d), Y + S],
        [X, Y + S * (t - a) / (d - a)],
      ];
      const seg = (p, q) => { x.moveTo(e[p][0], e[p][1]); x.lineTo(e[q][0], e[q][1]); };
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
    const lift = l / N;
    x.strokeStyle = index
      ? `rgba(231,235,240,${(0.12 + 0.07 * lift) * opts.alpha})`
      : `rgba(231,235,240,${(0.04 + 0.035 * lift) * opts.alpha})`;
    x.lineWidth = index ? 1.1 : 0.8;
    x.stroke();
  }
}

// --------------------------------------------------------------- faces
// the body: the dark ink ramp lit a little from above, the website's
// blueprint grid washed out from the top right, a fine bevel at the edge
function body(x) {
  rrect(x, 0, 0, W, H, R);
  x.clip();
  const g = x.createLinearGradient(0, 0, W * 0.6, H);
  g.addColorStop(0, C.surface2);
  g.addColorStop(0.55, C.surface);
  g.addColorStop(1, C.bg);
  x.fillStyle = g;
  x.fillRect(0, 0, W, H);
  const o = offscreen(x), ox = o.getContext("2d");
  ox.fillStyle = "rgba(255,255,255,0.05)";
  for (let gx = 0; gx <= W; gx += 44) ox.fillRect(gx, 0, 1, H);
  for (let gy = 0; gy <= H; gy += 44) ox.fillRect(0, gy, W, 1);
  ox.globalCompositeOperation = "destination-in";
  const wash = ox.createRadialGradient(W * 0.7, 0, 0, W * 0.7, 0, W * 0.95);
  wash.addColorStop(0, "#000");
  wash.addColorStop(0.72, "rgba(0,0,0,0)");
  ox.fillStyle = wash;
  ox.fillRect(0, 0, W, H);
  blit(x, o);
  const fall = x.createRadialGradient(W * 0.5, H * 0.45, H * 0.3, W * 0.5, H * 0.5, W * 0.75);
  fall.addColorStop(0, "rgba(0,0,0,0)");
  fall.addColorStop(1, "rgba(0,0,0,0.32)");
  x.fillStyle = fall;
  x.fillRect(0, 0, W, H);
  rrect(x, 1, 1, W - 2, H - 2, R - 1);
  x.strokeStyle = "rgba(246,248,250,0.07)";
  x.lineWidth = 1.5;
  x.stroke();
}

// the terrain, faded away from where the type sits; the back shows the
// same land from behind, mirrored and fainter
function land(x, c, back) {
  const o = offscreen(x), ox = o.getContext("2d");
  const field = terrain(c);
  contours(ox, field, { alpha: back ? 0.45 : 1, mirror: back });
  ox.globalCompositeOperation = "destination-in";
  const g = back ? ox.createLinearGradient(W, 0, 0, 0) : ox.createLinearGradient(0, 0, W, 0);
  const stops = back ? [[0, 0.9], [0.55, 0.3], [1, 0.1]] : [[0, 0], [0.32, 0.05], [0.62, 1], [1, 1]];
  for (const [at, a] of stops) g.addColorStop(at, `rgba(0,0,0,${a})`);
  ox.fillStyle = g;
  ox.fillRect(0, 0, W, H);
  x.save();
  rrect(x, 0, 0, W, H, R);
  x.clip();
  blit(x, o);
  x.restore();
  if (!back) summits(x, field.peaks);
}

// each summit as a map marks one: a triangle, the place, its height (the
// changes landed there). A label that would collide moves round its mark.
function summits(x, peaks) {
  const used = [];
  const free = (b) => !used.some((u) => b.x < u.x + u.w && b.x + b.w > u.x && b.y < u.y + u.h && b.y + b.h > u.y);
  x.save();
  for (const p of peaks) {
    if (!p.name) continue;
    const name = upper(p.name), n = String(p.n);
    x.font = `500 ${bump(12, p.name)}px ${MONO}`;
    const nw = track(x, name, 0, 0, 12 * LABEL_TRACK, "left", true);
    x.font = `400 11px ${MONO}`;
    const w = nw + 8 + x.measureText(n).width;
    const tri = { x: p.x - 7, y: p.y - 7, w: 14, h: 13 };
    const spot = [[p.x + 13, p.y + 4], [p.x - 13 - w, p.y + 4], [p.x - w / 2, p.y - 14], [p.x - w / 2, p.y + 24]]
      .map(([sx, sy]) => ({ sx, sy, box: { x: sx - 4, y: sy - 13, w: w + 8, h: 17 } }))
      .find((s) => s.sx > M && s.sx + w < W - 36 && free(s.box) && free(tri));
    x.fillStyle = C.accent;
    x.beginPath();
    x.moveTo(p.x, p.y - 5.5); x.lineTo(p.x + 5.2, p.y + 3.5); x.lineTo(p.x - 5.2, p.y + 3.5);
    x.fill();
    used.push(tri);
    if (!spot) continue;
    used.push(spot.box);
    x.font = `500 ${bump(12, p.name)}px ${MONO}`;
    x.fillStyle = "rgba(231,235,240,0.86)";
    track(x, name, spot.sx, spot.sy, 12 * LABEL_TRACK);
    x.font = `400 11px ${MONO}`;
    x.fillStyle = "rgba(154,166,179,0.75)";
    x.fillText(n, spot.sx + nw + 8, spot.sy);
  }
  x.restore();
}

// the project: its logo (the dark wordmark, solid bar with APACHE cut out),
// or its name in plain type if the logo could not be loaded
function brand(x, env) {
  if (mark) return tint(x, mark, M, 56, 148, 148 * (95.53 / 293.03), C.bar);
  const name = env.name || "Apache OpenDAL";
  x.font = `600 24px ${SANS}`;
  x.fillStyle = C.strong;
  track(x, name, M, 90, -0.4);
}

function front(L, c, env) {
  const x = L.ink;
  L.base.save(); body(L.base); L.base.restore();
  L.topo.save(); land(L.topo, c, false); L.topo.restore();

  x.save();
  rrect(x, 0, 0, W, H, R);
  x.clip();
  brand(x, env);
  eyebrow(x, "Contributor", W - M, 84, "right");

  // the picture sits where a chip would
  const ax = M, ay = 168, as = 84;
  x.save();
  rrect(x, ax, ay, as, as, 10);
  x.clip();
  x.fillStyle = C.surface2;
  x.fillRect(ax, ay, as, as);
  if (env.face) x.drawImage(env.face, ax, ay, as, as);
  else {
    x.fillStyle = C.muted;
    x.font = `600 36px ${MONO}`;
    x.textAlign = "center";
    x.fillText([...c.name][0].toUpperCase(), ax + as / 2, ay + as / 2 + 13);
  }
  x.restore();
  rrect(x, ax + 0.5, ay + 0.5, as - 1, as - 1, 10);
  x.strokeStyle = C.borderStrong;
  x.lineWidth = 1;
  x.stroke();

  // the number
  x.font = `400 34px ${MONO}`;
  inset(x, () => x.fillText("No.", M, 352), C.subtle);
  x.font = `600 40px ${MONO}`;
  inset(x, () => track(x, no4(c.no), M + 82, 352, 10), C.strong);

  // the name as a heading (700, tracked tight), the title beneath it
  let size = 46, name = c.name;
  const tight = () => -0.022 * size;
  x.font = `700 ${size}px ${SANS}`;
  while (size > 26 && track(x, name, 0, 0, tight(), "left", true) > W - 2 * M) x.font = `700 ${(size -= 2)}px ${SANS}`;
  if (track(x, name, 0, 0, tight(), "left", true) > W - 2 * M) name = clip(x, name, W - 2 * M);
  inset(x, () => track(x, name, M, 432, tight()), C.strong);
  x.font = `400 ${bump(22, c.role)}px ${SANS}`;
  x.fillStyle = C.muted;
  x.fillText(clip(x, c.role, W - 2 * M), M, 470);

  // the stats strip, as the website's hero has one: a hairline, figures
  // in mono, small labels under them
  x.fillStyle = C.border;
  x.fillRect(M, 508, W - 2 * M, 1);
  const d = new Date(c.since.t * 1000);
  const since = `${c.since.v ? c.since.v + " · " : ""}${String(d.getUTCMonth() + 1).padStart(2, "0")}/${String(d.getUTCFullYear() % 100).padStart(2, "0")}`;
  // since, then the two figures that say most about them, whatever they did
  const figures = [[c.n, "Releases"], [c.c, "Commits"], [c.r || 0, "Reviews"], [c.i || 0, "Issues"], [c.q || 0, "Discussions"]]
    .filter(([n]) => n).slice(0, 2).map(([n, l], i) => [n.toLocaleString("en"), l, i ? 0 : 80]);
  let at = M;
  for (const [v, l, min] of [[since, "Since", 130], ...figures]) {
    x.font = `600 19px ${MONO}`;
    x.fillStyle = C.fg;
    x.fillText(v, at, 550);
    const w = x.measureText(v).width;
    x.font = `400 13px ${SANS}`;
    x.fillStyle = C.subtle;
    x.fillText(l, at, 576);
    at += Math.max(w, min) + 48;
  }
  x.textAlign = "right";
  x.font = `500 17px ${MONO}`;
  x.fillStyle = C.muted;
  x.fillText(clip(x, c.gh ? "@" + c.login : c.login, 230), W - M, 550);
  x.font = `400 13px ${SANS}`;
  x.fillStyle = C.subtle;
  x.fillText(c.gh ? "GitHub" : "Commit author", W - M, 576);
  x.restore();
}

// the back's layout
const STRIPE = { y: 56, h: 84 }, LINES = { y: 284, step: 44, n: 4, col: 120 };

function back(L, c, env) {
  const x = L.ink;
  L.base.save(); body(L.base); L.base.restore();
  L.topo.save(); land(L.topo, c, true); L.topo.restore();

  x.save();
  rrect(x, 0, 0, W, H, R);
  x.clip();
  // the stripe: every release, a bar each; theirs solid, their first in
  // the accent, the rest short and dim
  const { y: sy, h: sh } = STRIPE;
  x.fillStyle = C.inset;
  x.fillRect(0, sy, W, sh);
  x.fillStyle = "rgba(246,248,250,0.05)";
  x.fillRect(0, sy, W, 1);
  x.fillRect(0, sy + sh - 1, W, 1);
  const rels = env.releases || [];
  if (rels.length) {
    const mine = new Set(c.rel), first = c.rel.length ? Math.min(...c.rel) : -1;
    const step = (W - 2 * M) / rels.length, bw = Math.max(1.4, step * 0.5);
    rels.forEach((_, i) => {
      const bx = M + i * step + (step - bw) / 2;
      if (mine.has(i)) { x.fillStyle = i === first ? C.accent : C.bar; x.fillRect(bx, sy + 18, bw, sh - 36); }
      else { x.fillStyle = C.borderStrong; x.fillRect(bx, sy + sh - 32, bw, 14); }
    });
    const year = (r) => new Date(r.t * 1000).getUTCFullYear();
    const a = rels[0], z = rels[rels.length - 1];
    x.font = `400 12px ${MONO}`;
    x.fillStyle = C.subtle;
    x.fillText(`${a.v} · ${year(a)}`, M, sy + sh + 28);
    x.textAlign = "right";
    x.fillText(`${z.v} · ${year(z)}`, W - M, sy + sh + 28);
    x.textAlign = "left";
    label(x, `${c.n} of ${rels.length} releases`, W / 2, sy + sh + 28, 11, C.muted, "center");
  }

  // their latest changes; or, for someone whose contributions are not
  // code, their latest reviews, issues and discussions
  const code = (c.lines || []).length > 0;
  const TAG = { review: "review", issue: "issue", discussion: "started", answer: "answered" };
  const rows = code ? c.lines : (c.acts || []).map((a) => ({ v: TAG[a.k], s: `#${a.n}`, t: a.t }));
  eyebrow(x, code ? "Latest changes" : "Latest contributions", M, 236);
  const lines = rows.slice(0, LINES.n);
  lines.forEach((l, i) => {
    const y = LINES.y + i * LINES.step;
    x.font = `400 14px ${MONO}`;
    x.fillStyle = C.subtle;
    x.fillText(l.v, M, y);
    let px = M + LINES.col, room = W - 2 * M - LINES.col;
    const scope = l.s || l.ty;
    if (scope) {
      x.font = `400 15px ${MONO}`;
      const s = clip(x, scope, Math.min(room * 0.4, 230));
      x.fillText(s, px, y);
      const sw = x.measureText(s).width + 12;
      px += sw; room -= sw;
    }
    x.font = `400 19px ${SANS}`;
    x.fillStyle = C.fg;
    x.fillText(clip(x, l.t, room), px, y);
  });
  const more = (code ? c.total || c.lines.length : rows.length) - lines.length;
  if (more > 0) {
    x.font = `400 14px ${MONO}`;
    x.fillStyle = C.subtle;
    x.fillText(`+ ${more.toLocaleString("en")} more`, M + LINES.col, LINES.y + lines.length * LINES.step - 6);
  }

  // the places they shaped, as the website's chips
  const places = (c.places || []).slice(0, 6);
  if (places.length) {
    label(x, "Shaped", M, 512, 11, C.subtle);
    x.font = `400 14px ${MONO}`;
    let px = M + LINES.col;
    for (const [name] of places) {
      const w = x.measureText(name).width + 22;
      if (px + w > W - M) break;
      rrect(x, px + 0.5, 490.5, w - 1, 31, 5);
      x.fillStyle = C.bg; x.fill();
      x.strokeStyle = C.border; x.lineWidth = 1; x.stroke();
      x.fillStyle = C.fg;
      x.fillText(name, px + 11, 511);
      px += w + 8;
    }
  }

  // the foot: where it all lives, the number, the bar as a hallmark
  x.fillStyle = C.border;
  x.fillRect(M, 548, W - 2 * M, 1);
  x.font = `400 14px ${MONO}`;
  x.fillStyle = C.subtle;
  x.fillText((env.github || "github.com/apache/opendal").replace(/^https?:\/\//, ""), M, 584);
  const no = `No. ${no4(c.no)}`;
  x.font = `600 14px ${MONO}`;
  x.fillStyle = C.fg;
  x.textAlign = "right";
  x.fillText(no, W - M, 584);
  x.fillStyle = C.bar;
  x.fillRect(W - M - x.measureText(no).width - 44, 575, 30, 8);
  x.restore();
}

const draw = (L, c, side, env) => (side ? back : front)(L, c, env || {});

export function render(layers, c, side, env, width) {
  const k = (width / W) * (window.devicePixelRatio || 1);
  const L = {};
  for (const name of ["base", "topo", "ink"]) {
    const cv = layers[name];
    cv.width = Math.round(W * k);
    cv.height = Math.round(H * k);
    L[name] = cv.getContext("2d");
    L[name].setTransform(k, 0, 0, k, 0, 0);
  }
  draw(L, c, side, env);
}

export function composite(c, side, env, k) {
  const o = document.createElement("canvas");
  o.width = Math.round(W * k); o.height = Math.round(H * k);
  const x = o.getContext("2d");
  x.setTransform(k, 0, 0, k, 0, 0);
  draw({ base: x, topo: x, ink: x }, c, side, env);
  return o;
}

export { W, H, R };
