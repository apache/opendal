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

// The card on its stage: it leans toward the pointer, turns over when
// pressed, and saves as one picture of both sides.
//
// The pose is a small physical model stepped every frame: the tilt and the
// turn are damped springs chasing their targets, so the card settles rather
// than snaps, and the loop sleeps once it is still.
//
// One light hangs above and to the left of the viewer. Each face is shaded
// by how squarely it meets that light (Lambert), and carries a highlight
// where the light would glance off it toward the viewer (a Blinn-Phong lobe,
// drawn as a band because the surface is brushed): tilt the card into the
// light and it brightens and the highlight slides across; turn it and the
// highlight sweeps over. The rims, thin planes at the left and right edges,
// light up as they swing to face the lamp. Under a mouse a soft glow follows
// the pointer, and the terrain layer, set a little deeper than the ink,
// drifts against it (CSS, from --px/--py).

import { W, H, R, composite, render, rrect } from "./card.js";

const DEG = Math.PI / 180;
const unit = (x, y, z) => { const l = Math.hypot(x, y, z); return { x: x / l, y: y / l, z: z / l }; };
const LAMP = unit(-0.38, -0.56, 0.74);                 // toward the light, in screen space (y down)
const HALF = unit(LAMP.x, LAMP.y, LAMP.z + 1);         // halfway between the light and the viewer
const dot = (a, b) => a.x * b.x + a.y * b.y + a.z * b.z;

// a damped spring: x chases target; omega sets the speed, zeta the damping
function spring(omega, zeta) {
  return {
    x: 0, v: 0, target: 0,
    step(dt) {
      const a = -omega * omega * (this.x - this.target) - 2 * zeta * omega * this.v;
      this.v += a * dt;
      this.x += this.v * dt;
      return Math.abs(this.x - this.target) > 0.05 || Math.abs(this.v) > 0.05;
    },
    snap() { this.x = this.target; this.v = 0; },
  };
}

export function mount(btn, { card: c, env, hint, pointerArea = btn, initialBack = false }) {
  const listeners = new AbortController();
  const { signal } = listeners;
  const body = btn.querySelector(".card3d-body");
  const faces = [...btn.querySelectorAll(".card3d-face")].map((f) => ({
    el: f,
    layers: { base: f.querySelector(".l-base"), topo: f.querySelector(".l-topo"), ink: f.querySelector(".l-ink") },
    shade: f.querySelector(".card3d-shade"),
    gloss: f.querySelector(".card3d-gloss"),
    sign: f.classList.contains("is-back") ? -1 : 1,
  }));
  const rims = [...btn.querySelectorAll(".card3d-rim")];
  const shadow = btn.querySelector(".card3d-shadow");
  const reduced = matchMedia("(prefers-reduced-motion: reduce)");
  const finePointer = matchMedia("(hover: hover) and (pointer: fine)");
  const touch = matchMedia("(hover: none)").matches;
  const words = touch
    ? ["Tap the card to turn it over", "Tap the card to turn it back"]
    : ["Click the card to turn it over", "Click the card to turn it back"];

  // ------------------------------------------------------------ drawing
  let width = 0;
  function draw() {
    width = btn.clientWidth;
    if (!width) return;
    btn.style.setProperty("--thick", `${(width * 0.008).toFixed(2)}px`);
    faces.forEach((f, side) => render(f.layers, c, side, env, width));
  }
  draw();
  const resize = new ResizeObserver(() => { if (btn.clientWidth !== width) draw(); });
  resize.observe(btn);
  const theme = new MutationObserver(() => { draw(); pose(); });
  theme.observe(document.documentElement, { attributes: true, attributeFilter: ["data-theme"] });

  // --------------------------------------------------------------- pose
  const tiltX = spring(18, 0.9), tiltY = spring(18, 0.9), turn = spring(9, 0.92);
  let raf = 0, last = 0;
  const flipped = () => turn.target === 180;

  function pose() {
    const ry = (tiltY.x + turn.x) * DEG, rx = tiltX.x * DEG;
    const progress = Math.min(1, Math.max(0, turn.x / 180));
    const lift = Math.sin(progress * Math.PI) * width * 0.08;
    body.style.transform = `translateZ(${lift.toFixed(1)}px) rotateX(${tiltX.x.toFixed(2)}deg) rotateY(${(tiltY.x + turn.x).toFixed(2)}deg)`;
    // the front's normal after rotateX(rx) rotateY(ry); the back's is its opposite
    const n = { x: Math.sin(ry), y: -Math.cos(ry) * Math.sin(rx), z: Math.cos(ry) * Math.cos(rx) };
    btn.dataset.side = n.z >= 0 ? "front" : "back";
    for (const f of faces) {
      const m = { x: n.x * f.sign, y: n.y * f.sign, z: n.z * f.sign };
      // darker the further it turns from the light (none when square to it)
      f.shade.style.opacity = Math.min(0.62, Math.max(0, 1 - Math.max(0, dot(m, LAMP)) / LAMP.z) * 0.62).toFixed(3);
      // the highlight: strongest where the normal meets the half vector;
      // long across the brushing, short along it
      const dx = m.x - HALF.x, dy = m.y - HALF.y;
      f.gloss.style.setProperty("--band-a", (0.42 * Math.exp(-(dx * dx) / 0.035 - (dy * dy) / 0.22)).toFixed(3));
      f.gloss.style.setProperty("--band", `${(50 + f.sign * -dx * 240).toFixed(1)}%`);
    }
    // the rim that faces the viewer, lit by how squarely it meets the lamp
    const rim = n.x > 0 ? { x: -Math.cos(ry), y: 0, z: Math.sin(ry) } : { x: Math.cos(ry), y: 0, z: -Math.sin(ry) };
    const dark = document.documentElement.dataset.theme === "dark";
    const v = Math.round((dark ? 46 : 120) + Math.max(0, dot(rim, LAMP)) * (dark ? 145 : 120));
    for (const r of rims) r.style.background = dark ? `rgb(${v + 8}, ${v + 4}, ${v})` : `rgb(${v}, ${v + 4}, ${v + 9})`;
    shadow.style.transform = `translateY(${(-tiltX.x * 0.6).toFixed(1)}px) scaleX(${Math.max(0.08, Math.abs(Math.cos((turn.x) * DEG))).toFixed(3)})`;
    shadow.style.opacity = (1 - Math.sin(progress * Math.PI) * 0.45).toFixed(3);
  }
  function frame(now) {
    const dt = Math.min(0.032, (now - (last || now)) / 1000) || 0.016;
    last = now;
    const turning = turn.step(dt);
    const tilting = [tiltX.step(dt), tiltY.step(dt)].some(Boolean);
    // the turn is over when it settles, however much the pointer still tilts the card
    if (!turning) btn.classList.remove("turning");
    pose();
    if (turning || tilting) raf = requestAnimationFrame(frame);
    else { raf = 0; last = 0; }
  }
  function wake() { if (!raf) raf = requestAnimationFrame(frame); }

  function turnTo(back) {
    turn.target = back ? 180 : 0;
    btn.setAttribute("aria-pressed", String(back));
    btn.classList.toggle("is-flipped", back);
    if (hint) hint.textContent = words[back ? 1 : 0];
    if (reduced.matches) { turn.snap(); pose(); return; }
    btn.classList.add("turning");
    wake();
  }
  btn.setAttribute("aria-pressed", "false");
  if (hint) hint.textContent = words[0];
  pose();
  if (initialBack) turnTo(true);

  function flip() {
    if (faces.length === 2) turnTo(!flipped());
  }

  // ------------------------------------------------------------ pointer
  pointerArea.addEventListener("pointermove", (e) => {
    if (reduced.matches || !finePointer.matches || e.pointerType !== "mouse") return;
    const r = btn.getBoundingClientRect();
    const px = Math.max(-1, Math.min(1, ((e.clientX - r.left) / r.width) * 2 - 1));
    const py = Math.max(-1, Math.min(1, ((e.clientY - r.top) / r.height) * 2 - 1));
    tiltX.target = -py * 8;
    tiltY.target = px * 11;
    // the drift is in the face's own frame, which the back sees mirrored
    btn.style.setProperty("--px", (flipped() ? -px : px).toFixed(3));
    btn.style.setProperty("--py", py.toFixed(3));
    btn.style.setProperty("--mx", `${((px + 1) * 50).toFixed(1)}%`);
    btn.style.setProperty("--my", `${((py + 1) * 50).toFixed(1)}%`);
    btn.classList.add("lit");
    wake();
  }, { signal });
  pointerArea.addEventListener("pointerleave", () => {
    tiltX.target = tiltY.target = 0;
    btn.style.setProperty("--px", 0);
    btn.style.setProperty("--py", 0);
    btn.classList.remove("lit");
    wake();
  }, { signal });

  // ------------------------------------------------------------- saving
  // both faces, one above the other, on the page's own ground
  async function save(filename) {
    const k = 2, pad = 80, gap = 56;
    const out = document.createElement("canvas");
    out.width = (W + pad * 2) * k;
    out.height = (H * 2 + gap + pad * 2) * k;
    const x = out.getContext("2d");
    x.scale(k, k);
    const dark = document.documentElement.dataset.theme === "dark";
    x.fillStyle = dark ? "#0a0d11" : "#f6f8fa";
    x.fillRect(0, 0, W + pad * 2, H * 2 + gap + pad * 2);
    for (const side of [0, 1]) {
      const y = pad + side * (H + gap);
      x.save();
      x.shadowColor = dark ? "rgba(0,0,0,.6)" : "rgba(10,13,17,.22)";
      x.shadowBlur = 60;
      x.shadowOffsetY = 28;
      rrect(x, pad, y, W, H, R);
      x.fillStyle = dark ? "#0a0d11" : "#d4dbe3";
      x.fill();
      x.restore();
      x.drawImage(composite(c, side, env, k), pad, y, W, H);
    }
    x.fillStyle = dark ? "#a1acb9" : "#475569";
    x.font = "20px system-ui, sans-serif";
    x.textAlign = "center";
    x.fillText("opendal.apache.org/community/contributors/" + c.id, W / 2 + pad, H * 2 + gap + pad * 1.57, W);
    const blob = await new Promise((done) => out.toBlob(done, "image/png"));
    if (!blob) return;
    const a = Object.assign(document.createElement("a"), { href: URL.createObjectURL(blob), download: filename });
    document.body.appendChild(a);
    a.click();
    a.remove();
    setTimeout(() => URL.revokeObjectURL(a.href), 4000);
  }

  function destroy() {
    listeners.abort();
    theme.disconnect();
    resize.disconnect();
    cancelAnimationFrame(raf);
  }

  return { redraw: draw, flip, save, destroy, el: btn, get flipped() { return flipped(); } };
}
