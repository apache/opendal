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

// What both pages share: small helpers, tooltips, roving focus, and the bar
// that floats at the bottom to take the reader back (to the top, or to
// wherever they jumped from).

export const esc = (s) => String(s).replace(/[&<>"]/g, (ch) => ({ "&": "&amp;", "<": "&lt;", ">": "&gt;", '"': "&quot;" })[ch]);
export const month = (t) => new Date(t * 1000).toLocaleString("en", { month: "short", year: "numeric", timeZone: "UTC" });
export const plural = (n, w) => `${n.toLocaleString("en")} ${w}${n === 1 ? "" : "s"}`;
export const no4 = (n) => String(n).padStart(4, "0");
export const reduced = () => matchMedia("(prefers-reduced-motion: reduce)").matches;
// smooth scrolling, unless the reader asked for less motion or no one is looking
export const behavior = () => (reduced() || document.hidden ? "auto" : "smooth");

// restart a one-shot CSS animation on an element
export function pulse(el, cls, ms) {
  el.classList.remove(cls);
  void el.offsetWidth;
  el.classList.add(cls);
  setTimeout(() => el.classList.remove(cls), ms);
}

// a label over whatever the pointer or focus is on, inside `host`
export function tooltip(host, text) {
  const tip = document.createElement("div");
  tip.className = "tip";
  host.appendChild(tip);
  const show = (e) => {
    const el = e.target.closest("[data-tip]");
    const html = el && text(el);
    if (!html) return tip.classList.remove("on");
    tip.innerHTML = html;
    const r = el.getBoundingClientRect(), h = host.getBoundingClientRect();
    tip.style.left = `${Math.max(80, Math.min(h.width - 80, r.left - h.left + r.width / 2))}px`;
    tip.style.top = `${r.top - h.top}px`;
    tip.classList.add("on");
  };
  const hide = () => tip.classList.remove("on");
  host.addEventListener("pointerover", show);
  host.addEventListener("focusin", show);
  host.addEventListener("pointerleave", hide);
  host.addEventListener("focusout", hide);
}

// The way back. `leave(from)` records a jump made from `from` ({ el, label,
// y }, taken before the page moved); the bar then offers "Back to <label>",
// which returns to that exact scroll position and puts focus back.
export function backbar(root, showAfter, signal) {
  const bar = document.createElement("div");
  bar.className = "float";
  bar.setAttribute("role", "navigation");
  bar.setAttribute("aria-label", "Back");
  bar.innerHTML = `<button type="button" class="float-btn float-back" hidden><span aria-hidden="true">↑</span><span></span></button><button type="button" class="float-btn float-top"><span aria-hidden="true">↑</span><span>Top</span></button>`;
  root.appendChild(bar);
  const back = bar.querySelector(".float-back"), top = bar.querySelector(".float-top");
  let from = null, ticking = false;
  const place = () => {
    ticking = false;
    bar.classList.toggle("on", !!from || window.scrollY > showAfter());
  };
  back.addEventListener("click", () => {
    const f = from;
    from = null;
    back.hidden = true;
    bar.classList.remove("has-back");
    place();
    if (!f) return;
    window.scrollTo({ top: f.y, behavior: behavior() });
    if (f.el.isConnected) {
      f.el.focus({ preventScroll: true });
      pulse(f.el, "here", 1600);
    }
  });
  top.addEventListener("click", () => window.scrollTo({ top: 0, behavior: behavior() }));
  window.addEventListener("scroll", () => { if (!ticking) { ticking = true; requestAnimationFrame(place); } }, { passive: true, signal });
  place();
  return {
    leave(f) {
      if (!f) return;
      from = f;
      back.lastElementChild.textContent = `Back to ${f.label}`;
      back.hidden = false;
      bar.classList.add("has-back");
      place();
    },
  };
}

export const here = (el, label) => ({ el, label, y: window.scrollY });

// the URL's #fragment, decoded; a malformed one ("#100%") counts as none
export function fragment() {
  try {
    return decodeURIComponent(location.hash.slice(1));
  } catch {
    return "";
  }
}

// One tab stop for a crowd of small controls (a roving tabindex): Tab lands
// on one item, the arrow keys move between them, Home and End jump to the
// ends. `pos(el)` gives [row, column] for a grid; without it the items form
// one row in document order. `start` picks the first stop.
export function rove(host, selector, { pos, start } = {}) {
  const items = () => [...host.querySelectorAll(selector)];
  let current = null;
  const choose = (el, focus) => {
    if (current) current.tabIndex = -1;
    current = el;
    el.tabIndex = 0;
    if (focus) el.focus();
  };
  const all = items();
  for (const el of all) el.tabIndex = -1;
  if (all.length) choose(start ? start(all) : all[0]);
  host.addEventListener("focusin", (e) => { const el = e.target.closest(selector); if (el && el !== current) choose(el); });
  host.addEventListener("keydown", (e) => {
    const el = e.target.closest(selector);
    if (!el || !["ArrowLeft", "ArrowRight", "ArrowUp", "ArrowDown", "Home", "End"].includes(e.key)) return;
    const list = items();
    let next;
    if (!pos) {
      const i = list.indexOf(el);
      next = { ArrowLeft: list[i - 1], ArrowUp: list[i - 1], ArrowRight: list[i + 1], ArrowDown: list[i + 1], Home: list[0], End: list[list.length - 1] }[e.key];
    } else {
      const [r, col] = pos(el);
      const row = (n) => list.filter((x) => pos(x)[0] === n).sort((a, b) => pos(a)[1] - pos(b)[1]);
      const same = row(r);
      if (e.key === "ArrowLeft") next = same.filter((x) => pos(x)[1] < col).pop();
      else if (e.key === "ArrowRight") next = same.find((x) => pos(x)[1] > col);
      else if (e.key === "Home") next = same[0];
      else if (e.key === "End") next = same[same.length - 1];
      else {
        // up or down: the nearest month in the next row that has any
        const rows = [...new Set(list.map((x) => pos(x)[0]))].sort((a, b) => a - b);
        const target = rows[rows.indexOf(r) + (e.key === "ArrowUp" ? -1 : 1)];
        if (target != null) next = row(target).reduce((best, x) => (!best || Math.abs(pos(x)[1] - col) < Math.abs(pos(best)[1] - col) ? x : best), null);
      }
    }
    if (next) { e.preventDefault(); choose(next, true); }
  });
}

// after a jump, take keyboard focus along without scrolling again
export function focusOn(el) {
  if (!el.hasAttribute("tabindex")) el.tabIndex = -1;
  el.focus({ preventScroll: true });
}

// Follow links to other pages of the site without a full page load:
// `navigate` is the router's. Links that open elsewhere are left alone.
export function spa(root, navigate, signal) {
  root.addEventListener("click", (e) => {
    const a = e.target.closest("a[href]");
    if (!a || e.defaultPrevented || e.button || e.metaKey || e.ctrlKey || e.shiftKey || e.altKey || a.target) return;
    const url = new URL(a.href, location.href);
    if (url.origin !== location.origin || url.pathname === location.pathname) return;
    e.preventDefault();
    navigate(url.pathname + url.search + url.hash);
  }, { signal });
}
