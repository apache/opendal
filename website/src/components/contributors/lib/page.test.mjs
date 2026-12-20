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

import assert from "node:assert/strict";
import { test } from "node:test";
import { mount } from "./page.js";
import { pulse, tooltip } from "./ui.js";

function matchPart(el, part) {
  if (!el || el.nodeType !== 1) return false;
  let rest = part, m;
  if ((m = rest.match(/^[a-zA-Z][a-zA-Z0-9-]*/))) { if (el.tagName !== m[0].toUpperCase()) return false; rest = rest.slice(m[0].length); }
  while (rest) {
    if ((m = rest.match(/^:not\(\.([\w-]+)\)/))) { if (el.classList.contains(m[1])) return false; }
    else if ((m = rest.match(/^#([\w-]+)/))) { if (el.id !== m[1]) return false; }
    else if ((m = rest.match(/^\.([\w-]+)/))) { if (!el.classList.contains(m[1])) return false; }
    else if ((m = rest.match(/^\[([\w-]+)(?:=(?:"([^"]*)"|([^\]]*)))?\]/))) {
      if (!el.hasAttribute(m[1])) return false;
      const val = m[2] ?? m[3];
      if (val !== undefined && el.getAttribute(m[1]) !== val) return false;
    } else throw new Error(`Unsupported selector: ${part}`);
    rest = rest.slice(m[0].length);
  }
  return true;
}

function matches(el, sel) {
  const steps = [];
  let rel = null;
  for (const p of sel.trim().replace(/\s*>\s*/g, " > ").split(/\s+/)) {
    if (p === ">") rel = ">"; else { steps.push([rel, p]); rel = " "; }
  }
  const check = (node, i) => {
    if (!matchPart(node, steps[i][1])) return false;
    if (i === 0) return true;
    if (steps[i][0] === ">") return node.parentNode ? check(node.parentNode, i - 1) : false;
    for (let n = node.parentNode; n; n = n.parentNode) if (check(n, i - 1)) return true;
    return false;
  };
  return check(el, steps.length - 1);
}

class Target {
  constructor() { this._l = new Map(); }
  addEventListener(type, fn, opts) {
    const o = typeof opts === "object" && opts ? opts : {};
    if (o.signal?.aborted) return;
    const list = this._l.get(type) || (this._l.set(type, []), this._l.get(type));
    const entry = { fn, once: Boolean(o.once) };
    list.push(entry);
    o.signal?.addEventListener("abort", () => {
      const i = list.indexOf(entry);
      if (i >= 0) list.splice(i, 1);
      if (!list.length) this._l.delete(type);
    }, { once: true });
  }
  listenerCount() { return [...this._l.values()].reduce((n, l) => n + l.length, 0); }
  dispatchEvent(ev) {
    ev.target = this; ev.bubbles ??= true; ev.defaultPrevented = false;
    ev.preventDefault = () => { ev.defaultPrevented = true; };
    const path = [this];
    if (ev.bubbles) for (let p = this.parentNode; p; p = p.parentNode) path.push(p);
    for (const node of path) {
      for (const e of [...(node._l?.get(ev.type) || [])]) {
        if (e.once) node._l.get(ev.type)?.splice(node._l.get(ev.type).indexOf(e), 1);
        e.fn(ev);
      }
    }
    return !ev.defaultPrevented;
  }
}

class El extends Target {
  constructor(tag, doc) {
    super();
    this.nodeType = 1; this.tagName = tag.toUpperCase(); this.doc = doc;
    this.parentNode = null; this.childNodes = []; this._a = new Map(); this._c = new Set();
    this.offsetTop = 0; this.offsetHeight = 100; this.offsetWidth = 200; this.scrollWidth = 600; this.scrollLeft = 0;
    this.style = {};
    this.classList = {
      add: (...xs) => xs.forEach((x) => x && this._c.add(x)),
      remove: (...xs) => xs.forEach((x) => this._c.delete(x)),
      toggle: (x, f) => { const on = f === undefined ? !this._c.has(x) : Boolean(f); on ? this._c.add(x) : this._c.delete(x); return on; },
      contains: (x) => this._c.has(x),
    };
    this.dataset = new Proxy({}, { get: (_, k) => this._a.get(`data-${String(k)}`), set: (_, k, v) => (this._a.set(`data-${String(k)}`, String(v)), true) });
  }
  get isConnected() { for (let n = this; n; n = n.parentNode) if (n === this.doc.body) return true; return false; }
  get children() { return this.childNodes.filter((n) => n.nodeType === 1); }
  get lastElementChild() { const k = this.children; return k[k.length - 1] || null; }
  set className(v) { this._c = new Set(String(v).split(/\s+/).filter(Boolean)); }
  get id() { return this._a.get("id") || ""; }
  set id(v) { this._a.set("id", String(v)); }
  get href() { return this._a.get("href") || ""; }
  set href(v) { this._a.set("href", String(v)); }
  get target() { return this._a.get("target") || ""; }
  get hidden() { return this._a.has("hidden"); }
  set hidden(v) { v ? this._a.set("hidden", "") : this._a.delete("hidden"); }
  get tabIndex() { return this._a.has("tabindex") ? Number(this._a.get("tabindex")) : (this.tagName === "A" || this.tagName === "BUTTON" ? 0 : -1); }
  set tabIndex(v) { this._a.set("tabindex", String(v)); }
  getAttribute(k) { return this._a.has(k) ? this._a.get(k) : null; }
  setAttribute(k, v) { k === "class" ? (this.className = v) : this._a.set(k, String(v)); }
  hasAttribute(k) { return this._a.has(k); }
  appendChild(n) {
    if (n.nodeType === 11) { for (const c of [...n.childNodes]) this.appendChild(c); n.childNodes.length = 0; return n; }
    n.remove?.(); n.parentNode = this; this.childNodes.push(n); return n;
  }
  remove() { if (this.parentNode) { const i = this.parentNode.childNodes.indexOf(this); if (i >= 0) this.parentNode.childNodes.splice(i, 1); this.parentNode = null; } }
  get textContent() { return this.childNodes.map((n) => n.textContent).join(""); }
  set textContent(v) { for (const c of this.childNodes) c.parentNode = null; this.childNodes = v ? [{ nodeType: 3, textContent: String(v), parentNode: this }] : []; }
  set innerHTML(html) {
    for (const c of this.childNodes) c.parentNode = null;
    this.childNodes = [];
    const stack = [this], re = /<(\/?)([a-zA-Z][\w-]*)([^>]*?)(\/?)>|([^<]+)/g;
    for (let m; (m = re.exec(String(html)));) {
      if (m[5]) { stack[stack.length - 1].childNodes.push({ nodeType: 3, textContent: m[5], parentNode: stack[stack.length - 1] }); continue; }
      if (m[1]) { if (stack.length > 1) stack.pop(); continue; }
      const el = this.doc.createElement(m[2]);
      for (const a of m[3].matchAll(/([\w:-]+)(?:\s*=\s*(?:"([^"]*)"|([^\s"'>]+)))?/g)) el.setAttribute(a[1], a[2] ?? a[3] ?? "");
      stack[stack.length - 1].appendChild(el);
      if (!m[4]) stack.push(el);
    }
  }
  closest(sel) { for (let n = this; n?.nodeType === 1; n = n.parentNode) if (matches(n, sel)) return n; return null; }
  querySelectorAll(sel) {
    const out = [];
    const walk = (n) => { for (const c of n.children) { if (matches(c, sel)) out.push(c); walk(c); } };
    walk(this);
    return out;
  }
  querySelector(sel) { return this.querySelectorAll(sel)[0] || null; }
  getBoundingClientRect() { return { left: 40, top: 20, width: 400, height: 120 }; }
  scrollIntoView(opts) { this.doc.spies.scrollIntoView.push({ el: this, opts }); }
  focus(opts) { this.doc.spies.focus.push({ el: this, opts }); if (this.isConnected) this.dispatchEvent({ type: "focusin" }); }
}

function createEnv(t) {
  const spies = { scrollTo: [], scrollIntoView: [], focus: [], navigate: [], clipboard: [] };
  let now = 0, nextTimer = 1, nextRaf = 1, clipboardImpl = () => Promise.resolve();
  const timers = new Map(), rafs = new Map();
  const doc = {
    hidden: false, spies,
    createElement: (tag) => new El(tag, doc),
    createDocumentFragment: () => ({ nodeType: 11, childNodes: [], appendChild(c) { this.childNodes.push(c); return c; } }),
  };
  doc.body = doc.createElement("body");
  const win = Object.assign(new Target(), { scrollY: 0, scrollTo: (o) => spies.scrollTo.push(o) });
  const loc = { href: "https://opendal.apache.org/community/contributors/alice", origin: "https://opendal.apache.org", pathname: "/community/contributors/alice", hash: "" };
  const globals = {
    document: doc, window: win, location: loc, matchMedia: () => ({ matches: false }),
    requestAnimationFrame: (cb) => { const id = nextRaf++; rafs.set(id, cb); return id; },
    cancelAnimationFrame: (id) => { rafs.delete(id); },
    setTimeout: (cb, ms = 0) => { const id = nextTimer++; timers.set(id, { cb, at: now + ms }); return id; },
    clearTimeout: (id) => { timers.delete(id); },
    navigator: { clipboard: { writeText: (text) => (spies.clipboard.push(text), clipboardImpl(text)) } },
  };
  const saved = Object.fromEntries(Object.keys(globals).map((k) => [k, Object.getOwnPropertyDescriptor(globalThis, k)]));
  for (const [k, value] of Object.entries(globals)) Object.defineProperty(globalThis, k, { value, configurable: true, writable: true });
  t.after(() => { for (const [k, d] of Object.entries(saved)) d ? Object.defineProperty(globalThis, k, d) : delete globalThis[k]; });
  const root = doc.createElement("main");
  root.className = "odl-contributors";
  root.innerHTML = `<div class="acts"><button class="btn act-copy" type="button" hidden>Copy link</button><a class="btn act-share" href="https://x.com" data-text="Share">Share</a></div>
    <div class="wall"></div><div class="ribbon"></div>
    <section id="changelog"><h2>Changelog</h2><div class="chips" hidden></div><ol class="log"></ol><button class="more" type="button" hidden></button></section>
    <section id="activity"><h2>Beyond code</h2><div class="chips" hidden></div><ol class="log"></ol><button class="more" type="button" hidden></button></section>
    <a class="internal-link" href="/community/contributors/bob">Bob</a>`;
  doc.body.appendChild(root);
  const opts = { navigate: (to) => spies.navigate.push(to), pictures: "/img/", logo: "/logo.svg" };
  return {
    doc, win, loc, root, opts, spies, timers, rafs,
    setClipboard: (fn) => { clipboardImpl = fn; },
    advance: (ms) => {
      now += ms;
      for (let due; (due = [...timers.entries()].filter(([, x]) => x.at <= now).sort((a, b) => a[1].at - b[1].at)[0]);) {
        timers.delete(due[0]); due[1].cb();
      }
    },
  };
}

const SHARED = {
  github: "https://github.com/apache/opendal",
  areas: [["core", "Core"], ["service", "Services"], ["docs", "Docs"]],
  kinds: [["review", "Reviews"], ["issue", "Issues"]],
  releases: [{ v: "v0.1.0", t: Date.UTC(2024, 0, 15) / 1000 }, { v: "v0.2.0", t: Date.UTC(2024, 2, 15) / 1000 }],
  totals: { first: Date.UTC(2024, 0, 1) / 1000, lastAt: Date.UTC(2024, 3, 1) / 1000 },
};

const alice = () => ({
  card: {
    id: "alice", name: "Alice", login: "alice", pic: "", n: 2, rel: [0, 1],
    since: { v: "v0.1.0", t: Date.UTC(2024, 0, 10) / 1000 }, last: Date.UTC(2024, 2, 12) / 1000,
    lines: Array.from({ length: 85 }, (_, i) => ({
      v: i < 40 ? "v0.2.0" : "v0.1.0", k: i % 2 ? "service" : "core", s: i % 2 ? "s3" : "core", ty: "feat",
      t: `alice commit ${i}`, h: `aaaaaaa${String(i).padStart(3, "0")}`, pr: 100 + i, d: Date.UTC(2024, i < 40 ? 2 : 0, 10) / 1000,
    })),
    acts: [
      { k: "review", t: "alice review 1", n: 501, v: "v0.2.0", d: Date.UTC(2024, 2, 12) / 1000 },
      { k: "issue", t: "alice issue 1", n: 502, d: Date.UTC(2024, 1, 5) / 1000 },
    ],
  },
  shared: SHARED, first: null,
});

const bob = () => ({
  card: {
    id: "bob", name: "Bob", login: "bob", pic: "", n: 1, rel: [1],
    since: { v: "v0.2.0", t: Date.UTC(2024, 2, 1) / 1000 }, last: Date.UTC(2024, 2, 20) / 1000,
    lines: [
      { v: "v0.2.0", k: "docs", s: "docs", ty: "docs", t: "bob doc 1", h: "bbbbbbb001", pr: 901, d: Date.UTC(2024, 2, 10) / 1000 },
      { v: "v0.2.0", k: "docs", s: "docs", ty: "docs", t: "bob doc 2", h: "bbbbbbb002", pr: 902, d: Date.UTC(2024, 2, 11) / 1000 },
    ],
    acts: [{ k: "review", t: "bob review 1", n: 903, v: "v0.2.0", d: Date.UTC(2024, 2, 15) / 1000 }],
  },
  shared: SHARED, first: null,
});

test("mount -> cleanup -> mount replaces contributor DOM cleanly and handles StrictMode double-mount", (t) => {
  const { root, opts } = createEnv(t);

  const cleanup1 = mount(root, alice(), opts);
  assert.equal(root.querySelectorAll(".float").length, 1);
  assert.equal(root.querySelectorAll(".tip").length, 2);
  assert.equal(root.querySelectorAll("#changelog .log li[data-i]").length, 80);
  assert.equal(root.querySelector("#changelog .chips").hidden, false);
  assert.equal(root.querySelector("#changelog .more").hidden, false);

  cleanup1();
  assert.deepEqual([
    root.querySelectorAll(".float").length, root.querySelectorAll(".tip").length,
    root.querySelector("#changelog .log").children.length, root.querySelector("#changelog .chips").hidden,
    root.querySelector("#changelog .more").hidden, root.querySelector(".ribbon").children.length,
    root.querySelector(".wall").children.length,
  ], [0, 0, 0, true, true, 0, 0]);

  const cleanup2 = mount(root, alice(), opts);
  assert.equal(root.querySelectorAll(".float").length, 1);
  assert.equal(root.querySelectorAll(".tip").length, 2);
  root.querySelector("#changelog .more").dispatchEvent({ type: "click" });
  assert.equal(root.querySelectorAll("#changelog .log li[data-i]").length, 85);
  cleanup2();

  const cleanup3 = mount(root, bob(), opts);
  const rows = root.querySelectorAll("#changelog .log li[data-i]");
  assert.equal(rows.length, 2);
  assert.ok(rows[0].textContent.includes("bob doc 1"));
  assert.ok(!root.querySelector("#changelog .log").textContent.includes("alice commit"));
  assert.equal(root.querySelector("#changelog .chips").hidden, true);
  assert.equal(root.querySelector("#changelog .chips").children.length, 0);
  assert.equal(root.querySelector("#changelog .more").hidden, true);
  cleanup3();
});

test("cleanup aborts all listeners and prevents callbacks on every target", (t) => {
  const { doc, win, root, opts, spies, rafs, timers } = createEnv(t);
  const cleanup = mount(root, alice(), opts);

  const more = root.querySelector("#changelog .more"), chips = root.querySelector("#changelog .chips");
  const actMore = root.querySelector("#activity .more"), actChips = root.querySelector("#activity .chips");
  const ribbon = root.querySelector(".ribbon"), wall = root.querySelector(".wall");
  const ribbonTip = ribbon.querySelector(".tip"), wallTip = wall.querySelector(".tip");
  const back = root.querySelector(".float-back"), top = root.querySelector(".float-top"), copy = root.querySelector(".act-copy");

  ribbon.querySelector("a[data-i]").dispatchEvent({ type: "click" });
  assert.equal(back.hidden, false);

  cleanup();
  for (const list of Object.values(spies)) list.length = 0;
  for (const el of [more, chips, actMore, actChips, ribbon, wall, back, top, copy, root, win]) assert.equal(el.listenerCount(), 0);
  assert.deepEqual([rafs.size, timers.size], [0, 0]);

  more.dispatchEvent({ type: "click" });
  const chip = doc.createElement("button"); chip.dataset.k = "core"; chips.appendChild(chip);
  chip.dispatchEvent({ type: "click" });
  assert.equal(root.querySelector("#changelog .log").children.length, 0);

  const rLink = doc.createElement("a"); rLink.setAttribute("data-i", "0"); rLink.setAttribute("data-tip", ""); ribbon.appendChild(rLink);
  assert.equal(rLink.dispatchEvent({ type: "click" }), true);
  assert.equal(rLink.dispatchEvent({ type: "keydown", key: "ArrowLeft" }), true);
  rLink.dispatchEvent({ type: "pointerover" });
  assert.equal(ribbonTip.classList.contains("on"), false);

  const wCell = doc.createElement("a"); wCell.setAttribute("data-m", "0"); wCell.setAttribute("data-k", "core"); wCell.setAttribute("data-tip", ""); wall.appendChild(wCell);
  assert.equal(wCell.dispatchEvent({ type: "click" }), true);
  assert.equal(wCell.dispatchEvent({ type: "keydown", key: "ArrowLeft" }), true);
  wCell.dispatchEvent({ type: "pointerover" });
  assert.equal(wallTip.classList.contains("on"), false);

  back.dispatchEvent({ type: "click" }); top.dispatchEvent({ type: "click" }); copy.dispatchEvent({ type: "click" });
  win.dispatchEvent({ type: "scroll", bubbles: false });
  assert.equal(root.querySelector(".internal-link").dispatchEvent({ type: "click" }), true);
  assert.deepEqual([spies.scrollTo.length, spies.scrollIntoView.length, spies.focus.length, spies.navigate.length, spies.clipboard.length, rafs.size], [0, 0, 0, 0, 0, 0]);
});

test("pulse removes abort listeners on completion and cancels overlapping timers", (t) => {
  const { doc, timers, advance } = createEnv(t);
  const el = doc.createElement("div");
  const { signal } = new AbortController();
  let activeAbort = 0;
  const origAdd = signal.addEventListener.bind(signal), origRemove = signal.removeEventListener.bind(signal);
  signal.addEventListener = (type, fn, opts) => { if (type === "abort") activeAbort++; return origAdd(type, fn, opts); };
  signal.removeEventListener = (type, fn, opts) => { if (type === "abort") activeAbort--; return origRemove(type, fn, opts); };

  for (let i = 0; i < 30; i++) { pulse(el, "hit", 100, signal); advance(100); }
  assert.deepEqual([activeAbort, timers.size, el.classList.contains("hit")], [0, 0, false]);

  pulse(el, "hit", 1000, signal);
  advance(500);
  pulse(el, "hit", 1000, signal);
  advance(500);
  pulse(el, "hit", 1000, signal);
  assert.deepEqual([timers.size, activeAbort], [1, 1]);
  advance(600);
  assert.equal(el.classList.contains("hit"), true);
  advance(400);
  assert.deepEqual([el.classList.contains("hit"), timers.size, activeAbort], [false, 0, 0]);
});

test("backbar cancels queued scroll rAF on synchronous place, and tooltip removes tip on abort", (t) => {
  const { doc, win, root, opts, rafs } = createEnv(t);
  const cleanup = mount(root, alice(), opts);
  rafs.clear();

  win.scrollY = 600;
  win.dispatchEvent({ type: "scroll", bubbles: false });
  assert.equal(rafs.size, 1);

  root.querySelector(".ribbon a[data-i]").dispatchEvent({ type: "click" });
  assert.equal(rafs.size, 0);
  cleanup();
  assert.equal(rafs.size, 0);

  const host = doc.createElement("div");
  host.innerHTML = `<a data-tip="1">x</a>`;
  doc.body.appendChild(host);
  const c = new AbortController();
  tooltip(host, () => "Hi", c.signal);
  assert.equal(host.querySelectorAll(".tip").length, 1);
  c.abort();
  assert.deepEqual([host.querySelectorAll(".tip").length, host.listenerCount()], [0, 0]);
});

test("copy cleanup resets state/timers, ignores late clipboard resolution, and cancels anchor-jump rAF", async (t) => {
  const { loc, root, opts, rafs, timers, setClipboard } = createEnv(t);

  loc.hash = "#v0.2.0";
  const cleanupHash = mount(root, alice(), opts);
  assert.equal(rafs.size, 2);
  cleanupHash();
  assert.equal(rafs.size, 0);
  loc.hash = "";

  const copy = root.querySelector(".act-copy");
  const cleanup1 = mount(root, alice(), opts);
  copy.dispatchEvent({ type: "click" });
  await Promise.resolve();
  assert.deepEqual([copy.textContent, timers.size], ["Copied", 1]);
  cleanup1();
  assert.deepEqual([copy.textContent, timers.size], ["Copy link", 0]);

  let resolveWrite;
  setClipboard(() => new Promise((r) => { resolveWrite = r; }));
  const cleanup2 = mount(root, alice(), opts);
  copy.dispatchEvent({ type: "click" });
  cleanup2();
  resolveWrite();
  await Promise.resolve();
  assert.deepEqual([copy.textContent, timers.size], ["Copy link", 0]);
});
