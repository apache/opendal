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

// A contributor's page, mounted by ContributorPage.jsx: the card, the
// contribution wall, the release ribbon, and the two lists everything else
// leads into: the changelog (commits, by release) and the rest (reviews,
// issues, discussions, by month).

import { face, ready as markReady } from "./card";
import { mount as mountStage } from "./stage";
import { backbar, behavior, esc, focusOn, here, month, plural, pulse, reduced, rove, spa, tooltip } from "./ui";

// data: { card, near, shared }; opts: { navigate, enter, base, pictures, logo }.
// Returns a function that undoes it all.
export function mount(root, data, opts) {
  const { card: c, shared } = data;
  const { releases, github, ids } = shared;
  const site = { areas: shared.areas, kinds: shared.kinds, github };
  const $ = (s) => root.querySelector(s);
  const controller = new AbortController();
  const { signal } = controller;
  const relDate = new Map(releases.map((r) => [r.v, r.t]));
  const pic = c.pic ? opts.pictures + c.pic : "";
  const env = { releases, face: null, name: "Apache OpenDAL", github };
  const full = { ...c, total: c.lines.length };
  const kindOf = (a) => (a.k === "answer" ? "discussion" : a.k); // the list's filters, the wall's rows
  const ym = (t) => { const d = new Date(t * 1000); return d.getUTCFullYear() * 12 + d.getUTCMonth(); };
  const code = (s) => esc(s).replace(/`([^`]+)`/g, "<code>$1</code>");

  // ------------------------------------------------------------ the card
  const stage = mountStage($(".stage"), { card: full, env, hint: $(".stage-hint") });
  const ready = Promise.all([markReady(opts.logo), face(pic).then((f) => { env.face = f; })]).then(() => { if (!signal.aborted) stage.redraw(); });

  // ------------------------------------------------- left and right
  // Step to the cards either side (by number, which is arrival, not rank),
  // or to someone at random: by the arrows beside the card, the arrow keys,
  // or a swipe. The card slides out the way you went and the next one
  // slides in from the other side.
  const stageEl = $(".stage");
  function go(url, dir) {
    const enter = dir === "prev" ? "from-left" : "from-right";
    if (reduced()) { opts.navigate(url, { enter }); return; }
    stageEl.classList.add(`leave-${dir}`);
    setTimeout(() => { if (!signal.aborted) opts.navigate(url, { enter }); }, 220);
  }
  if (opts.enter === "from-left" || opts.enter === "from-right") stageEl.classList.add(`enter-${opts.enter}`);
  for (const a of root.querySelectorAll(".flip-nav")) {
    a.addEventListener("click", (e) => {
      if (e.metaKey || e.ctrlKey || e.shiftKey || e.button) return; // a new tab: just open it
      e.preventDefault();
      go(a.getAttribute("href"), a.dataset.dir);
    });
  }
  document.addEventListener("keydown", (e) => {
    if ((e.key !== "ArrowLeft" && e.key !== "ArrowRight") || e.metaKey || e.ctrlKey || e.altKey) return;
    // the wall, the ribbon and form fields use the arrow keys themselves
    if (e.target.closest?.("input, textarea, select, [contenteditable], .wall, .ribbon")) return;
    const a = $(`.flip-nav.is-${e.key === "ArrowLeft" ? "prev" : "next"}`);
    if (a) { e.preventDefault(); go(a.getAttribute("href"), a.dataset.dir); }
  }, { signal });
  // a swipe across the card; the tap that ends it must not turn the card
  let swipe = null, swiped = false;
  stageEl.addEventListener("pointerdown", (e) => { if (e.pointerType !== "mouse") swipe = { x: e.clientX, y: e.clientY }; });
  stageEl.addEventListener("pointerup", (e) => {
    if (!swipe) return;
    const dx = e.clientX - swipe.x, dy = e.clientY - swipe.y;
    swipe = null;
    if (Math.abs(dx) > 60 && Math.abs(dy) < 50) {
      swiped = true;
      setTimeout(() => { swiped = false; }, 400);
      const a = $(`.flip-nav.is-${dx > 0 ? "prev" : "next"}`);
      if (a) go(a.getAttribute("href"), a.dataset.dir);
    }
  });
  stage.el.addEventListener("click", (e) => { if (swiped) { e.stopImmediatePropagation(); e.preventDefault(); } }, true);
  const randomBtn = $(".stage-random");
  const others = ids.filter((id) => id !== c.id);
  if (randomBtn && others.length) randomBtn.addEventListener("click", () => {
    go(`${opts.base}${encodeURIComponent(others[Math.floor(Math.random() * others.length)])}/`, "next");
  });

  const link = location.href.split(/[?#]/)[0];
  const save = $(".act-save");
  if (HTMLCanvasElement.prototype.toBlob) {
    save.hidden = false;
    save.addEventListener("click", async () => { await ready; stage.save(`opendal-card-${c.id}.png`); });
  }
  const copy = $(".act-copy");
  if (navigator.clipboard) {
    copy.hidden = false;
    copy.addEventListener("click", () => navigator.clipboard.writeText(link).then(() => {
      copy.textContent = "Copied";
      setTimeout(() => { copy.textContent = "Copy link"; }, 1600);
    }, () => {}));
  }
  const share = $(".act-share");
  share.href = `https://x.com/intent/post?text=${encodeURIComponent(share.dataset.text)}&url=${encodeURIComponent(link)}`;

  // the way back, after any jump
  const bar = backbar(root, () => Math.max(480, stage.el.offsetTop + stage.el.offsetHeight * 0.8), signal);

  // ------------------------------------------------------------- a list
  // A filterable list in groups, rendered as far as it is read (or jumped
  // into). `group(item)` gives { key, html } for the group an item is in.
  function List(section, { items, kinds, kindOf, group, item, onFilter }) {
    if (!section || !items.length) return null;
    const list = section.querySelector(".log"), more = section.querySelector(".more"), chips = section.querySelector(".chips");
    const PAGE = 80;
    let kind = "all", pool = items, shown = 0;
    const counts = { all: items.length };
    for (const x of items) counts[kindOf(x)] = (counts[kindOf(x)] || 0) + 1;

    function render(upto) {
      upto = Math.min(pool.length, upto);
      let g = list.lastElementChild;
      const frag = document.createDocumentFragment();
      for (let i = shown; i < upto; i++) {
        const x = pool[i], gr = group(x);
        if (!g || g.dataset.key !== gr.key) {
          g = document.createElement("li");
          g.dataset.key = g.id = gr.key;
          g.innerHTML = `<div class="log-rel"><div>${gr.html}</div></div><ul></ul>`;
          frag.appendChild(g);
        }
        const li = document.createElement("li");
        li.dataset.i = i;
        li.innerHTML = item(x);
        g.querySelector("ul").appendChild(li);
      }
      list.appendChild(frag);
      shown = upto;
      const left = pool.length - shown;
      more.hidden = left <= 0;
      more.textContent = `Show ${Math.min(left, PAGE * 3).toLocaleString("en")} more of ${left.toLocaleString("en")}`;
    }
    more.addEventListener("click", () => render(shown + PAGE * 3));

    function filter(k) {
      kind = k;
      for (const b of chips.children) b.setAttribute("aria-pressed", String(b.dataset.k === k));
      pool = k === "all" ? items : items.filter((x) => kindOf(x) === k);
      list.innerHTML = "";
      shown = 0;
      render(PAGE);
      if (onFilter) onFilter(k);
    }
    const present = [["all", "All"], ...kinds].filter(([k]) => counts[k]);
    if (present.length > 2) {
      chips.hidden = false;
      chips.innerHTML = present.map(([k, label]) => `<button class="chip" type="button" data-k="${k}" aria-pressed="${k === "all"}">${label} <b>${counts[k].toLocaleString("en")}</b></button>`).join("");
      chips.addEventListener("click", (e) => { const b = e.target.closest("button"); if (b && b.dataset.k !== kind) filter(b.dataset.k); });
    }
    render(PAGE);

    return {
      section,
      // bring the first item matching `pred` into view (filtering to `k`, or
      // back to all if it is not in the filter), mark it, take focus there,
      // and remember where the jump came from
      show(pred, { kind: k, whole, from } = {}) {
        if (k && k !== kind) filter(k);
        let i = pool.findIndex(pred);
        if (i < 0 && kind !== "all") { filter("all"); i = pool.findIndex(pred); }
        if (i < 0) return false;
        if (i >= shown) render(i + PAGE);
        const li = list.querySelector(`li[data-i="${i}"]`);
        const el = whole ? li.closest(".log > li") : li;
        el.scrollIntoView({ behavior: behavior(), block: whole ? "start" : "center" });
        focusOn(el);
        pulse(el, "hit", 2200);
        bar.leave(from);
        return true;
      },
      // open the list at its top, filtered to `k`
      open(from, k = "all") {
        if (k !== kind) filter(k);
        section.scrollIntoView({ behavior: behavior(), block: "start" });
        focusOn(section.querySelector("h2"));
        bar.leave(from);
      },
      filter,
      get kind() { return kind; },
    };
  }

  // the changelog: everything they landed, by release
  const changelog = List($("#changelog"), {
    items: c.lines, kinds: site.areas, kindOf: (l) => l.k,
    group: (l) => {
      const t = relDate.get(l.v);
      return { key: l.v, html: l.v === "next" ? `<span class="next">unreleased</span><time>on main</time>` : `<a href="${site.github}/releases/tag/${esc(l.v)}">${esc(l.v)}</a><time>${t ? month(t) : ""}</time>` };
    },
    item: (l) => {
      const scope = l.s || l.ty;
      return `<span>${l.b ? '<span class="bang">!</span>' : ""}${scope ? `<span class="sc">${esc(scope)}</span>` : ""}${code(l.t)}</span>`
        + (l.pr ? `<a class="pr" href="${site.github}/pull/${l.pr}">#${l.pr}</a>` : `<a class="pr" href="${site.github}/commit/${l.h}">${l.h.slice(0, 7)}</a>`);
    },
    onFilter: (k) => wall.follow(k),
  });

  // the rest: reviews, issues and discussions, by month
  const TAG = { review: "review", issue: "issue", discussion: "started", answer: "answered" };
  const HREF = { review: "pull", issue: "issues", discussion: "discussions", answer: "discussions" };
  const activity = List($("#activity"), {
    items: c.acts, kinds: site.kinds, kindOf,
    group: (a) => {
      const d = new Date(a.d * 1000);
      return { key: `${d.getUTCFullYear()}-${String(d.getUTCMonth() + 1).padStart(2, "0")}`, html: `<span class="next">${month(a.d)}</span>` };
    },
    item: (a) => `<span><span class="sc">${TAG[a.k]}</span>${code(a.t)}${a.k === "review" && a.v ? ` <span class="sc">→ ${esc(a.v === "next" ? "main" : a.v)}</span>` : ""}</span>`
      + `<a class="pr" href="${site.github}/${HREF[a.k]}/${a.n}">#${a.n}</a>`,
    onFilter: (k) => wall.follow(k),
  });

  // the link under the card leads to whichever list there is
  const toList = $(".stage-more");
  if (toList) toList.addEventListener("click", (e) => {
    e.preventDefault();
    (changelog || activity).open(here(toList, "the card"));
  });

  // ------------------------------------------------------ release ribbon
  // every release the project has cut; theirs lead into the changelog
  const ribbon = $(".ribbon");
  if (ribbon && changelog && c.rel.length) {
    const per = new Map();
    for (const l of c.lines) per.set(l.v, (per.get(l.v) || 0) + 1);
    const mine = new Set(c.rel), first = Math.min(...c.rel);
    const changes = (r) => plural(per.get(r.v) || 0, "change");
    ribbon.innerHTML = `<div class="rb-bars">${releases.map((r, i) => mine.has(i)
      ? `<a class="on${i === first ? " first" : ""}" href="#${esc(r.v)}" data-i="${i}" data-tip aria-label="${esc(r.v)}, ${changes(r)}"></a>`
      : `<i data-i="${i}" data-tip></i>`).join("")}</div>
      <div class="rb-axis"><span>${releases[0].v} · ${month(releases[0].t)}</span><span class="rb-key">first release · ${c.n} of ${releases.length}</span><span>${releases[releases.length - 1].v} · ${month(releases[releases.length - 1].t)}</span></div>`;
    rove(ribbon, "a[data-i]", { start: (all) => all[all.length - 1] });
    tooltip(ribbon, (el) => {
      const r = releases[+el.dataset.i];
      return `${r.v} <span>· ${month(r.t)}</span> ${per.has(r.v) ? `· ${changes(r)}` : "<span>· not credited</span>"}`;
    });
    ribbon.addEventListener("click", (e) => {
      const a = e.target.closest("a[data-i]");
      if (!a) return;
      e.preventDefault();
      const v = releases[+a.dataset.i].v;
      changelog.show((l) => l.v === v, { whole: true, from: here(a, "releases") });
    });
  }

  // ---------------------------------------------------- contribution wall
  // Months across; the areas their code landed in, then reviews, issues and
  // discussions, down. Each cell is how much they did there that month, in
  // steps of ink, and leads to those items; a row's name filters to it.
  const wall = (function (host) {
    if (!host) return { follow() {} };
    const LABEL = Object.fromEntries([...site.areas, ...site.kinds]);
    const things = [
      ...c.lines.map((l) => ({ row: l.k, m: ym(l.d) })),
      ...c.acts.map((a) => ({ row: kindOf(a), m: ym(a.d) })),
    ];
    const m0 = Math.min(ym(shared.totals.first || c.since.t), ...things.map((t) => t.m));
    const cols = ym(shared.totals.lastAt) - m0 + 1;
    const present = new Set(things.map((t) => t.row));
    const rows = [...site.areas, ...site.kinds].filter(([k]) => present.has(k));
    const isCode = new Set(site.areas.map(([k]) => k));
    const cells = new Map();
    let max = 1;
    for (const t of things) {
      const key = `${t.row}:${t.m - m0}`;
      cells.set(key, (cells.get(key) || 0) + 1);
      max = Math.max(max, cells.get(key));
    }
    const step = (n) => Math.max(1, Math.min(4, Math.ceil((4 * Math.log1p(n)) / Math.log1p(max))));
    const when = (m) => month(Date.UTC(Math.floor((m + m0) / 12), (m + m0) % 12, 1) / 1000);
    const noun = (k, n) => (isCode.has(k) ? plural(n, "change") : `${n.toLocaleString("en")} ${LABEL[k].toLowerCase().replace(/s$/, n === 1 ? "" : "s")}`);
    let html = `<div class="wall-grid" style="--cols:${cols};--rows:${rows.length}">`;
    for (const [k, label] of rows) {
      html += `<button type="button" class="wall-row${isCode.has(k) ? "" : " is-kind"}" data-k="${k}">${label}</button>`;
      for (let m = 0; m < cols; m++) {
        const n = cells.get(`${k}:${m}`);
        html += n ? `<a class="w${step(n)}" href="#${isCode.has(k) ? "changelog" : "activity"}" data-k="${k}" data-m="${m}" data-n="${n}" data-tip aria-label="${label}, ${when(m)}: ${noun(k, n)}"></a>` : "<i></i>";
      }
    }
    html += `<span></span>`;
    for (let m = 0; m < cols; m++) {
      const mo = (m + m0) % 12;
      if (mo === 0 || m === 0) html += `<span class="wall-year" style="grid-column:${m + 2} / span ${Math.min(12 - mo, cols - m)}">${Math.floor((m + m0) / 12)}</span>`;
    }
    host.innerHTML = html + `</div><div class="wall-legend"><span>Less</span>${[0, 1, 2, 3, 4].map((i) => `<i class="w${i}"></i>`).join("")}<span>More</span></div>`;
    requestAnimationFrame(() => { host.scrollLeft = host.scrollWidth; }); // narrow screens: start at the latest months
    tooltip(host, (el) => `${when(+el.dataset.m)} <span>·</span> ${LABEL[el.dataset.k]} <span>·</span> ${noun(el.dataset.k, +el.dataset.n)}`);
    const rowOf = Object.fromEntries(rows.map(([k], i) => [k, i]));
    rove(host, "a[data-m]", { pos: (el) => [rowOf[el.dataset.k], +el.dataset.m], start: (all) => all.reduce((a, b) => (+b.dataset.m > +a.dataset.m ? b : a)) });
    host.addEventListener("click", (e) => {
      const a = e.target.closest("a[data-m]"), row = e.target.closest(".wall-row");
      if (a) {
        e.preventDefault();
        for (const s of host.querySelectorAll("a.sel")) s.classList.remove("sel");
        a.classList.add("sel");
        const k = a.dataset.k, m = +a.dataset.m + m0;
        if (isCode.has(k)) changelog.show((l) => l.k === k && ym(l.d) === m, { kind: k, from: here(a, "the wall") });
        else activity.show((x) => kindOf(x) === k && ym(x.d) === m, { kind: k, from: here(a, "the wall") });
      } else if (row) {
        const k = row.dataset.k, target = isCode.has(k) ? changelog : activity;
        target.open(here(row, "the wall"), target.kind === k ? "all" : k);
      }
    });
    return {
      // the wall follows a list's filter: other rows step back
      follow(k) {
        for (const r of host.querySelectorAll(".wall-row")) r.setAttribute("aria-pressed", String(r.dataset.k === k));
        for (const a of host.querySelectorAll("a[data-k]")) a.classList.toggle("dim", k !== "all" && a.dataset.k !== k);
      },
    };
  })($(".wall"));

  // a link to a release (#v0.53.2) opens on it
  const want = decodeURIComponent(location.hash.slice(1));
  if (changelog && (relDate.has(want) || want === "next")) requestAnimationFrame(() => { if (!signal.aborted) changelog.show((l) => l.v === want, { whole: true }); });

  // other pages of the site, without a full page load
  spa(root, opts.navigate, signal);

  return () => {
    controller.abort();
    stage.destroy();
  };
}
