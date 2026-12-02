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

// /community/contributors/<login>: one contributor's card, their
// contribution wall and release ribbon, and the lists those lead into. The
// card, the wall, the ribbon and the lists are plain DOM code (lib/page.js),
// mounted once the page is in the browser; what is here renders on the
// server, so the page reads without JavaScript too.

import React, { useCallback, useEffect, useMemo, useRef, useState } from "react";
import Layout from "@theme/Layout";
import { useHistory } from "@docusaurus/router";
import useBaseUrl from "@docusaurus/useBaseUrl";
import Breadcrumb from "../ui/Breadcrumb";
import Card3DStage from "./Card3DStage";
import ShareImage from "./ShareImage";
import { mount } from "./lib/page";
import { Credits } from "./parts";
import { cardText, firstContribution, month, no4, plural, summary } from "./text";
import "./contributors.css";

function ContributionFootprint({ card, shared, first }) {
  const modules = new Map();
  for (const change of card.lines) {
    if (!change.s) continue;
    const scopes = modules.get(change.k) ?? new Map();
    scopes.set(change.s, (scopes.get(change.s) ?? 0) + 1);
    modules.set(change.k, scopes);
  }
  const rows = shared.areas.filter(([key]) => card.areas[key]).map(([key, label]) => {
    const scopes = [...(modules.get(key) ?? [])].sort((a, b) => b[1] - a[1]).slice(0, 3);
    return [label, scopes.map(([scope]) => scope).join(" · ") || plural(card.areas[key], "commit")];
  });
  const community = [[card.r, "review"], [card.i, "issue"], [card.q, "discussion"]]
    .filter(([count]) => count).map(([count, kind]) => plural(count, kind));
  if (community.length) rows.push(["Community", community.join(" · ")]);
  return (
    <>
      <dl className="footprint">{rows.map(([label, value]) => (
        <div key={label}><dt>{label}</dt><dd>{value}</dd></div>
      ))}</dl>
      {first && (
        <div className="first-mark">
          <h2>First contribution</h2>
          <p>{new Date(first.date * 1000).toLocaleDateString("en", { month: "short", day: "numeric", year: "numeric", timeZone: "UTC" })} · {first.reference}</p>
          <a href={`${shared.github}/${first.path}`}>{first.title}</a>
        </div>
      )}
    </>
  );
}

export default function ContributorPage({ data, shared }) {
  const { card: c } = data;
  const first = useMemo(() => firstContribution(c), [c]);
  const card3dData = useMemo(() => ({ ...c, first }), [c, first]);
  const releaseSpan = useMemo(() => {
    const rels = shared.releases || [];
    return rels.length >= 2 ? [rels[0], rels[rels.length - 1]] : rels;
  }, [shared.releases]);
  const spansMonths = month(c.since.t) !== month(c.last);
  const root = useRef(null);
  const saveFnRef = useRef(null);
  const [canSave, setCanSave] = useState(false);
  const history = useHistory();
  const pictures = useBaseUrl("/img/contributors/");
  const logo = useBaseUrl("/img/logo_dark.svg");

  const handleSaveReady = useCallback((fn) => {
    saveFnRef.current = fn;
    setCanSave(Boolean(fn));
  }, []);

  useEffect(() => {
    return mount(root.current, { card: c, shared, first }, { navigate: (to) => history.push(to), pictures, logo });
  }, [c, shared, first, history, pictures, logo]);

  const share = `${c.name}’s layer in Apache OpenDAL · No. ${no4(c.no)} · ${c.role}. Part of OpenDAL since ${month(c.since.t)}.`;
  return (
    <Layout title={`${c.name} · Contributor No. ${no4(c.no)}`} description={first ? `${c.role}. First contribution (${first.reference}): ${first.title}` : share}>
      <ShareImage card={c} />
      <main className="odl-contributors" ref={root}>
        <div className="stage-wrap">
          <div className="grid-wash odl-grid-bg" aria-hidden="true" />
          <div className="odl-container">
            <Breadcrumb
              aria-label="Breadcrumb"
              className="crumbs"
              rootLabel="Community"
              rootHref="/community/"
              items={[{ label: "Contributors", href: "/community/contributors/" }, { label: c.name }]}
            />
            <header className="card-heading">
              <h1>{c.name}’s layer in OpenDAL</h1>
              <span>No. {no4(c.no)} · One of {shared.totals.people.toLocaleString("en")} contributors</span>
            </header>
            <Card3DStage
              key={c.id}
              card={card3dData}
              releases={shared.releases}
              first={first}
              releaseCount={shared.releases?.length || 0}
              releaseSpan={releaseSpan}
              pictures={pictures}
              logo={logo}
              describedBy="card-text"
              onSaveReady={handleSaveReady}
            />
            <div className="sr-only" id="card-text">{cardText(c, first)}</div>
            <div className="acts">
              <button
                className="btn btn-primary act-save"
                type="button"
                hidden={!canSave}
                onClick={() => saveFnRef.current?.()}
              >
                Save image
              </button>
              <button className="btn btn-secondary act-copy" type="button" hidden>Copy link</button>
              <a className="btn btn-secondary act-share" href={`https://x.com/intent/post?text=${encodeURIComponent(share)}`} data-text={share} target="_blank" rel="noopener noreferrer">
                Share on X
              </a>
            </div>
          </div>
        </div>

        <section className="section">
          <div className="odl-container narrow who">
            <div>
              <h2 className="section-title">Where {c.name} contributed</h2>
              <p className="lede">{summary(c)}. {c.gh ? <a href={`https://github.com/${c.login}`}>@{c.login}</a> : null}</p>
            </div>
            <ContributionFootprint card={c} shared={shared} first={first} />
            {spansMonths && (
              <div className="viz">
                <div className="viz-head">
                  <span className="viz-label">Contribution wall</span>
                  <span className="viz-note">What they did, by month: code by area, then reviews, issues and discussions. Select a cell to see it.</span>
                </div>
                <div className="wall" role="group" aria-label="Contribution wall: contributions by month and kind. Arrow keys move between months and rows." />
              </div>
            )}
            {c.n ? (
              <div className="viz">
                <div className="viz-head">
                  <span className="viz-label">Releases</span>
                  <span className="viz-note">One bar per OpenDAL release. Select one to jump to it.</span>
                </div>
                <div className="ribbon" role="group" aria-label={`Releases ${c.name} is credited in. Arrow keys move between them.`} />
              </div>
            ) : null}
          </div>
        </section>

        {c.lines.length ? (
          <section className="section section-subtle" id="changelog">
            <div className="odl-container narrow">
              <div className="section-head">
                <span className="odl-eyebrow">Changelog</span>
                <h2 className="section-title">Everything {c.name} landed, by release.</h2>
              </div>
              <div className="chips" role="group" aria-label="Filter the changelog by area" hidden />
              <ol className="log" />
              <button className="btn btn-secondary more" type="button" hidden />
              <noscript>
                <ul>
                  {c.lines.slice(0, 60).map((l) => (
                    <li key={l.h}><code>{l.v}</code> {l.s ? `${l.s}: ` : ""}{l.t}</li>
                  ))}
                </ul>
              </noscript>
            </div>
          </section>
        ) : null}
        {c.acts.length ? (
          <section className={`section${c.lines.length ? "" : " section-subtle"}`} id="activity">
            <div className="odl-container narrow">
              <div className="section-head">
                <span className="odl-eyebrow">Beyond code</span>
                <h2 className="section-title">Reviews, issues and discussions.</h2>
                <p className="section-lede">
                  Pull requests they reviewed (credited to the release that shipped them), issues they opened, discussions they started, and answers
                  that were accepted.
                </p>
              </div>
              <div className="chips" role="group" aria-label="Filter by kind" hidden />
              <ol className="log" />
              <button className="btn btn-secondary more" type="button" hidden />
            </div>
          </section>
        ) : null}

        <Credits shared={shared} />
      </main>
    </Layout>
  );
}
