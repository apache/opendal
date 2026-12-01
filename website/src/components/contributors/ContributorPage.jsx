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

import React, { useEffect, useRef } from "react";
import Layout from "@theme/Layout";
import Link from "@docusaurus/Link";
import { useHistory } from "@docusaurus/router";
import useBaseUrl from "@docusaurus/useBaseUrl";
import Breadcrumb from "../ui/Breadcrumb";
import { mount } from "./lib/page";
import { Chevron, Credits, Shuffle } from "./parts";
import { cardText, no4, plural, summary } from "./text";
import "./contributors.css";

function FlipNav({ dir, to, person }) {
  return (
    <Link
      className={`flip-nav is-${dir}`}
      to={to}
      data-dir={dir}
      aria-label={`${dir === "prev" ? "Previous" : "Next"} card: No. ${no4(person.no)}, ${person.name}`}
    >
      <span className="flip-nav-icon"><Chevron dir={dir} /></span>
      <span className="flip-nav-no">No. {no4(person.no)}</span>
    </Link>
  );
}

export default function ContributorPage({ data, shared }) {
  const { card: c, near } = data;
  const root = useRef(null);
  const history = useHistory();
  const base = useBaseUrl("/community/contributors/");
  const pictures = useBaseUrl("/img/contributors/");
  const logo = useBaseUrl("/img/logo_dark.svg");

  useEffect(() => {
    const enter = history.location.state && history.location.state.enter;
    return mount(root.current, { card: c, near, shared }, { navigate: (to, state) => history.push(to, state), enter, base, pictures, logo });
  }, [c, near, shared, history, base, pictures, logo]);

  const share = `I'm Apache OpenDAL contributor No. ${no4(c.no)}: ${c.role}.`;
  return (
    <Layout title={`${c.name} · Contributor No. ${no4(c.no)}`} description={`${c.role}. ${summary(c)}.`}>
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
            <div className="stage" hidden>
              <div className="stage-row">
                <FlipNav dir="prev" to={`/community/contributors/${near.prev.id}/`} person={near.prev} />
                <button className="card3d" type="button" aria-label={`${c.name}'s contributor card. Turn it over`} aria-pressed="false" aria-describedby="card-text">
                  <span className="card3d-shadow" aria-hidden="true" />
                  <span className="card3d-body">
                    {["front", "back"].map((side) => (
                      <span key={side} className={`card3d-face is-${side}`}>
                        <canvas className="l-base" aria-hidden="true" />
                        <canvas className="l-topo" aria-hidden="true" />
                        <canvas className="l-ink" aria-hidden="true" />
                        <span className="card3d-shade" />
                        <span className="card3d-gloss" />
                      </span>
                    ))}
                    <span className="card3d-rim is-left" />
                    <span className="card3d-rim is-right" />
                  </span>
                </button>
                <FlipNav dir="next" to={`/community/contributors/${near.next.id}/`} person={near.next} />
              </div>
              <div className="stage-foot">
                <p className="stage-hint" aria-live="polite" />
                <button className="stage-random" type="button"><Shuffle /><span>Someone at random</span></button>
                {c.lines.length ? (
                  <a className="stage-more" href="#changelog">See all {plural(c.lines.length, "change")} <span aria-hidden="true">↓</span></a>
                ) : (
                  <a className="stage-more" href="#activity">See all {plural(c.acts.length, "contribution")} <span aria-hidden="true">↓</span></a>
                )}
              </div>
              <div className="sr-only" id="card-text">{cardText(c)}</div>
            </div>
            <div className="acts">
              <button className="btn btn-primary act-save" type="button" hidden>Save image</button>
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
              <span className="odl-eyebrow">Contributor No. {no4(c.no)}</span>
              <h1>{c.gh ? <a href={`https://github.com/${c.login}`}>{c.name}</a> : c.name}</h1>
              <p className="lede"><b>{c.role}.</b> {summary(c)}.</p>
            </div>
            <dl className="stats">
              <div><dt>Commits</dt><dd>{c.c.toLocaleString("en")}</dd></div>
              <div><dt>Reviews</dt><dd>{c.r.toLocaleString("en")}</dd></div>
              <div><dt>Issues</dt><dd>{c.i.toLocaleString("en")}</dd></div>
              <div><dt>Releases</dt><dd>{c.n}</dd></div>
            </dl>
            <div className="viz">
              <div className="viz-head">
                <span className="viz-label">Contribution wall</span>
                <span className="viz-note">What they did, by month: code by area, then reviews, issues and discussions. Select a cell to see it.</span>
              </div>
              <div className="wall" role="group" aria-label="Contribution wall: contributions by month and kind. Arrow keys move between months and rows." />
            </div>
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
