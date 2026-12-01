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

// /community/contributors: a turning ring of cards picked at random, and a
// finder. No ranking anywhere. The ring and the finder are plain DOM code
// (lib/directory.js), mounted once the page is in the browser.

import React, { useEffect, useRef } from "react";
import Layout from "@theme/Layout";
import { useHistory } from "@docusaurus/router";
import useBaseUrl from "@docusaurus/useBaseUrl";
import Breadcrumb from "../ui/Breadcrumb";
import { mount } from "./lib/directory";
import { Chevron, Credits, Pause, REPO, Shuffle } from "./parts";
import { plural } from "./text";
import "./contributors.css";

const LEDE = "Everyone who has landed a change, reviewed a pull request, filed an issue or answered a question in OpenDAL, numbered in the order they first showed up. Each card is cut from its owner's work: summits named after the services and bindings they shaped, and a stripe with a bar for every release they are in.";

export default function ContributorsIndex({ data, shared }) {
  const root = useRef(null);
  const history = useHistory();
  const base = useBaseUrl("/community/contributors/");
  const pictures = useBaseUrl("/img/contributors/");
  const logo = useBaseUrl("/img/logo_dark.svg");

  useEffect(() => {
    if (!shared) return undefined;
    return mount(root.current, { people: data.people, shared }, { navigate: (to) => history.push(to), base, pictures, logo });
  }, [data, shared, history, base, pictures, logo]);

  const t = shared && shared.totals;
  return (
    <Layout
      title="Contributors"
      description={`One Layer, Many Hands. Everyone who has contributed to Apache OpenDAL${t ? `: ${plural(t.people, "person")}, ${plural(t.commits, "commit")}, ${plural(t.reviews, "review")}, ${plural(t.releases, "release")}` : ""}.`}
    >
      <main className="odl-contributors" ref={root}>
        <header className="intro">
          <div className="grid-wash odl-grid-bg" aria-hidden="true" />
          <div className="odl-container">
            <Breadcrumb aria-label="Breadcrumb" className="crumbs intro-crumbs" rootLabel="Community" rootHref="/community/" items={[{ label: "Contributors" }]} />
          </div>
          <div className="odl-container intro-inner">
            <div>
              <span className="odl-eyebrow">Apache OpenDAL™ — Contributors</span>
              <h1 className="intro-title">
                One Layer, <br />
                <span>Many Hands.</span>
              </h1>
              <p className="intro-lede">{LEDE}</p>
              {t ? (
                <>
                  <div className="intro-actions">
                    <a className="btn btn-primary act-random" href="#find">
                      Meet someone at random <span className="btn-arrow">→</span>
                    </a>
                    <a className="btn btn-secondary" href={`${REPO}/blob/main/CONTRIBUTING.md`}>
                      Become a contributor
                    </a>
                  </div>
                  <dl className="stats">
                    <div><dt>Contributors</dt><dd>{t.people.toLocaleString("en")}</dd></div>
                    <div><dt>Commits</dt><dd>{t.commits.toLocaleString("en")}</dd></div>
                    <div><dt>Reviews</dt><dd>{t.reviews.toLocaleString("en")}</dd></div>
                    <div><dt>Releases</dt><dd>{t.releases}</dd></div>
                  </dl>
                </>
              ) : (
                <p className="empty">
                  This build has no contributor data. Run <code>pnpm contributors</code> with a <code>GITHUB_TOKEN</code>, then build again.
                </p>
              )}
            </div>
            {t ? (
              <section className="ring" aria-roledescription="carousel" aria-label="Contributors picked at random">
                <div className="ring-stage">
                  <div className="ring-spin" />
                  <div className="ring-floor" aria-hidden="true" />
                </div>
                <div className="ring-foot">
                  <p className="ring-caption" aria-live="off" />
                  <div className="ring-controls">
                    <button className="icon-btn ring-prev" type="button" aria-label="Previous card"><Chevron dir="prev" /></button>
                    <button className="icon-btn ring-pause" type="button" aria-pressed="false" aria-label="Pause"><Pause /></button>
                    <button className="icon-btn ring-next" type="button" aria-label="Next card"><Chevron dir="next" /></button>
                    <button className="icon-btn ring-shuffle" type="button" aria-label="Pick others at random"><Shuffle /></button>
                  </div>
                </div>
              </section>
            ) : null}
          </div>
        </header>

        {t ? (
          <section className="section section-subtle" id="find">
            <div className="odl-container narrow">
              <div className="section-head">
                <span className="odl-eyebrow">Find a contributor</span>
                <h2 className="section-title">Everyone has a card. Find one.</h2>
                <p className="section-lede">
                  Search by name, handle, title, or a service or binding someone worked on, or browse by the first letter of a name. There's no
                  ranking here: everything comes in alphabetical order.
                </p>
              </div>
              <label className="finder-search">
                <svg viewBox="0 0 16 16" width="15" height="15" aria-hidden="true">
                  <circle cx="7" cy="7" r="4.6" fill="none" stroke="currentColor" strokeWidth="1.5" />
                  <path d="m10.5 10.5 3 3" stroke="currentColor" strokeWidth="1.5" strokeLinecap="round" />
                </svg>
                <input type="search" placeholder="xuanwo, s3, python, Reviewer…" aria-label="Find a contributor" aria-describedby="find-note" autoComplete="off" spellCheck="false" />
              </label>
              <div className="browse" role="group" aria-label="Browse by the first letter of a name" />
              <p className="finder-note" id="find-note" aria-live="polite">{plural(t.people, "contributor")} to find.</p>
              <ol className="finder-list" hidden />
            </div>
          </section>
        ) : null}

        {shared ? <Credits shared={shared} /> : null}
      </main>
    </Layout>
  );
}
