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

import React, { useEffect, useMemo, useRef, useState } from "react";
import { useHistory } from "@docusaurus/router";
import useBaseUrl from "@docusaurus/useBaseUrl";
import useIsomorphicLayoutEffect from "@docusaurus/useIsomorphicLayoutEffect";
import directory from "@generated/opendal-contributors/default/contributors-index.json";
import ContributorRack from "./ContributorRack";
import { fragment } from "./lib/ui";
import { Credits, Shuffle } from "./parts";
import { no4 } from "./text";
import styles from "./directory.module.css";

const people = directory.people.map((person, index) => ({
  ...person,
  index,
  search: [person.name, `@${person.login}`, person.role, `No.${no4(person.no)}`, ...person.topics].join(" ").toLowerCase(),
}));

function shuffle() {
  const order = [...people];
  for (let i = order.length - 1; i > 0; i--) {
    const j = Math.floor(Math.random() * (i + 1));
    [order[i], order[j]] = [order[j], order[i]];
  }
  return order;
}

// The breadcrumb opens a new history entry; Back restores the existing one.
let profileOrigin;

export default function ContributorsIndex() {
  const history = useHistory();
  const profiles = useBaseUrl("/community/contributors/");
  const [order, setOrder] = useState(people);
  const [query, setQuery] = useState("");
  const [browseIndex, setBrowseIndex] = useState(null);
  const [searchIndex, setSearchIndex] = useState(null);
  const [draw, setDraw] = useState(null);
  const [inspectSignal, setInspectSignal] = useState(null);
  const drawBtnRef = useRef(null);

  useIsomorphicLayoutEffect(() => {
    const visit = window.history.state?.contributorsDirectory ?? profileOrigin;
    profileOrigin = undefined;
    if (!visit || visit.generatedAt !== directory.generatedAt) {
      setOrder(shuffle());
      return undefined;
    }
    setOrder(visit.order.map((index) => people[index]));
    setQuery(visit.query);
    setBrowseIndex(visit.browseIndex);
    setSearchIndex(visit.searchIndex);
    const frame = requestAnimationFrame(() => window.scrollTo(0, visit.scrollY));
    return () => cancelAnimationFrame(frame);
  }, []);

  function remember() {
    const visit = { generatedAt: directory.generatedAt, order: order.map((person) => person.index), query, browseIndex, searchIndex, scrollY: window.scrollY };
    // Docusaurus decodes the saved hash when Back scrolls to its anchor.
    const url = window.location.hash && !fragment() ? window.location.href.split("#")[0] : window.location.href;
    window.history.replaceState({ ...window.history.state, contributorsDirectory: visit }, "", url);
    profileOrigin = visit;
  }

  const search = query.trim().toLowerCase();
  const deck = useMemo(() => {
    if (!search) return order;
    const terms = search.split(/\s+/);
    return order.filter((person) => terms.every((term) => person.search.includes(term)));
  }, [order, search]);
  const select = search ? setSearchIndex : setBrowseIndex;
  const at = (search ? searchIndex : browseIndex) ?? Math.floor(deck.length / 2);
  const index = Math.min(deck.length - 1, at);

  useEffect(() => {
    if (!draw) return undefined;
    const finish = () => {
      const targetIndex = draw.to;
      setDraw(null);
      setInspectSignal({ index: targetIndex, stamp: Date.now(), opener: drawBtnRef.current });
    };
    if (window.matchMedia("(prefers-reduced-motion: reduce)").matches) {
      select(draw.to);
      finish();
      return undefined;
    }
    const timers = [.43, .77, 1].map((fraction, step) => setTimeout(() => {
      select(Math.round(draw.from + (draw.to - draw.from) * fraction));
    }, step * 100));
    timers.push(setTimeout(finish, 460));
    return () => timers.forEach(clearTimeout);
  }, [draw, select]);

  function drawCard() {
    if (!deck.length) return;
    remember();
    const to = deck.length === 1 ? 0 : (index + 1 + Math.floor(Math.random() * (deck.length - 1))) % deck.length;
    setDraw({ from: index, to });
  }

  function changeQuery(value) {
    setDraw(null);
    setSearchIndex(null);
    setQuery(value);
  }

  if (!people.length) return <p>Contributor data is unavailable for this build.</p>;
  return (
    <div className={styles.directory} id="find">
      <div className={styles.toolbar}>
        <label className={styles.search}>
          <svg viewBox="0 0 20 20" aria-hidden="true" fill="none" stroke="currentColor" strokeWidth="1.6">
            <circle cx="8" cy="8" r="5" /><path d="m12 12 5 5" />
          </svg>
          <input type="search" aria-label="Find a contributor" placeholder="Name, handle or area" value={query}
            onChange={(event) => changeQuery(event.target.value)} autoComplete="off" spellCheck="false" />
        </label>
        <button ref={drawBtnRef} type="button" className={styles.draw} disabled={!deck.length || !!draw} onClick={drawCard}>
          <Shuffle /> Draw a card
        </button>
      </div>
      <ContributorRack releaseCount={directory.releaseCount} releaseSpan={directory.releaseSpan} deck={deck} index={index} select={select} drawing={!!draw} remember={remember} inspectSignal={inspectSignal} onConsumeInspect={() => setInspectSignal(null)} />
      <details className={styles.about}>
        <summary>About these cards</summary>
        <Credits shared={directory} />
        <a href="https://github.com/apache/opendal/blob/main/CONTRIBUTING.md">Become a contributor</a>
      </details>
    </div>
  );
}
