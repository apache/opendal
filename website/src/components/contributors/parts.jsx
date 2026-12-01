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

// Small pieces both pages share.

import React from "react";
import { plural } from "./text";

export const REPO = "https://github.com/apache/opendal";

export function Chevron({ dir }) {
  return (
    <svg viewBox="0 0 24 24" aria-hidden="true">
      <path d={dir === "prev" ? "M14.5 5.5 8 12l6.5 6.5" : "M9.5 5.5 16 12l-6.5 6.5"} fill="none" stroke="currentColor" strokeWidth="2" strokeLinecap="round" strokeLinejoin="round" />
    </svg>
  );
}

export function Shuffle() {
  return (
    <svg viewBox="0 0 20 20" aria-hidden="true">
      <path d="M3 6h3.5c2 0 3 1 4.2 3.2l.6 1.2C12.5 12.8 13.5 14 15.6 14H17M3 14h3.5c1.4 0 2.3-.5 3.1-1.5M12.3 7.4C13.1 6.5 14 6 15.6 6H17m-2-2 2 2-2 2m0 4 2 2-2 2" fill="none" stroke="currentColor" strokeWidth="1.7" strokeLinecap="round" strokeLinejoin="round" />
    </svg>
  );
}

export function Pause() {
  return (
    <>
      <svg className="i-pause" viewBox="0 0 20 20" aria-hidden="true"><path d="M7 4.5v11M13 4.5v11" stroke="currentColor" strokeWidth="2" strokeLinecap="round" /></svg>
      <svg className="i-play" viewBox="0 0 20 20" aria-hidden="true"><path d="M6.5 4.5v11l9-5.5z" fill="currentColor" /></svg>
    </>
  );
}

// Where the numbers come from, and how to be left out.
export function Credits({ shared }) {
  const t = shared.totals;
  return (
    <footer className="credits">
      <div className="odl-container">
        <p>
          Drawn from the public history of <a href={REPO}>apache/opendal</a>: {plural(t.commits, "commit")}, {plural(t.reviews, "review")},{" "}
          {plural(t.issues, "issue")} and {plural(t.releases, "release")}, as of {shared.generatedAt.slice(0, 10)}.
        </p>
        <p>
          Don't want a card here? <a href={`${REPO}/issues/new?title=${encodeURIComponent("website: remove my contributor card")}`}>Open an issue</a> and
          it goes in the next build.
        </p>
      </div>
    </footer>
  );
}
