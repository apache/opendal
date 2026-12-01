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

import React from "react";
import "./card-surface.css";

export default function CardSurface({ twoSided = false, children }) {
  return (
    <>
      <span className="card3d-shadow" aria-hidden="true" />
      <span className="card3d-body">
        {(twoSided ? ["front", "back"] : ["front"]).map((side) => (
          <span key={side} className={`card3d-face is-${side}`}>
            {side === "front" && children}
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
    </>
  );
}
