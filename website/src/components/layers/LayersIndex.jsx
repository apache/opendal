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

import React, { useState } from "react";
import Layout from "@theme/Layout";
import Link from "@docusaurus/Link";
import styles from "../services/styles.module.css";
import filters from "./filters.module.css";

export default function LayersIndex({ data }) {
  const { layers, bindings } = data;
  const [query, setQuery] = useState("");
  const [binding, setBinding] = useState("");
  const q = query.trim().toLowerCase().replaceAll("_", "-");
  // Match Cargo features, configuration names and types, e.g. ConcurrentLimitLayer.
  const key = q.replace(/^layers-/, "").replaceAll(/[- ]/g, "").replace(/layer$/, "");
  const filtered = layers.filter((layer) => {
    if (binding && !layer.bindings.includes(binding)) return false;
    return (
      layer.slug.replaceAll("-", "").includes(key) ||
      layer.description.toLowerCase().includes(q)
    );
  });

  return (
    <Layout
      title="Layers"
      description="Browse OpenDAL layers for retries, timeouts, caching and observability. Filter by language to find setup examples."
    >
      <article className={styles.page}>
        <header className={styles.header}>
          <h1 className={styles.title}>Layers</h1>
          <p className={`markdown ${styles.subtitle}`}>
            Wrap an operator to add retries, limit traffic, or trace requests
            across storage services. Choose a language to see layers with
            examples for that binding.
          </p>
        </header>

        <div className={filters.row}>
          <input
            type="search"
            className={styles.search}
            placeholder={`Filter ${layers.length} layers…`}
            value={query}
            onChange={(e) => setQuery(e.target.value)}
            aria-label="Filter layers"
          />
          <select
            className={styles.search}
            aria-label="Example language"
            value={binding}
            onChange={(e) => setBinding(e.target.value)}
          >
            <option value="">All languages</option>
            {bindings.map(({ id, label }) => (
              <option key={id} value={id}>
                {label}
              </option>
            ))}
          </select>
        </div>

        {filtered.length === 0 ? (
          <p role="status">No layers match these filters.</p>
        ) : (
          <ul className={styles.grid}>
            {filtered.map(({ slug, description, deprecated }) => (
              <li key={slug}>
                <Link
                  to={`/layers/${slug}${binding ? `/${binding}` : ""}`}
                  className={styles.card}
                >
                  <span className={styles.cardName}>
                    {slug}
                    {deprecated && (
                      <span className={styles.badge}>deprecated</span>
                    )}
                  </span>
                  <span className={filters.description}>{description}</span>
                </Link>
              </li>
            ))}
          </ul>
        )}
      </article>
    </Layout>
  );
}
