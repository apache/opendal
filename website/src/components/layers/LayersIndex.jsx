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
import Layout from "@theme/Layout";
import Link from "@docusaurus/Link";
import CatalogArticle from "../ui/CatalogArticle";
import { CatalogSearch, EmptyResults, FilterGroup, useCatalogFilters } from "../ui/CatalogFilters";
import styles from "../services/styles.module.css";
import catalog from "../services/catalog.module.css";

export default function LayersIndex({ data }) {
  const { layers, bindings, categories } = data;
  const { query, language, category, update, reset } = useCatalogFilters({
    language: bindings.map(({ id }) => id),
    category: categories.map(({ id }) => id),
  });

  const q = query.trim().toLowerCase().replaceAll("_", "-");
  // Match Cargo features, configuration names and types, e.g. ConcurrentLimitLayer.
  const key = q.replace(/^layers-/, "").replaceAll(/[- ]/g, "").replace(/layer$/, "");
  const matches = layers.filter((layer) =>
    layer.slug.replaceAll("-", "").includes(key) ||
    layer.description.toLowerCase().includes(q)
  );
  const bySlug = new Map(matches.map((layer) => [layer.slug, layer]));
  const groups = categories.map(({ id, label, slugs }) => ({
    id,
    label,
    items: slugs.map((slug) => bySlug.get(slug)).filter(Boolean),
  }));
  const selected = groups.filter((group) => category === "all" || category === group.id);
  const candidates = selected.flatMap((group) => group.items);
  const byLanguage = (layer) => language === "all" || layer.bindings.includes(language);
  const visible = selected
    .map((group) => ({ ...group, items: group.items.filter(byLanguage) }))
    .filter((group) => group.items.length > 0);
  const total = visible.reduce((sum, group) => sum + group.items.length, 0);

  return (
    <Layout
      title="Layers"
      description="Browse OpenDAL layers for retries, timeouts, caching and observability. Filter by language to find setup examples."
    >
      <CatalogArticle>
        <header className={catalog.header}>
          <div className={catalog.eyebrow}>Middleware catalog</div>
          <h1 className={catalog.title}>Layers</h1>
          <p className={catalog.subtitle}>
            Wrap an operator to add retries, limit traffic, or trace requests
            across storage services. Choose a language to see layers with
            examples for that binding.
          </p>
        </header>

        <div className={catalog.controls}>
          <CatalogSearch
            label="Filter layers"
            placeholder={`Filter ${layers.length} layers by name or role…`}
            value={query}
            onChange={(query) => update({ query })}
            count={total}
            total={layers.length}
            unit="layers"
          />
          <FilterGroup
            label="Category"
            options={[
              {
                id: "all",
                label: "All",
                count: groups.reduce((n, g) => n + g.items.filter(byLanguage).length, 0),
              },
              ...groups.map(({ id, label, items }) => ({
                id,
                label,
                count: items.filter(byLanguage).length,
              })),
            ]}
            value={category}
            onChange={(category) => update({ category })}
          />
          <FilterGroup
            label="Language"
            options={[
              { id: "all", label: "All", count: candidates.length },
              ...bindings.map(({ id, label }) => ({
                id,
                label,
                count: candidates.filter((layer) => layer.bindings.includes(id)).length,
              })),
            ]}
            value={language}
            onChange={(language) => update({ language })}
          />
        </div>

        {visible.length === 0 && (
          <EmptyResults onReset={reset}>No layers match these filters.</EmptyResults>
        )}
        {visible.map(({ id, label, items }) => (
          <section className={catalog.category} key={id} aria-labelledby={id}>
            <h2 id={id} className="odl-eyebrow">
              {label} <span>{items.length}</span>
            </h2>
            <ul className={catalog.grid}>
              {items.map(({ slug, description, deprecated }) => (
                <li key={slug}>
                  <Link
                    to={language === "all" ? `/layers/${slug}` : `/layers/${slug}/${language}`}
                    className={catalog.card}
                  >
                    <span className={catalog.cardName}>
                      {slug}
                      {deprecated && <span className={styles.badge}>deprecated</span>}
                    </span>
                    <span className={catalog.cardMeta}>{description}</span>
                  </Link>
                </li>
              ))}
            </ul>
          </section>
        ))}
      </CatalogArticle>
    </Layout>
  );
}
