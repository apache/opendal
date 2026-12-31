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
import CatalogArticle from "../ui/CatalogArticle";
import Link from "@docusaurus/Link";
import useBrokenLinks from "@docusaurus/useBrokenLinks";
import { useBaseUrlUtils } from "@docusaurus/useBaseUrl";
import { CommunityBadge } from "../ui/Community";
import { CatalogSearch, EmptyResults, FilterGroup, useCatalogFilters } from "../ui/CatalogFilters";
import styles from "./styles.module.css";
import catalog from "./catalog.module.css";
import community from "../ui/community.module.css";

const LISTING_GUIDE_URL =
  "https://github.com/apache/opendal/blob/main/website/data/services/README.md";

const sources = { all: "All", builtin: "Built-in", community: "Community" };

export default function ServicesIndex({ data }) {
  useBrokenLinks().collectAnchor("add-a-service");
  const { services, categories, capabilityFieldCount, capabilityServiceCount } = data;
  const { withBaseUrl } = useBaseUrlUtils();
  const { query, source, category, update, reset } = useCatalogFilters({
    source: Object.keys(sources),
    category: Object.keys(categories),
  });

  const keyword = query.trim().toLowerCase();
  const matches = services.filter((service) =>
    (source === "all" || service.source === source) &&
    [service.scheme, service.title, categories[service.category]]
      .some((term) => term.toLowerCase().includes(keyword))
  );
  const groups = Object.entries(categories)
    .filter(([id]) => services.some((s) => s.category === id))
    .map(([id, label]) => ({
      id,
      label,
      items: matches.filter((s) => s.category === id),
    }));
  const visible = groups.filter(
    (group) => group.items.length > 0 && (category === "all" || group.id === category)
  );

  return (
    <Layout
      title="Services"
      description="Find storage backends for Apache OpenDAL, with configuration details and setup examples."
    >
      <CatalogArticle className={styles.page}>
        <header className={styles.header}>
          <div className={community.headerRow}>
            <h1 className={styles.title}>Services</h1>
            <Link className={community.headerAction} to="#add-a-service">
              Add a community service
            </Link>
          </div>
          <p className={styles.subtitle}>
            Choose a storage backend to see how to connect it to OpenDAL.
            Community services are maintained independently outside the Apache
            Software Foundation.
          </p>
        </header>

        <Link to="/services/capabilities" className={styles.matrixBanner}>
          <div className={styles.matrixBannerText}>
            <span className={styles.matrixBannerTitle}>
              Service capability matrix
            </span>
            <span className={styles.matrixBannerDesc}>
              Compare {capabilityFieldCount} fields for operations,
              options, limits, and storage hints across {capabilityServiceCount}{" "}
              built-in services.
            </span>
          </div>
          <span className={styles.matrixBannerCta} aria-hidden="true">
            View matrix →
          </span>
        </Link>

        <div className={catalog.toolbar}>
          <CatalogSearch
            label="Search services"
            placeholder="Scheme, name, or category…"
            value={query}
            onChange={(q) => update({ q })}
          />
          {services.some((s) => s.source === "community") && (
            <div role="group" aria-label="Source" className={catalog.sources}>
              {Object.entries(sources).map(([id, label]) => (
                <button
                  key={id}
                  type="button"
                  aria-pressed={source === id}
                  onClick={() => update({ source: id })}
                >
                  {label}
                </button>
              ))}
            </div>
          )}
        </div>
        <FilterGroup
          label="Category"
          options={[
            { id: "all", label: "All", count: matches.length },
            ...groups.map(({ id, label, items }) => ({ id, label, count: items.length })),
          ]}
          value={category}
          onChange={(category) => update({ category })}
        />

        {visible.length === 0 && (
          <EmptyResults onReset={reset}>
            No services match these filters.
          </EmptyResults>
        )}
        {visible.map(({ id, label, items }) => (
          <section className={catalog.category} key={id} aria-labelledby={id}>
            <h2 id={id} className="odl-eyebrow">
              {label} <span>{items.length}</span>
            </h2>
            <ul className={catalog.grid}>
              {items.map(({ scheme, title, icon, source }) => (
                <li key={scheme}>
                  <Link to={`/services/${scheme}/`} className={catalog.card}>
                    <span className={catalog.cardName}>
                      {icon && (
                        <img
                          src={withBaseUrl(`/img/services/${icon}`)}
                          alt=""
                          width="15"
                          height="15"
                          loading="lazy"
                        />
                      )}
                      {scheme}
                      {source === "community" && <CommunityBadge />}
                    </span>
                    <span className={catalog.cardMeta}>{title}</span>
                  </Link>
                </li>
              ))}
            </ul>
          </section>
        ))}

        <section
          id="add-a-service"
          className={community.callout}
          aria-labelledby="add-a-service-heading"
        >
          <h2 id="add-a-service-heading" className={community.calloutTitle}>
            Add a community service
          </h2>
          <p>
            Maintain a storage backend for OpenDAL? Open a pull request that
            adds one JavaScript module under <code>website/data/services/</code>.
            We list community services that:
          </p>
          <ul className={community.calloutList}>
            <li>
              have a published release on a public package registry (crates.io,
              PyPI, or Maven Central) compatible with a released OpenDAL
              version;
            </li>
            <li>
              have a public repository with an open-source license, a README,
              and an issue tracker;
            </li>
            <li>
              state that they are community-maintained outside the ASF, note
              that the Apache OpenDAL PMC does not maintain, endorse, support,
              or handle security issues for them, and follow the{" "}
              <Link to="https://www.apache.org/foundation/marks/">
                ASF trademark policy
              </Link>
              ;
            </li>
            <li>
              provide a verified quickstart of at most 15 lines.
            </li>
          </ul>
          <p className={community.calloutNote}>
            Community services are not ASF releases and are never added to the
            download page. Apache OpenDAL maintainers may remove a listing if
            the package is unavailable, unmaintained, incompatible, or violates
            ASF trademark or conduct policies.
          </p>
          <Link className={community.calloutAction} to={LISTING_GUIDE_URL}>
            Read the listing guide →
          </Link>
        </section>
      </CatalogArticle>
    </Layout>
  );
}
