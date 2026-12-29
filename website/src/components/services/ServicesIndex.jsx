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

import React, { useMemo, useState } from "react";
import Layout from "@theme/Layout";
import Link from "@docusaurus/Link";
import { CommunityBadge, useEcosystem } from "../ecosystem/shared";
import styles from "./styles.module.css";

export default function ServicesIndex({ data }) {
  const { services, capabilityFieldCount } = data;
  const ecosystem = useEcosystem();
  const [query, setQuery] = useState("");

  const filtered = useMemo(() => {
    const q = query.trim().toLowerCase();
    const list = q
      ? services.filter((s) => s.scheme.includes(q) || s.name.includes(q))
      : services;
    return [...list].sort((a, b) => a.scheme.localeCompare(b.scheme));
  }, [services, query]);

  // Community services ship as standalone crates listed under /ecosystem.
  const communityServices = useMemo(() => {
    const q = query.trim().toLowerCase();
    return ecosystem.entries.filter(
      (e) =>
        e.kind === "service" &&
        (!q || e.name.includes(q) || e.title.toLowerCase().includes(q))
    );
  }, [ecosystem, query]);

  return (
    <Layout
      title="Services"
      description="Browse every storage service OpenDAL supports, with a copy-paste configuration reference for each binding."
    >
      <div className={styles.page}>
        <header className={styles.header}>
          <h1 className={styles.title}>Services</h1>
          <p className={styles.subtitle}>
            Every storage service OpenDAL supports. Open one for its full
            configuration reference, capability details, and ready-to-copy setup
            code in each binding.
          </p>
        </header>

        <Link to="/services/capabilities" className={styles.matrixBanner}>
          <div className={styles.matrixBannerText}>
            <span className={styles.matrixBannerTitle}>
              Service capability matrix
            </span>
            <span className={styles.matrixBannerDesc}>
              Compare {capabilityFieldCount || "all"} fields for operations,
              options, limits, and storage hints across {services.length}{" "}
              services.
            </span>
          </div>
          <span className={styles.matrixBannerCta} aria-hidden="true">
            View matrix →
          </span>
        </Link>

        <input
          type="search"
          className={styles.search}
          placeholder={`Filter ${services.length} services…`}
          value={query}
          onChange={(e) => setQuery(e.target.value)}
          aria-label="Filter services"
        />

        {filtered.length === 0 ? (
          <p>No service matches “{query}”.</p>
        ) : (
          <ul className={styles.grid}>
            {filtered.map((s) => (
              <li key={s.scheme}>
                <Link to={`/services/${s.scheme}`} className={styles.card}>
                  <span className={styles.cardName}>{s.scheme}</span>
                  <span className={styles.cardMeta}>
                    {s.configCount} option{s.configCount === 1 ? "" : "s"}
                  </span>
                </Link>
              </li>
            ))}
          </ul>
        )}

        {communityServices.length > 0 && (
          <section
            className={styles.communitySection}
            aria-labelledby="community-services"
          >
            <div className={styles.communityHead}>
              <h2 id="community-services" className={styles.communityTitle}>
                Community services
              </h2>
              <CommunityBadge />
            </div>
            <p className={styles.subtitle}>
              Standalone crates maintained by the community outside the Apache
              Software Foundation. Add them as separate dependencies; they are
              not <code>services-*</code> features of the <code>opendal</code>{" "}
              crate, and community releases are not ASF releases.
            </p>
            <ul className={styles.grid}>
              {communityServices.map((e) => (
                <li key={e.slug}>
                  <Link to={`/ecosystem/${e.slug}`} className={styles.card}>
                    <span className={styles.cardName}>{e.name}</span>
                    <span className={styles.cardMeta}>{e.title}</span>
                  </Link>
                </li>
              ))}
            </ul>
          </section>
        )}
      </div>
    </Layout>
  );
}
