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
import {
  CommunityBadge,
  LanguageIcon,
  PackageLabel,
  RichText,
  useEcosystem,
} from "./shared";
import styles from "./styles.module.css";

const LISTING_GUIDE_URL =
  "https://github.com/apache/opendal/blob/main/website/data/ecosystem/README.md";

// A row of toggle buttons. Only options that match at least one project are
// offered, so a filter never leads to an empty list on its own.
function FilterGroup({ label, options, value, onChange }) {
  return (
    <div className={styles.filterGroup} role="group" aria-label={label}>
      <span className={styles.filterLabel}>{label}</span>
      {options.map((option) => (
        <button
          type="button"
          key={option.id}
          className={styles.filterButton}
          aria-pressed={value === option.id}
          onClick={() => onChange(option.id)}
        >
          {option.label}
          <span className={styles.filterCount}>{option.count}</span>
        </button>
      ))}
    </div>
  );
}

export default function EcosystemIndex() {
  const { entries, kinds, languages } = useEcosystem();
  const [kind, setKind] = useState("all");
  const [language, setLanguage] = useState("all");

  const optionsFor = (field, labels, labelKey) => [
    { id: "all", label: "All", count: entries.length },
    ...Object.keys(labels)
      .map((id) => ({
        id,
        label: labels[id][labelKey],
        count: entries.filter((entry) => entry[field] === id).length,
      }))
      .filter((option) => option.count > 0),
  ];

  const visible = entries.filter(
    (entry) =>
      (kind === "all" || entry.kind === kind) &&
      (language === "all" || entry.language === language)
  );

  return (
    <Layout
      title="Ecosystem"
      description="Community-maintained integrations and services that build on Apache OpenDAL, with installation steps, quickstarts, and upstream links."
    >
      <div className={styles.page}>
        <header className={styles.header}>
          <h1 className={styles.title}>Ecosystem</h1>
          <p className={styles.subtitle}>
            Integrations, services, and tools that build on OpenDAL. Each page
            shows how to install the project, a minimal quickstart, and where its
            code lives.
          </p>
        </header>

        <aside className={styles.governance} aria-label="Governance">
          <CommunityBadge />
          <p>
            <strong>
              Maintained independently by the community outside the Apache
              Software Foundation (ASF).
            </strong>{" "}
            Each project&apos;s maintainers govern and release it on their own
            schedule. Community releases are not ASF releases and carry no ASF
            endorsement; this site links to them and hosts no community
            artifacts. Check each repository for support and compatibility.
          </p>
        </aside>

        <div className={styles.filters}>
          <FilterGroup
            label="Kind"
            options={optionsFor("kind", kinds, "plural")}
            value={kind}
            onChange={setKind}
          />
          <FilterGroup
            label="Language"
            options={optionsFor("language", languages, "label")}
            value={language}
            onChange={setLanguage}
          />
        </div>

        {visible.length === 0 ? (
          <p className={styles.empty}>No project matches these filters.</p>
        ) : (
          <ul className={styles.grid}>
            {visible.map((entry) => (
              <li key={entry.slug}>
                <Link to={`/ecosystem/${entry.slug}`} className={styles.card}>
                  <span className={styles.cardMeta}>
                    <LanguageIcon language={entry.language} />
                    <span>
                      {kinds[entry.kind].label} · {languages[entry.language].label}
                    </span>
                    <CommunityBadge />
                  </span>
                  <span className={styles.cardName}>{entry.name}</span>
                  <span className={styles.cardTitle}>{entry.title}</span>
                  <span className={styles.cardSummary}>
                    <RichText text={entry.summary} />
                  </span>
                  <span className={styles.cardFoot}>
                    <PackageLabel pkg={entry.package} />
                    <span className={styles.cardMaintainer}>{entry.maintainer}</span>
                  </span>
                </Link>
              </li>
            ))}
          </ul>
        )}

        <section className={styles.callout} aria-labelledby="add-your-project">
          <h2 id="add-your-project" className={styles.calloutTitle}>
            Add your project
          </h2>
          <p>
            Built something on OpenDAL? Open a pull request that adds one
            JavaScript module under <code>website/data/ecosystem/</code>. We
            list projects that:
          </p>
          <ul className={styles.calloutList}>
            <li>build on a released OpenDAL crate or binding;</li>
            <li>
              have a public repository with an open-source license, a README,
              and an issue tracker;
            </li>
            <li>
              state that they are community-maintained outside the ASF and
              follow the{" "}
              <Link to="https://www.apache.org/foundation/marks/">
                ASF trademark policy
              </Link>
              ;
            </li>
            <li>
              provide a quickstart of at most 15 lines that works with the
              listed version.
            </li>
          </ul>
          <Link className={styles.calloutAction} to={LISTING_GUIDE_URL}>
            Read the listing guide →
          </Link>
        </section>
      </div>
    </Layout>
  );
}
