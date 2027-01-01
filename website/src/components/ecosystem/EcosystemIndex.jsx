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
import { usePluginData } from "@docusaurus/useGlobalData";
import languages from "@site/data/bindings";
import { CommunityBadge, LanguageIcon, PackageLabel, RichText } from "../ui/Community";
import { CatalogSearch, EmptyResults, FilterGroup, useCatalogFilters } from "../ui/CatalogFilters";
import styles from "./styles.module.css";

const LISTING_GUIDE_URL =
  "https://github.com/apache/opendal/blob/main/website/data/ecosystem/README.md";

export default function EcosystemIndex() {
  useBrokenLinks().collectAnchor("add-your-project");
  const { entries, kinds } = usePluginData("opendal-ecosystem-docs");
  const { query, kind, language, update, reset } = useCatalogFilters({
    kind: entries.map((entry) => entry.kind),
    language: entries.map((entry) => entry.language),
  });

  const keyword = query.trim().toLowerCase();
  const matches = entries.filter((entry) =>
    [entry.name, entry.title, entry.summary, entry.maintainer, entry.package.coordinate]
      .some((field) => field.toLowerCase().includes(keyword))
  );
  const byLanguage = (entry) => language === "all" || entry.language === language;
  const byKind = (entry) => kind === "all" || entry.kind === kind;
  const visible = matches.filter(byKind).filter(byLanguage);
  const optionsFor = (field, labels, labelKey, candidates) => [
    { id: "all", label: "All", count: candidates.length },
    ...Object.keys(labels)
      .filter((id) => entries.some((entry) => entry[field] === id))
      .map((id) => ({
        id,
        label: labels[id][labelKey],
        count: candidates.filter((entry) => entry[field] === id).length,
      })),
  ];
  const hasMultipleKinds = new Set(entries.map((entry) => entry.kind)).size > 1;

  return (
    <Layout
      title="Ecosystem"
      description="Community-maintained integrations, extensions, and tools that build on Apache OpenDAL, with installation steps, quickstarts, and upstream links."
    >
      <CatalogArticle className={styles.page}>
        <header className={styles.header}>
          <div className={styles.headerRow}>
            <h1 className={styles.title}>Ecosystem</h1>
            <Link className={styles.headerAction} to="#add-your-project">
              Add your project
            </Link>
          </div>
          <p className={styles.subtitle}>
            Integrations, extensions, and tools that build on OpenDAL. Each page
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
            schedule. Community releases are not ASF releases, and the Apache
            OpenDAL PMC does not maintain, audit, endorse, support, or handle
            security issues for them. This site links to upstream packages and
            hosts no community artifacts. Check each repository for support and
            compatibility.
          </p>
        </aside>

        <CatalogSearch
          label="Search ecosystem projects"
          placeholder="Project, package, or maintainer…"
          value={query}
          onChange={(q) => update({ q })}
        />
        <div className={styles.filters}>
          {hasMultipleKinds && (
            <FilterGroup
              label="Kind"
              options={optionsFor("kind", kinds, "plural", matches.filter(byLanguage))}
              value={kind}
              onChange={(kind) => update({ kind })}
            />
          )}
          <FilterGroup
            label="Language"
            options={optionsFor("language", languages, "label", matches.filter(byKind))}
            value={language}
            onChange={(language) => update({ language })}
          />
        </div>

        {visible.length === 0 ? (
          <EmptyResults onReset={reset}>
            No projects match these filters.
          </EmptyResults>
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

        <section
          id="add-your-project"
          className={styles.callout}
          aria-labelledby="add-your-project-heading"
        >
          <h2 id="add-your-project-heading" className={styles.calloutTitle}>
            Add your project
          </h2>
          <p>
            Built something on OpenDAL? Open a pull request that adds one
            JavaScript module under <code>website/data/ecosystem/</code>. We
            list projects that:
          </p>
          <ul className={styles.calloutList}>
            <li>
              have a published release on a public package registry (crates.io,
              PyPI, or Maven Central) that builds on a released OpenDAL crate or
              binding;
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
          <p className={styles.calloutNote}>
            Community projects are not ASF releases and are never added to the
            download page. Apache OpenDAL maintainers may remove a listing if
            the package is unavailable, unmaintained, incompatible, or violates
            ASF trademark or conduct policies.
          </p>
          <Link className={styles.calloutAction} to={LISTING_GUIDE_URL}>
            Read the listing guide →
          </Link>
        </section>
      </CatalogArticle>
    </Layout>
  );
}
