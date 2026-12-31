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
import CatalogArticle from "./CatalogArticle";
import Heading from "@theme/Heading";
import Link from "@docusaurus/Link";
import CodeBlock from "@theme/CodeBlock";
import CatalogBreadcrumb from "./CatalogBreadcrumb";
import languages from "@site/data/bindings";
import {
  CommunityBadge,
  LanguageIcon,
  PackageLabel,
  RichText,
  plainSummary,
} from "./Community";
import styles from "./community.module.css";

// Paragraphs are strings with optional `code` spans; code blocks are objects.
function Section({ id, title, blocks }) {
  return (
    <section className={styles.detailSection}>
      <Heading as="h2" id={id}>
        {title}
      </Heading>
      {blocks.map((block, index) =>
        typeof block === "string" ? (
          <p key={index}>
            <RichText text={block} />
          </p>
        ) : (
          <CodeBlock key={index} language={block.language} title={block.title}>
            {block.code}
          </CodeBlock>
        )
      )}
    </section>
  );
}

function LinkList({ items }) {
  return (
    <ul className={styles.linkList}>
      {items.map((item) => (
        <li key={item.to}>
          <Link to={item.to} className={styles.linkItem}>
            <span>{item.label}</span>
            {item.detail && <span className={styles.linkDetail}>{item.detail}</span>}
          </Link>
        </li>
      ))}
    </ul>
  );
}

export default function CommunityPage({
  entry, section, rootHref, name, tag, registry, children,
}) {
  const language = languages[entry.language];
  const { links, package: pkg } = entry;

  const keyLinks = [
    { label: "Repository", to: links.repo },
    { label: "README", to: links.readme },
    { label: "Package", detail: registry, to: links.registry },
    { label: "API docs", to: links.docs },
    { label: "Releases", to: links.releases },
    { label: "Issues", to: links.issues },
  ].filter((item) => item.to);

  const relatedDocs = [
    { label: `${language.label} guide`, to: language.guide },
    {
      label: "Operator configuration spec",
      to: "/docs/specifications/operator-configuration",
    },
  ];

  return (
    <Layout title={`${name} | ${section}`} description={plainSummary(entry.summary)}>
      <CatalogArticle className={`${styles.page} ${styles.detailPage}`}>
        <CatalogBreadcrumb
          section={section}
          rootHref={rootHref}
          slug={entry.scheme ?? entry.slug}
          name={name}
        />

        <header className={styles.detailHeader}>
          <div className={styles.cardMeta}>
            <CommunityBadge />
            <span className={styles.tag}>{tag}</span>
            <span className={styles.tag}>
              <LanguageIcon language={entry.language} size={14} />
              {language.label}
            </span>
          </div>
          <h1 className={styles.title}>{name}</h1>
          <p className={styles.detailTitle}>{entry.title}</p>
          <p className={styles.subtitle}>
            <RichText text={entry.summary} />
          </p>

          <dl className={styles.facts}>
            <div>
              <dt>Package</dt>
              <dd>
                <PackageLabel pkg={pkg} />
              </dd>
            </div>
            <div>
              <dt>{pkg.examplesUnavailable ? "Examples" : "Examples verified with"}</dt>
              <dd>{pkg.examplesUnavailable ? "Unavailable" : entry.verifiedVersion}</dd>
            </div>
            {pkg.version && (
              <div>
                <dt>OpenDAL requirement for {pkg.version}</dt>
                <dd>{entry.compatibleOpendal ?? "Unknown"}</dd>
              </div>
            )}
            <div>
              <dt>Maintainer</dt>
              <dd>{entry.maintainer}</dd>
            </div>
          </dl>
          {pkg.note && <p className={styles.hint}>{pkg.note}</p>}

          <p className={styles.notice}>
            Maintained by {entry.maintainer} outside the Apache Software
            Foundation. Community releases are not ASF releases, and the Apache
            OpenDAL PMC does not maintain, endorse, support, or handle security
            issues for this project. {!pkg.examplesUnavailable && children}
          </p>
        </header>

        <div className={styles.detailGrid}>
          <div className={styles.detailMain}>
            <Section id="installation" title="Installation" blocks={entry.installation} />
            <Section id="quickstart" title="Quickstart" blocks={entry.quickstart} />
          </div>

          <aside className={styles.detailAside}>
            <nav className={styles.panel} aria-labelledby="key-links">
              <h2 id="key-links" className={styles.panelTitle}>
                Key links &amp; files
              </h2>
              <LinkList items={keyLinks} />
              <h3 className={styles.panelSubtitle}>Upstream files</h3>
              <ul className={styles.linkList}>
                {links.files.map((file) => (
                  <li key={file.url}>
                    <Link to={file.url} className={`${styles.linkItem} ${styles.fileItem}`}>
                      {file.label}
                    </Link>
                  </li>
                ))}
              </ul>
            </nav>
            <nav className={styles.panel} aria-labelledby="related-docs">
              <h2 id="related-docs" className={styles.panelTitle}>
                Related OpenDAL docs
              </h2>
              <LinkList items={relatedDocs} />
            </nav>
          </aside>
        </div>
      </CatalogArticle>
    </Layout>
  );
}
