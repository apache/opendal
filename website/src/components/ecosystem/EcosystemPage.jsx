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
import Heading from "@theme/Heading";
import Link from "@docusaurus/Link";
import CodeBlock from "@theme/CodeBlock";
import Breadcrumb from "../ui/Breadcrumb";
import {
  CommunityBadge,
  LanguageIcon,
  PackageLabel,
  RichText,
  plainSummary,
  useEcosystem,
} from "./shared";
import styles from "./styles.module.css";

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

export default function EcosystemPage({ data: entry }) {
  const { kinds, languages, registries } = useEcosystem();
  const language = languages[entry.language];
  const { links, package: pkg } = entry;

  const keyLinks = [
    { label: "Repository", to: links.repo },
    { label: "README", to: links.readme },
    { label: "Package", detail: registries[pkg.ecosystem], to: links.registry },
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
    ...(entry.kind === "service" ? [{ label: "Built-in services", to: "/services" }] : []),
  ];

  return (
    <Layout title={`${entry.name} | Ecosystem`} description={plainSummary(entry.summary)}>
      <div className={`${styles.page} ${styles.detailPage}`}>
        <Breadcrumb
          aria-label="Breadcrumb"
          rootLabel="Ecosystem"
          rootHref="/ecosystem"
          items={[{ label: entry.name }]}
        />

        <header className={styles.detailHeader}>
          <div className={styles.cardMeta}>
            <CommunityBadge />
            <span className={styles.tag}>{kinds[entry.kind].label}</span>
            <span className={styles.tag}>
              <LanguageIcon language={entry.language} size={14} />
              {language.label}
            </span>
          </div>
          <h1 className={styles.title}>{entry.name}</h1>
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
              <dt>Verified</dt>
              <dd>
                {entry.verifiedVersion === "unreleased"
                  ? "main branch (no release yet)"
                  : entry.verifiedVersion}
              </dd>
            </div>
            <div>
              <dt>Works with</dt>
              <dd>{entry.compatibleOpendal}</dd>
            </div>
            <div>
              <dt>Maintainer</dt>
              <dd>{entry.maintainer}</dd>
            </div>
          </dl>
          {pkg.note && <p className={styles.hint}>{pkg.note}</p>}

          <p className={styles.notice}>
            Maintained by {entry.maintainer} outside the Apache Software
            Foundation. Community releases are not ASF releases.{" "}
            <Link to="/ecosystem">About the ecosystem</Link>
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
      </div>
    </Layout>
  );
}
