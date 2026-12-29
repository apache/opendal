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

// Lists the community projects for one language inside its guide, for example
// `<EcosystemList language="java" />` in docs/20-bindings/java/01-overview.mdx.

import React from "react";
import Link from "@docusaurus/Link";
import { CommunityBadge, PackageLabel, RichText, useEcosystem } from "./shared";
import styles from "./styles.module.css";

export default function EcosystemList({ language }) {
  const { entries, kinds, languages } = useEcosystem();
  if (!Object.hasOwn(languages, language)) {
    throw new Error(`EcosystemList: unknown language "${language}"`);
  }
  const matches = entries.filter((entry) => entry.language === language);

  return (
    <div className={styles.docList}>
      <p className={styles.docListNote}>
        These projects are maintained by the community outside the Apache
        Software Foundation; community releases are not ASF releases.{" "}
        <Link to="/ecosystem">Browse the full ecosystem</Link>.
      </p>
      {matches.length === 0 ? (
        <p>No community project for {languages[language].label} is listed yet.</p>
      ) : (
        <ul className={styles.docItems}>
          {matches.map((entry) => (
            <li key={entry.slug}>
              <Link to={`/ecosystem/${entry.slug}`} className={styles.docItem}>
                <span className={styles.docItemHead}>
                  <span className={styles.docItemName}>{entry.name}</span>
                  <span className={styles.tag}>{kinds[entry.kind].label}</span>
                  <CommunityBadge />
                </span>
                <span className={styles.docItemSummary}>
                  <RichText text={entry.summary} />
                </span>
                <PackageLabel pkg={entry.package} />
              </Link>
            </li>
          ))}
        </ul>
      )}
    </div>
  );
}
