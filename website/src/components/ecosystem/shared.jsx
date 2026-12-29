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

// Building blocks shared by every surface that lists community projects: the
// index, detail pages, language guides, /services, and the landing page. Data
// comes from plugins/ecosystem-docs-plugin.js through global plugin data.

import React from "react";
import { usePluginData } from "@docusaurus/useGlobalData";
import { useBaseUrlUtils } from "@docusaurus/useBaseUrl";
import styles from "./styles.module.css";

export function useEcosystem() {
  return usePluginData("opendal-ecosystem-docs");
}

// Decorative: every use sits next to the language name.
export function LanguageIcon({ language, size = 16 }) {
  const { languages } = useEcosystem();
  const { withBaseUrl } = useBaseUrlUtils();
  const { icon, mono } = languages[language];
  return (
    <img
      className={mono ? `${styles.languageIcon} ${styles.languageIconMono}` : styles.languageIcon}
      src={withBaseUrl(icon)}
      alt=""
      width={size}
      height={size}
      style={{ width: size, height: size }}
      loading="lazy"
    />
  );
}

export function CommunityBadge() {
  return (
    <span className={styles.badge} title="Community-maintained outside the ASF">
      Community
    </span>
  );
}

// Renders a summary or paragraph string, turning `code` spans into <code>.
export function RichText({ text }) {
  return text.split(/(`[^`]+`)/g).map((part, index) =>
    part.length > 2 && part.startsWith("`") && part.endsWith("`") ? (
      <code key={index}>{part.slice(1, -1)}</code>
    ) : (
      <React.Fragment key={index}>{part}</React.Fragment>
    )
  );
}

export function plainSummary(text) {
  return text.replaceAll("`", "");
}

// The package coordinate plus its latest version, or an explicit unreleased
// marker so no surface implies an installable version that does not exist.
export function PackageLabel({ pkg }) {
  return (
    <span className={styles.package}>
      <code className={styles.packageCoordinate}>{pkg.coordinate}</code>
      {pkg.published ? (
        <span className={styles.packageVersion}>{pkg.version}</span>
      ) : (
        <span className={styles.packageUnreleased}>Unreleased</span>
      )}
    </span>
  );
}
