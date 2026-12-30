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

import React, { useEffect, useState } from "react";
import Head from "@docusaurus/Head";
import useBaseUrl from "@docusaurus/useBaseUrl";
import Breadcrumb from "./Breadcrumb";
import styles from "./breadcrumb.module.css";

function MarkdownActions({ url }) {
  const [status, setStatus] = useState("");
  useEffect(() => {
    if (!status || status === "Copying…") return;
    const timer = setTimeout(() => setStatus(""), 2500);
    return () => clearTimeout(timer);
  }, [status]);

  async function copy() {
    setStatus("Copying…");
    try {
      const response = await fetch(url);
      if (!response.ok) throw new Error("Markdown unavailable");
      const markdown = await response.text();
      if (!markdown.startsWith("# ")) throw new Error("Expected a Markdown page");
      await navigator.clipboard.writeText(markdown);
      setStatus("Copied");
    } catch {
      setStatus("Copy failed");
    }
  }

  return (
    <div className={styles.actions}>
      <button type="button" onClick={copy} disabled={status === "Copying…"}>
        <span aria-live="polite">{status || "Copy Markdown"}</span>
      </button>
      <a href={url} aria-label="View Markdown">
        .md
      </a>
    </div>
  );
}

export default function CatalogBreadcrumb({ section, rootHref, slug, name = slug }) {
  const url = useBaseUrl(`${rootHref}${slug}.md`);
  return (
    <div className={styles.row}>
      <Head>
        <link rel="alternate" type="text/markdown" href={url} />
      </Head>
      <Breadcrumb
        aria-label="Breadcrumb"
        rootLabel={section}
        rootHref={rootHref}
        items={[{ label: name }]}
      />
      <MarkdownActions key={url} url={url} />
    </div>
  );
}
