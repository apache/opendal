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
import Link from "@docusaurus/Link";
import { useBlogPost } from "@docusaurus/plugin-content-blog/client";
import TOCCollapsible from "@theme/TOCCollapsible";
import Byline from "@site/src/components/blog/Byline";
import {
  formatFullDate,
  formatReadingTime,
} from "@site/src/components/blog/format";
import styles from "@site/src/components/blog/blog.module.css";

function LinkIcon() {
  return (
    <svg
      viewBox="0 0 16 16"
      fill="none"
      stroke="currentColor"
      strokeWidth="1.5"
      strokeLinecap="round"
      aria-hidden="true"
    >
      <path d="M6.6 9.4a2.8 2.8 0 0 0 4 0l2.2-2.2a2.8 2.8 0 0 0-4-4l-.9.9M9.4 6.6a2.8 2.8 0 0 0-4 0L3.2 8.8a2.8 2.8 0 0 0 4 4l.9-.9" />
    </svg>
  );
}

function CheckIcon() {
  return (
    <svg
      viewBox="0 0 16 16"
      fill="none"
      stroke="currentColor"
      strokeWidth="1.8"
      strokeLinecap="round"
      strokeLinejoin="round"
      aria-hidden="true"
    >
      <path d="m3 8.5 3 3 7-7" />
    </svg>
  );
}

export default function BlogPostItemHeader() {
  const { metadata, toc } = useBlogPost();
  const {
    title,
    date,
    readingTime,
    authors,
    tags,
    frontMatter: {
      hide_table_of_contents: hideTableOfContents,
      toc_min_heading_level: tocMinHeadingLevel,
      toc_max_heading_level: tocMaxHeadingLevel,
    },
  } = metadata;

  const [copyState, setCopyState] = useState("idle");
  const copied = copyState === "copied";
  const primaryTag = tags?.[0];
  const readTime = formatReadingTime(readingTime);

  useEffect(() => {
    if (!copied) return;
    const timer = window.setTimeout(() => setCopyState("idle"), 1800);
    return () => window.clearTimeout(timer);
  }, [copied]);

  async function handleCopyLink() {
    setCopyState("pending");
    try {
      if (!window.isSecureContext || !navigator.clipboard?.writeText) {
        setCopyState("failed");
        return;
      }
      await navigator.clipboard.writeText(window.location.href);
      setCopyState("copied");
    } catch {
      setCopyState("failed");
    }
  }

  return (
    <header className={styles.postHead}>
      <Link className={styles.crumb} to="/blog">
        <span className={styles.crumbArrow} aria-hidden="true">
          ←
        </span>{" "}
        All posts
      </Link>

      <div className={["odl-eyebrow", styles.postEyebrow].join(" ")}>
        {primaryTag && (
          <>
            <Link to={primaryTag.permalink}>{primaryTag.label}</Link>
            <span className={styles.dot} aria-hidden="true">
              ·
            </span>
          </>
        )}
        <time dateTime={date}>{formatFullDate(date)}</time>
        {readTime && (
          <>
            <span className={styles.dot} aria-hidden="true">
              ·
            </span>
            <span>{readTime}</span>
          </>
        )}
      </div>

      <h1 className={styles.postTitle}>{title}</h1>

      <div className={styles.postByline}>
        <Byline authors={authors} size="lg" linkAuthors />
        <button
          type="button"
          className={[styles.iconBtn, copied && styles.iconBtnDone]
            .filter(Boolean)
            .join(" ")}
          onClick={handleCopyLink}
          disabled={copyState === "pending"}
          aria-label="Copy link to this post"
        >
          {copied ? <CheckIcon /> : <LinkIcon />}
          <span>{copied ? "Copied" : "Copy link"}</span>
        </button>
      </div>

      <div role="status">
        {copyState === "failed" &&
          "Couldn’t copy link. Copy the URL from the address bar."}
      </div>

      {!hideTableOfContents && toc.length > 0 && (
        <div className={styles.tocInline}>
          <TOCCollapsible
            toc={toc}
            minHeadingLevel={tocMinHeadingLevel}
            maxHeadingLevel={tocMaxHeadingLevel}
          />
        </div>
      )}
    </header>
  );
}
