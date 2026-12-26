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
import Link from "@docusaurus/Link";
import useBaseUrl from "@docusaurus/useBaseUrl";
import { useBlogPost } from "@docusaurus/plugin-content-blog/client";
import BlogPostPaginator from "@theme/BlogPostPaginator";
import styles from "@site/src/components/blog/blog.module.css";

function DiscussIcon() {
  return (
    <svg
      viewBox="0 0 24 24"
      fill="none"
      stroke="currentColor"
      strokeWidth="1.6"
      strokeLinejoin="round"
      aria-hidden="true"
    >
      <path d="M4 5h16v10H9l-5 4V5Z" />
    </svg>
  );
}

function RssIcon() {
  return (
    <svg viewBox="0 0 16 16" fill="currentColor" aria-hidden="true">
      <path d="M2 2.75A.75.75 0 0 1 2.75 2 11.25 11.25 0 0 1 14 13.25a.75.75 0 0 1-1.5 0A9.75 9.75 0 0 0 2.75 3.5.75.75 0 0 1 2 2.75Zm0 4.5a.75.75 0 0 1 .75-.75 6.75 6.75 0 0 1 6.75 6.75.75.75 0 0 1-1.5 0A5.25 5.25 0 0 0 2.75 8 .75.75 0 0 1 2 7.25ZM3.5 14a1.5 1.5 0 1 1 0-3 1.5 1.5 0 0 1 0 3Z" />
    </svg>
  );
}

export default function BlogPostItemFooter() {
  const { metadata } = useBlogPost();
  const { tags, editUrl, nextItem, prevItem } = metadata;
  const rssUrl = useBaseUrl("/blog/rss.xml");

  return (
    <footer className={styles.postFoot}>
      <div className={styles.footMeta}>
        <div className={styles.footTags}>
          {tags.length > 0 && (
            <>
              <span>Tagged</span>
              {tags.map((tag) => (
                <Link
                  key={tag.permalink}
                  className={styles.pill}
                  to={tag.permalink}
                >
                  {tag.label}
                </Link>
              ))}
            </>
          )}
        </div>
        {editUrl && (
          <a
            className={styles.editLink}
            href={editUrl}
            target="_blank"
            rel="noopener noreferrer"
          >
            Suggest an edit ↗
          </a>
        )}
      </div>

      {(nextItem || prevItem) && (
        <BlogPostPaginator nextItem={nextItem} prevItem={prevItem} />
      )}

      <div className={styles.nextSteps}>
        <a
          href="https://github.com/apache/opendal/discussions"
          target="_blank"
          rel="noopener noreferrer"
        >
          <DiscussIcon />
          <span>
            <b>Discuss on GitHub</b>
            <small>Questions and follow-ups in Discussions</small>
          </span>
        </a>
        <a href={rssUrl}>
          <RssIcon />
          <span>
            <b>Subscribe via RSS</b>
            <small>New posts in your feed reader</small>
          </span>
        </a>
      </div>
    </footer>
  );
}
