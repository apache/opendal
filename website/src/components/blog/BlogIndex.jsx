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
import Byline from "./Byline";
import TagBar from "./TagBar";
import {
  formatFullDate,
  formatMonthDay,
  formatReadingTime,
  groupPostsByYear,
} from "./format";
import styles from "./blog.module.css";

function RssIcon() {
  return (
    <svg viewBox="0 0 16 16" fill="currentColor" aria-hidden="true">
      <path d="M2 2.75A.75.75 0 0 1 2.75 2 11.25 11.25 0 0 1 14 13.25a.75.75 0 0 1-1.5 0A9.75 9.75 0 0 0 2.75 3.5.75.75 0 0 1 2 2.75Zm0 4.5a.75.75 0 0 1 .75-.75 6.75 6.75 0 0 1 6.75 6.75.75.75 0 0 1-1.5 0A5.25 5.25 0 0 0 2.75 8 .75.75 0 0 1 2 7.25ZM3.5 14a1.5 1.5 0 1 1 0-3 1.5 1.5 0 0 1 0 3Z" />
    </svg>
  );
}

function FeaturedPost({ item }) {
  const { metadata, assets } = item.content;
  const image = assets?.image || metadata.frontMatter?.image;
  const primaryTag = metadata.tags?.[0];
  const readTime = formatReadingTime(metadata.readingTime);

  return (
    <Link
      className={[styles.feat, !image && styles.featNoImage]
        .filter(Boolean)
        .join(" ")}
      to={metadata.permalink}
      aria-label={`Read: ${metadata.title}`}
    >
      <div className={styles.featBody}>
        <span className="odl-eyebrow">
          Featured{primaryTag ? ` · ${primaryTag.label}` : ""}
        </span>
        <h2 className={styles.featTitle}>{metadata.title}</h2>
        {metadata.description && (
          <p className={styles.featDesc}>{metadata.description}</p>
        )}
        <div className={styles.featFoot}>
          <Byline authors={metadata.authors} size="md" />
          <div className={styles.featRow}>
            <span className={styles.featMeta}>
              <time dateTime={metadata.date}>{formatFullDate(metadata.date)}</time>
              {readTime && ` · ${readTime}`}
            </span>
            <span className={styles.featCta} aria-hidden="true">
              Read article →
            </span>
          </div>
        </div>
      </div>
      {image && (
        <div className={styles.featFig}>
          <img src={image} alt="" loading="eager" />
        </div>
      )}
    </Link>
  );
}

function PostRow({ item }) {
  const { metadata } = item.content;
  const monthDay = formatMonthDay(metadata.date);
  const readTime = formatReadingTime(metadata.readingTime);

  return (
    <li>
      <Link className={styles.row} to={metadata.permalink}>
        <time className={styles.rowDate} dateTime={metadata.date}>
          {monthDay}
        </time>
        <div className={styles.rowMain}>
          <h3 className={styles.rowTitle}>{metadata.title}</h3>
          {metadata.description && (
            <p className={styles.rowSum}>{metadata.description}</p>
          )}
          <div className={styles.rowMeta}>
            {metadata.tags?.map((tag) => (
              <span key={tag.permalink} className={styles.pill}>
                {tag.label}
              </span>
            ))}
            <Byline authors={metadata.authors} compact />
            {readTime && (
              <>
                <span className={styles.sep} aria-hidden="true">
                  ·
                </span>
                <span>{readTime}</span>
              </>
            )}
            <span className={styles.rowWhen}>
              <span className={styles.sep} aria-hidden="true">
                ·{" "}
              </span>
              {monthDay}
            </span>
          </div>
        </div>
      </Link>
    </li>
  );
}

export default function BlogIndex({ items = [], activeTag, blogDescription }) {
  const rssUrl = useBaseUrl("/blog/rss.xml");
  const atomUrl = useBaseUrl("/blog/atom.xml");
  const isAll = !activeTag;
  const featuredItem = isAll && items.length > 0 ? items[0] : null;
  const listItems = featuredItem ? items.slice(1) : items;
  const yearGroups = groupPostsByYear(listItems);

  const eyebrow = isAll ? "Blog" : "Blog · Tag";
  const heading = isAll
    ? "Engineering notes, use cases and project news"
    : activeTag.label;
  const subtitle = isAll
    ? blogDescription ||
      "Stories from the people who build and run Apache OpenDAL™: production use cases, deep dives into internals, releases, and community announcements."
    : activeTag.description;

  const totalShown = items.length;
  const endNote = isAll
    ? `All ${totalShown} ${totalShown === 1 ? "post is" : "posts are"} shown.`
    : `${totalShown} ${totalShown === 1 ? "post" : "posts"} tagged “${activeTag.label}”.`;

  return (
    <main className={styles.pageMain}>
      <div className={styles.wrap}>
        <header className={styles.biHead}>
          <div>
            <span className="odl-eyebrow">{eyebrow}</span>
            <h1 className={styles.biTitle}>{heading}</h1>
            {subtitle && <p className={styles.biSub}>{subtitle}</p>}
          </div>
          <div className={styles.biActions}>
            <a className={styles.btn} href={rssUrl}>
              <RssIcon />
              Subscribe via RSS
            </a>
            <a className={styles.textLink} href={atomUrl}>
              Atom
            </a>
          </div>
        </header>

        <TagBar
          activeTagPermalink={activeTag?.permalink}
          visibleCount={totalShown}
        />

        {featuredItem && <FeaturedPost item={featuredItem} />}

        {yearGroups.length > 0 ? (
          <div>
            {yearGroups.map(({ year, posts }) => (
              <section key={year} className={styles.yr}>
                <h2 className={styles.yrLabel}>{year}</h2>
                <ol className={styles.rows}>
                  {posts.map((item) => (
                    <PostRow
                      key={item.content.metadata.permalink}
                      item={item}
                    />
                  ))}
                </ol>
              </section>
            ))}
          </div>
        ) : (
          !featuredItem && (
            <p className={styles.empty}>No posts with this tag yet.</p>
          )
        )}

        <div className={styles.biEnd}>
          <span>{endNote}</span>
          <span className={styles.biEndLinks}>
            <Link to="/blog/archive">Archive</Link>
            <span aria-hidden="true"> · </span>
            <Link to="/blog/tags">All tags</Link>
            <span aria-hidden="true"> · </span>
            <a href={rssUrl}>RSS</a>
          </span>
        </div>
      </div>
    </main>
  );
}
