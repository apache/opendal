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
import { PageMetadata } from "@docusaurus/theme-common";
import Layout from "@theme/Layout";
import {
  formatMonthDay,
  formatYear,
} from "@site/src/components/blog/format";
import styles from "@site/src/components/blog/blog.module.css";

function groupArchivePosts(blogPosts) {
  const groups = new Map();
  for (const post of blogPosts || []) {
    const year = formatYear(post.metadata.date);
    if (!groups.has(year)) groups.set(year, []);
    groups.get(year).push(post);
  }
  return Array.from(groups.entries()).map(([year, posts]) => ({
    year,
    posts,
  }));
}

export default function BlogArchivePage({ archive }) {
  const posts = archive?.blogPosts || [];
  const yearGroups = groupArchivePosts(posts);

  return (
    <>
      <PageMetadata
        title="Blog Archive"
        description="Complete chronological archive of Apache OpenDAL blog posts."
      />
      <Layout>
        <main className={styles.pageMain}>
          <div className={styles.wrap}>
            <header className={styles.biHead}>
              <div>
                <Link className={styles.crumb} to="/blog">
                  <span className={styles.crumbArrow} aria-hidden="true">
                    ←
                  </span>{" "}
                  All posts
                </Link>
                <div style={{ marginTop: "16px" }}>
                  <span className="odl-eyebrow">Blog · Archive</span>
                </div>
                <h1 className={styles.biTitle}>Archive</h1>
                <p className={styles.biSub}>
                  Every post published on the Apache OpenDAL blog, ordered by
                  year.
                </p>
              </div>
            </header>

            <div>
              {yearGroups.map(({ year, posts: yearPosts }) => (
                <section key={year} className={styles.yr}>
                  <h2 className={styles.yrLabel} id={year}>
                    {year}
                  </h2>
                  <ol className={styles.rows}>
                    {yearPosts.map((post) => {
                      const monthDay = formatMonthDay(post.metadata.date);
                      return (
                        <li key={post.metadata.permalink}>
                          <Link
                            className={styles.row}
                            to={post.metadata.permalink}
                          >
                            <time
                              className={styles.rowDate}
                              dateTime={post.metadata.date}
                            >
                              {monthDay}
                            </time>
                            <div className={styles.rowMain}>
                              <h3 className={styles.rowTitle}>
                                {post.metadata.title}
                              </h3>
                              {post.metadata.description && (
                                <p className={styles.rowSum}>
                                  {post.metadata.description}
                                </p>
                              )}
                            </div>
                          </Link>
                        </li>
                      );
                    })}
                  </ol>
                </section>
              ))}
            </div>

            <div className={styles.biEnd}>
              <span>
                {posts.length} {posts.length === 1 ? "post" : "posts"} in total.
              </span>
              <span className={styles.biEndLinks}>
                <Link to="/blog">Blog</Link>
                <span aria-hidden="true"> · </span>
                <Link to="/blog/tags">All tags</Link>
              </span>
            </div>
          </div>
        </main>
      </Layout>
    </>
  );
}
