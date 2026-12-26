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
import {
  PageMetadata,
  HtmlClassNameProvider,
  ThemeClassNames,
  translateTagsPageTitle,
} from "@docusaurus/theme-common";
import Layout from "@theme/Layout";
import SearchMetadata from "@theme/SearchMetadata";
import styles from "@site/src/components/blog/blog.module.css";

export default function BlogTagsListPage({ tags }) {
  const title = translateTagsPageTitle();
  const list = Object.values(tags || {}).filter((t) => t.count > 0);

  return (
    <HtmlClassNameProvider
      className={[
        ThemeClassNames.wrapper.blogPages,
        ThemeClassNames.page.blogTagsListPage,
      ].join(" ")}
    >
      <PageMetadata
        title={title}
        description="Browse Apache OpenDAL blog posts by topic."
      />
      <SearchMetadata tag="blog_tags_list" />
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
                  <span className="odl-eyebrow">Blog · Tags</span>
                </div>
                <h1 className={styles.biTitle}>{title}</h1>
                <p className={styles.biSub}>
                  Browse Apache OpenDAL articles by topic.
                </p>
              </div>
            </header>

            <div className={styles.tagGrid}>
              {list.map((tag) => (
                <Link
                  key={tag.permalink}
                  className={styles.tagCard}
                  to={tag.permalink}
                >
                  <div className={styles.tagCardHead}>
                    <h2 className={styles.tagCardTitle}>{tag.label}</h2>
                    <span className={styles.tagCardCount}>
                      {tag.count} {tag.count === 1 ? "post" : "posts"}
                    </span>
                  </div>
                  {tag.description && (
                    <p className={styles.tagCardDesc}>{tag.description}</p>
                  )}
                </Link>
              ))}
            </div>
          </div>
        </main>
      </Layout>
    </HtmlClassNameProvider>
  );
}
