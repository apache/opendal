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
import { usePluginData } from "@docusaurus/useGlobalData";
import styles from "./blog.module.css";

function normalizePath(path) {
  return String(path || "").replace(/\/+$/, "") || "/";
}

export default function TagBar({ activeTagPermalink, visibleCount }) {
  const data = usePluginData("opendal-blog-tags-index") || {
    totalPosts: visibleCount,
    tags: [],
  };
  const isAll = !activeTagPermalink;
  const activeNormalized = normalizePath(activeTagPermalink);
  const count = typeof visibleCount === "number" ? visibleCount : data.totalPosts;

  return (
    <div className={styles.filters}>
      <nav className={styles.chips} aria-label="Filter posts by tag">
        <Link
          className={styles.chip}
          to="/blog"
          aria-current={isAll ? "page" : undefined}
        >
          All <b>{data.totalPosts}</b>
        </Link>
        {data.tags.map((tag) => {
          const isActive =
            !isAll && normalizePath(tag.permalink) === activeNormalized;
          return (
            <Link
              key={tag.permalink}
              className={styles.chip}
              to={tag.permalink}
              aria-current={isActive ? "page" : undefined}
            >
              {tag.label} <b>{tag.count}</b>
            </Link>
          );
        })}
      </nav>
      <span className={styles.filtersCount}>
        {count} {count === 1 ? "post" : "posts"}
      </span>
    </div>
  );
}
