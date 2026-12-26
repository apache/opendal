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
import styles from "@site/src/components/blog/blog.module.css";

export default function BlogPostPaginator({ nextItem, prevItem }) {
  if (!nextItem && !prevItem) return null;
  const single = !(nextItem && prevItem);

  return (
    <nav className={styles.pager} aria-label="Blog post navigation">
      {prevItem && (
        <Link
          className={[styles.pagerCard, single && styles.pagerSpan]
            .filter(Boolean)
            .join(" ")}
          to={prevItem.permalink}
        >
          <span className={styles.pagerLabel}>← Newer post</span>
          <span className={styles.pagerTitle}>{prevItem.title}</span>
        </Link>
      )}
      {nextItem && (
        <Link
          className={[
            styles.pagerCard,
            styles.pagerOlder,
            single && styles.pagerSpan,
          ]
            .filter(Boolean)
            .join(" ")}
          to={nextItem.permalink}
        >
          <span className={styles.pagerLabel}>Older post →</span>
          <span className={styles.pagerTitle}>{nextItem.title}</span>
        </Link>
      )}
    </nav>
  );
}
