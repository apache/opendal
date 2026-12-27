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
import {
  HtmlClassNameProvider,
  ThemeClassNames,
} from "@docusaurus/theme-common";
import {
  BlogPostProvider,
  useBlogPost,
} from "@docusaurus/plugin-content-blog/client";
import Layout from "@theme/Layout";
import BlogPostItemHeader from "@theme/BlogPostItem/Header";
import BlogPostItemContent from "@theme/BlogPostItem/Content";
import BlogPostItemFooter from "@theme/BlogPostItem/Footer";
import BlogPostPageMetadata from "@theme/BlogPostPage/Metadata";
import BlogPostPageStructuredData from "@theme/BlogPostPage/StructuredData";
import TOC from "@theme/TOC";
import ContentVisibility from "@theme/ContentVisibility";
import styles from "@site/src/components/blog/blog.module.css";

function BlogPostPageContent({ children }) {
  const { metadata, toc } = useBlogPost();
  const {
    frontMatter: {
      hide_table_of_contents: hideTableOfContents,
      toc_min_heading_level: tocMinHeadingLevel,
      toc_max_heading_level: tocMaxHeadingLevel,
    },
  } = metadata;

  const showToc = !hideTableOfContents && toc.length > 0;

  function scrollToTop() {
    if (typeof window !== "undefined") {
      window.scrollTo({ top: 0, behavior: "smooth" });
    }
  }

  return (
    <Layout>
      <main className={styles.pageMain}>
        <article className={styles.post}>
          <div className={styles.postColumn}>
            <ContentVisibility metadata={metadata} />
            <BlogPostItemHeader />
            <BlogPostItemContent className={styles.prose}>
              {children}
            </BlogPostItemContent>
            <BlogPostItemFooter />
          </div>

          {showToc && (
            <aside className={styles.tocAside} aria-label="On this page">
              <p className={styles.tocTitle}>On this page</p>
              <TOC
                toc={toc}
                minHeadingLevel={tocMinHeadingLevel}
                maxHeadingLevel={tocMaxHeadingLevel}
              />
              <button
                type="button"
                className={styles.tocTop}
                onClick={scrollToTop}
              >
                ↑ Back to top
              </button>
            </aside>
          )}
        </article>
      </main>
    </Layout>
  );
}

export default function BlogPostPage(props) {
  const BlogPostContent = props.content;
  return (
    <BlogPostProvider content={props.content} isBlogPostPage>
      <HtmlClassNameProvider
        className={[
          ThemeClassNames.wrapper.blogPages,
          ThemeClassNames.page.blogPostPage,
        ].join(" ")}
      >
        <BlogPostPageMetadata />
        <BlogPostPageStructuredData />
        <BlogPostPageContent>
          <BlogPostContent />
        </BlogPostPageContent>
      </HtmlClassNameProvider>
    </BlogPostProvider>
  );
}
