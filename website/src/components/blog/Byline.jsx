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

import React, { useState } from "react";
import { authorInitials } from "./format";
import styles from "./blog.module.css";

function Avatar({ author, size = "md" }) {
  const [failed, setFailed] = useState(false);
  const src = author?.imageURL;
  const sizeClass =
    size === "sm"
      ? styles.avatarSm
      : size === "lg"
        ? styles.avatarLg
        : styles.avatarMd;

  if (src && !failed) {
    return (
      <img
        className={[styles.avatar, styles.avatarImg, sizeClass]
          .filter(Boolean)
          .join(" ")}
        src={src}
        alt=""
        aria-hidden="true"
        loading="lazy"
        onError={() => setFailed(true)}
      />
    );
  }

  return (
    <span
      className={[styles.avatar, sizeClass].filter(Boolean).join(" ")}
      aria-hidden="true"
    >
      {authorInitials(author?.name)}
    </span>
  );
}

export default function Byline({
  authors = [],
  size = "md",
  linkAuthors = false,
  compact = false,
}) {
  if (!authors.length) return null;

  if (compact) {
    return (
      <span className={styles.compactByline}>
        <span className={styles.avatars}>
          {authors.map((author, idx) => (
            <Avatar key={author.key || author.name || idx} author={author} size="sm" />
          ))}
        </span>
        <span>{authors.map((a) => a.name).filter(Boolean).join(", ")}</span>
      </span>
    );
  }

  if (authors.length === 1) {
    const author = authors[0];
    const nameNode =
      linkAuthors && author.url ? (
        <a
          className={styles.bylineNameLink}
          href={author.url}
          target="_blank"
          rel="noopener noreferrer"
        >
          {author.name}
        </a>
      ) : (
        <span className={styles.bylineName}>{author.name}</span>
      );

    return (
      <div className={styles.byline}>
        <Avatar author={author} size={size} />
        <div className={styles.bylineText}>
          {nameNode}
          {author.title && (
            <span className={styles.bylineRole}>{author.title}</span>
          )}
        </div>
      </div>
    );
  }

  const sharedTitle = authors.every(
    (a) => a.title && a.title === authors[0].title,
  )
    ? authors[0].title
    : authors
        .map((a) => a.title)
        .filter(Boolean)
        .filter((v, i, arr) => arr.indexOf(v) === i)
        .join(" · ");

  return (
    <div className={styles.byline}>
      <span className={styles.avatars}>
        {authors.map((author, idx) => (
          <Avatar key={author.key || author.name || idx} author={author} size={size} />
        ))}
      </span>
      <div className={styles.bylineText}>
        <span className={styles.bylineName}>
          {authors.map((author, idx) => (
            <React.Fragment key={author.key || author.name || idx}>
              {idx > 0 && ", "}
              {linkAuthors && author.url ? (
                <a
                  className={styles.bylineNameLink}
                  href={author.url}
                  target="_blank"
                  rel="noopener noreferrer"
                >
                  {author.name}
                </a>
              ) : (
                author.name
              )}
            </React.Fragment>
          ))}
        </span>
        {sharedTitle && <span className={styles.bylineRole}>{sharedTitle}</span>}
      </div>
    </div>
  );
}
