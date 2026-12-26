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
import { useCodeBlockContext } from "@docusaurus/theme-common/internal";
import Container from "@theme/CodeBlock/Container";
import Title from "@theme/CodeBlock/Title";
import Content from "@theme/CodeBlock/Content";
import Buttons from "@theme/CodeBlock/Buttons";
import styles from "./styles.module.css";

const LANGUAGE_LABELS = {
  rs: "Rust",
  rust: "Rust",
  js: "JavaScript",
  jsx: "JSX",
  ts: "TypeScript",
  tsx: "TSX",
  py: "Python",
  python: "Python",
  sh: "Shell",
  bash: "Bash",
  zsh: "Shell",
  shell: "Shell",
  toml: "TOML",
  yaml: "YAML",
  yml: "YAML",
  json: "JSON",
  cpp: "C++",
  c: "C",
  csharp: "C#",
  cs: "C#",
  go: "Go",
  java: "Java",
  groovy: "Groovy",
  ruby: "Ruby",
  rb: "Ruby",
  php: "PHP",
  lua: "Lua",
  zig: "Zig",
  swift: "Swift",
  dart: "Dart",
  haskell: "Haskell",
  ocaml: "OCaml",
  sql: "SQL",
  xml: "XML",
  html: "HTML",
  css: "CSS",
  md: "Markdown",
  markdown: "Markdown",
  diff: "Diff",
  http: "HTTP",
  dockerfile: "Dockerfile",
};

function formatLanguage(language) {
  if (!language) return "";
  const lower = language.toLowerCase();
  if (lower === "text" || lower === "plain" || lower === "plaintext") return "";
  return LANGUAGE_LABELS[lower] || language;
}

export default function CodeBlockLayout({ className }) {
  const { metadata } = useCodeBlockContext();
  const langLabel = formatLanguage(metadata.language);
  const showHeader = Boolean(metadata.title || langLabel);

  return (
    <Container
      as="div"
      className={[className, metadata.className, styles.container]
        .filter(Boolean)
        .join(" ")}
    >
      {showHeader && (
        <div className={styles.codeBar}>
          <div className={styles.codeBarMeta}>
            {langLabel && <span className={styles.codeLang}>{langLabel}</span>}
            {metadata.title && (
              <span className={styles.codeTitle}>
                <Title>{metadata.title}</Title>
              </span>
            )}
          </div>
          <Buttons className={styles.barButtons} />
        </div>
      )}
      <div className={styles.codeBlockContent}>
        <Content />
        {!showHeader && <Buttons />}
      </div>
    </Container>
  );
}
