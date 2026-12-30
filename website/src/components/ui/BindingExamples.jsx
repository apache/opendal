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
import CodeBlock from "@theme/CodeBlock";
import { useLocation } from "@docusaurus/router";
import Tabs from "./Tabs";

const LANGUAGE_ALIASES = {
  "c++": "cpp",
  cplusplus: "cpp",
  cpp: "cpp",
  cxx: "cpp",
};

// The optional final segment selects a binding on service and layer pages.
function bindingFromPath(pathname, slug, available) {
  const segments = pathname.split("/").filter(Boolean);
  const idx = segments.lastIndexOf(slug);
  const tail = idx >= 0 ? segments[idx + 1] : undefined;
  return tail && available.includes(tail) ? tail : undefined;
}

function normalizeLanguage(value) {
  const normalized = value.trim().toLowerCase();
  return LANGUAGE_ALIASES[normalized] || normalized;
}

function safeDecodeURIComponent(value) {
  try {
    return decodeURIComponent(value);
  } catch {
    return undefined;
  }
}

// Keep raw `+` characters intact so links like `?language=c++` select C++.
// URLSearchParams decodes `+` as a space because it follows form encoding.
function languageFromSearch(search) {
  const query = search.startsWith("?") ? search.slice(1) : search;
  for (const part of query.split("&")) {
    const separator = part.indexOf("=");
    const rawKey = separator === -1 ? part : part.slice(0, separator);
    const rawValue = separator === -1 ? "" : part.slice(separator + 1);
    const key = safeDecodeURIComponent(rawKey);
    if (key !== "language") {
      continue;
    }

    return safeDecodeURIComponent(rawValue);
  }

  return undefined;
}

function bindingFromSearch(search, examples) {
  const language = languageFromSearch(search);
  if (!language) {
    return undefined;
  }

  const normalized = normalizeLanguage(language);
  return examples.find(
    (example) =>
      normalizeLanguage(example.binding) === normalized ||
      normalizeLanguage(example.language) === normalized
  )?.binding;
}

export default function BindingExamples({ slug, examples, labels, id, children }) {
  const location = useLocation();
  const available = examples.map((e) => e.binding);
  const pathBinding =
    bindingFromPath(location.pathname, slug, available) || available[0];
  const [active, setActive] = useState(pathBinding);

  // Static HTML only knows the path. Apply query overrides after hydration.
  const queryBinding = bindingFromSearch(location.search, examples);
  useEffect(() => {
    setActive(queryBinding || pathBinding);
  }, [location.pathname, location.search, pathBinding, queryBinding]);

  const example = examples.find((e) => e.binding === active) || examples[0];

  if (!example) return null;

  return (
    <>
      <Tabs
        items={examples}
        activeId={example.binding}
        onChange={(e) => setActive(e.binding)}
        getId={(e) => e.binding}
        getLabel={(e) => labels[e.binding] || e.binding}
        aria-label="Choose a binding"
        controlsId={`${id}-panel`}
        id={`${id}-tabs`}
      />

      <div
        role="tabpanel"
        id={`${id}-panel`}
        aria-labelledby={`${id}-tabs-tab-${example.binding}`}
      >
        <CodeBlock language={example.language} title="Quick start">
          {example.minimal}
        </CodeBlock>
      </div>
      {children?.(example)}
    </>
  );
}
