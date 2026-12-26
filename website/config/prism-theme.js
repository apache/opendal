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

// Prism syntax themes aligned with DESIGN_SYSTEM.md:
// near-monochrome ink backbone with the single precise-blue accent.

/** @type {import('prism-react-renderer').PrismTheme} */
const light = {
  plain: {
    color: "var(--odl-fg)",
    backgroundColor: "var(--odl-code-bg)",
  },
  styles: [
    {
      types: ["comment", "prolog", "doctype", "cdata"],
      style: {
        color: "#6e7886",
        fontStyle: "italic",
      },
    },
    {
      types: ["punctuation", "operator"],
      style: {
        color: "#6e7886",
      },
    },
    {
      types: [
        "keyword",
        "tag",
        "selector",
        "atrule",
        "important",
        "macro",
        "directive",
        "attr-name",
        "property",
        "variable",
      ],
      style: {
        color: "#1e54e0",
        fontWeight: "500",
      },
    },
    {
      types: ["function", "method", "function-variable"],
      style: {
        color: "#163a97",
      },
    },
    {
      types: [
        "class-name",
        "maybe-class-name",
        "builtin",
        "namespace",
        "constant",
        "symbol",
        "boolean",
      ],
      style: {
        color: "#0a0d11",
        fontWeight: "600",
      },
    },
    {
      types: [
        "string",
        "char",
        "number",
        "attr-value",
        "regex",
        "url",
        "lifetime-annotation",
      ],
      style: {
        color: "#1846be",
      },
    },
    {
      types: ["deleted"],
      style: {
        color: "#d23b3b",
      },
    },
    {
      types: ["inserted"],
      style: {
        color: "#1a8f5e",
      },
    },
  ],
};

/** @type {import('prism-react-renderer').PrismTheme} */
const dark = {
  plain: {
    color: "var(--odl-fg)",
    backgroundColor: "var(--odl-code-bg)",
  },
  styles: [
    {
      types: ["comment", "prolog", "doctype", "cdata"],
      style: {
        color: "#7f8b98",
        fontStyle: "italic",
      },
    },
    {
      types: ["punctuation", "operator"],
      style: {
        color: "#9aa6b3",
      },
    },
    {
      types: [
        "keyword",
        "tag",
        "selector",
        "atrule",
        "important",
        "macro",
        "directive",
        "attr-name",
        "property",
        "variable",
      ],
      style: {
        color: "#85a9ff",
        fontWeight: "500",
      },
    },
    {
      types: ["function", "method", "function-variable"],
      style: {
        color: "#b4ccff",
      },
    },
    {
      types: [
        "class-name",
        "maybe-class-name",
        "builtin",
        "namespace",
        "constant",
        "symbol",
        "boolean",
      ],
      style: {
        color: "#f6f8fa",
        fontWeight: "600",
      },
    },
    {
      types: [
        "string",
        "char",
        "number",
        "attr-value",
        "regex",
        "url",
        "lifetime-annotation",
      ],
      style: {
        color: "#b4ccff",
      },
    },
    {
      types: ["deleted"],
      style: {
        color: "#f06363",
      },
    },
    {
      types: ["inserted"],
      style: {
        color: "#36c08a",
      },
    },
  ],
};

module.exports = { light, dark };
