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

// Rust has its own guide. Binding IDs match both the guide directory and icon.
const labels = {
  rust: "Rust",
  c: "C",
  cpp: "C++",
  d: "D",
  dart: "Dart",
  dotnet: ".NET",
  go: "Go",
  haskell: "Haskell",
  java: "Java",
  lua: "Lua",
  nodejs: "Node.js",
  ocaml: "OCaml",
  php: "PHP",
  python: "Python",
  ruby: "Ruby",
  swift: "Swift",
  zig: "Zig",
};

module.exports = Object.fromEntries(
  Object.entries(labels).map(([id, label]) => [
    id,
    {
      label,
      guide: id === "rust" ? "/docs/core" : `/docs/bindings/${id}`,
      icon: `/img/bindings/${id}.svg`,
      mono: id === "rust" || id === "java",
    },
  ])
);
