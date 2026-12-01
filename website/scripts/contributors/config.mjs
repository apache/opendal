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

// What the contributors page needs to know about OpenDAL: which tags are
// releases, which authors are bots, how a commit's scope maps to a part of
// the project, and the titles those parts give. The scripts next to this
// file know nothing about OpenDAL beyond it.

export default {
  owner: "apache",
  repo: "opendal",
  github: "https://github.com/apache/opendal",
  // where the page is published: builds other than the deploy number
  // newcomers after the table there (the deploy reads it from gh-pages; see
  // numbers.mjs)
  published: "https://opendal.apache.org/community/contributors/",

  // People who asked not to have a card: GitHub logins; for someone without
  // an account, their card id ("~zhang-san") or their name. They are left out
  // entirely, pictures included; everyone else keeps their number
  // (numbers.mjs).
  exclude: [],

  // Final releases of the core line. Release candidates are not releases,
  // and nor is a tag cut long after the version that follows it (v0.48.3
  // was tagged on main in 2025); model.mjs drops those.
  releaseTag: /^v\d+\.\d+\.\d+$/,

  // Commit authors that are not people.
  bots: /(\[bot\]$|^dependabot|^github-actions|^renovate|^copilot|^claude$|^devin-ai|^cursoragent|^codex)/i,
  junkName: /^(root|admin|ubuntu|user|unknown|od-[\w-]+-\d{6})$/i,
  junkEmail: /(example\.com|opendal\.apache\.org|slock\.local|noreply@anthropic|\[bot\]|bot@)/i,

  // The parts of OpenDAL a change lands in, read from its conventional-commit
  // scope, in the order they are shown, and the title each gives its author.
  areas: [
    { key: "service", label: "Services", role: "Storage Cartographer" },
    { key: "binding", label: "Bindings", role: "Polyglot Binder" },
    { key: "core", label: "Core", role: "Core Machinist" },
    { key: "layer", label: "Layers", role: "Layer Weaver" },
    { key: "integration", label: "Integrations", role: "Bridge Builder" },
    { key: "docs", label: "Docs", role: "Lorekeeper" },
    { key: "infra", label: "Tooling", role: "Toolsmith" },
  ],
  // Someone whose changes spread across four or more areas, none dominant.
  polymath: "All-Layer Polymath",
  // Contributions that are not code, and the title when most of what someone
  // did was one of these.
  kinds: [
    { key: "review", label: "Reviews", role: "Reviewer" },
    { key: "issue", label: "Issues", role: "Pathfinder" },
    { key: "discussion", label: "Discussions", role: "Guide" },
  ],

  area(type, scope, subject) {
    const t = (type || "").toLowerCase();
    const s = (scope || "").toLowerCase().split(/[,\s]+/)[0] || "";
    if (/^services?(\/|$)/.test(s)) return "service";
    if (/^bindings?(\/|$)/.test(s) || BINDINGS.has(s)) return "binding";
    if (LAYERS.test(s)) return "layer";
    if (INTEGRATIONS.test(s)) return "integration";
    if (DOCS.test(s) || ["docs", "doc", "website", "rfc"].includes(t)) return "docs";
    if (INFRA.test(s) || ["ci", "build", "chore", "test", "tests", "deps", "benches", "bench", "release", "style"].includes(t)) return "infra";
    if (CORE.test(s)) return "core";
    if (s && !s.includes("/")) return "service"; // a bare service name: s3, gcs, hdfs ...
    if (!s && /\b(service|backend|storage support|support for)\b/i.test(subject)) return "service";
    return "core";
  },

  // Where in OpenDAL a scope points, for the summits on a card:
  // "services/s3" -> "s3", "bindings/python" -> "python".
  place(scope) {
    if (!scope) return null;
    const s = scope.toLowerCase().split(/[,\s]+/)[0];
    const m = s.match(/^(?:services?|bindings?|layers?|integrations?|bin)\/([\w.-]+)/);
    if (m) return m[1];
    if (GENERIC.test(s)) return null;
    return s.includes("/") ? s.split("/").pop() : s;
  },
};

const BINDINGS = new Set("python nodejs java go c cpp dotnet ruby php haskell lua ocaml swift zig dart d kotlin".split(" "));
const INTEGRATIONS = /^(integrations?|bin|oli|oay|ofs|ovfs|object_store|object-store|unftp-sbe|dav-server|fuse|parquet|spring|cloud_filter|cloudfilter|virtiofs|fuse3|compat)\b/;
const LAYERS = /^(layers?|observability|metrics|tracing|retry|logging|prometheus|otel|opentelemetry|timeout|concurrent_limit|blocking|chaos|throttle|madsim|minitrace|fastrace|await_tree|async_backtrace|dtrace|capability_check|mime_guess|hotpath)\b/;
const CORE = /^(core|raw|types|io_util|http_util|ops|operator|capability|reader|writer|lister|services_?common|executor|buffer|context|error|path|api|scheme|config)\b/;
const DOCS = /^(docs?|website|rfc|blog|readme|site|book|examples?|community|governance)\b/;
const INFRA = /^(ci|release|deps|deps-dev|dev|github|tests?|behavior(_test)?|fuzz|benches?|bench|build|cargo|edge|odev|actions?|license|asf|asf.yaml|chore|scripts|makefile|msrv|clippy|fmt|typos|codecov|nix|docker)\b/;
const GENERIC = /^(ci|deps|deps-dev|release|dev|github|tests?|docs?|website|chore|build|services?|bindings?|layers?|integrations?|license|readme|all|\*|misc|general|io|asf|typo|deps-\w+)$/;
