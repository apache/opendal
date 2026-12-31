# Licensed to the Apache Software Foundation (ASF) under one
# or more contributor license agreements.  See the NOTICE file
# distributed with this work for additional information
# regarding copyright ownership.  The ASF licenses this file
# to you under the Apache License, Version 2.0 (the
# "License"); you may not use this file except in compliance
# with the License.  You may obtain a copy of the License at
#
#   http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing,
# software distributed under the License is distributed on an
# "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
# KIND, either express or implied.  See the License for the
# specific language governing permissions and limitations
# under the License.

using Workerd = import "/workerd/workerd.capnp";

const config :Workerd.Config = (services = [
  (name = "memory", worker = (
    compatibilityDate = "2026-12-01",
    bindings = [(name = "APP", service = "memory")],
    modules = [
      (name = "workers.mjs", esModule = embed "workers.mjs"),
      (name = "reads.mjs", esModule = embed "reads.mjs"),
      (name = "@opendal/web", esModule = embed "../../opendal/dist/index.js"),
      (name = "@opendal/adapter.js", esModule = embed "../../opendal/dist/adapter.js"),
      (name = "@opendal/memory.js", esModule = embed "../../opendal/dist/memory.js"),
      (name = "@opendal/operator.js", esModule = embed "../../opendal/dist/operator.js"),
      (name = "index.js", esModule = embed "../../dist/workers/index.js"),
      (name = "bundle.js", esModule = embed "../../dist/workers/bundle.js"),
      (name = "manifest.js", esModule = embed "../../dist/workers/manifest.js"),
      # workerd resolves bare imports relative to each importer, including the glue.
      (name = "pkg/@opendal/web", esModule = "export * from '../../@opendal/web';"),
      (name = "pkg/opendal.js", esModule = embed "../../dist/workers/pkg/opendal.js"),
      (name = "pkg/opendal_bg.wasm", wasm = embed "../../dist/workers/pkg/opendal_bg.wasm"),
    ],
  )),
]);
