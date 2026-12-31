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

export * from "./adapter.js";
export { memory } from "./memory.js";

import { OpenDALError, type ServicePackage } from "./adapter.js";
import { Operator } from "./operator.js";
export { Operator };

function schemesOf(schemes: readonly string[]) {
  const names = new Set<string>();
  for (const scheme of schemes) {
    if (!/^[a-zA-Z][a-zA-Z0-9+.-]*$/.test(scheme) || names.has(scheme.toLowerCase())) {
      throw new OpenDALError("ConfigInvalid", "register", "Invalid or duplicate scheme");
    }
    names.add(scheme.toLowerCase());
  }
  if (!names.size) throw new OpenDALError("ConfigInvalid", "register", "Missing schemes");
  return names;
}

function validate(pkg: ServicePackage) {
  if (pkg.abiVersion !== "0.1") {
    throw new OpenDALError("ConfigInvalid", "register", "Incompatible package ABI");
  }
  return schemesOf(pkg.schemes);
}

type Loader = () => Promise<ServicePackage>;

export class OperatorRegistry {
  readonly #loaders = new Map<string, Loader>();

  register(pkg: ServicePackage, { override = false } = {}) {
    this.#install(validate(pkg), async () => pkg, override);
  }

  registerLoader(schemes: readonly string[], load: Loader, { override = false } = {}) {
    const expected = schemesOf(schemes);
    // All aliases share the import, never an instance or request resources.
    let pending: Promise<ServicePackage> | undefined;
    const resolve = async () => {
      const pkg = await load();
      const actual = validate(pkg);
      if (actual.size !== expected.size || [...actual].some((name) => !expected.has(name))) {
        throw new OpenDALError("ConfigInvalid", "load", "Package schemes differ from registration");
      }
      return pkg;
    };
    const cached = () => {
      // Store the promise before the loader can start another load of an alias.
      pending ??= Promise.resolve()
        .then(resolve)
        .catch((error) => {
          pending = undefined;
          throw error;
        });
      return pending;
    };
    this.#install(expected, cached, override);
  }

  #install(names: Set<string>, load: Loader, override: boolean) {
    if (!override && [...names].some((name) => this.#loaders.has(name))) {
      throw new OpenDALError("ConfigInvalid", "register", "Scheme already registered");
    }
    for (const name of names) this.#loaders.set(name, load);
  }

  async load(uri: string, options: Readonly<Record<string, string>> = {}): Promise<Operator> {
    const scheme = uri.split(":", 1)[0];
    if (!/^[a-zA-Z][a-zA-Z0-9+.-]*$/.test(scheme)) {
      throw new OpenDALError("ConfigInvalid", "load", "Invalid scheme");
    }
    const load = this.#loaders.get(scheme.toLowerCase());
    if (!load) throw new OpenDALError("Unsupported", "load", "Scheme is not registered");
    const entries = Object.entries(options);
    const pkg = await load();
    const instance = await pkg.instantiate({});
    try {
      const adapter = await instance.createAdapter(uri, entries, async () => {
        throw new OpenDALError("Unsupported", "fetch", "No HTTP transport installed");
      });
      return new Operator(adapter, instance);
    } catch (error) {
      try {
        await instance[Symbol.asyncDispose]();
      } catch {
        // Keep the adapter creation error when disposal also fails.
      }
      throw error;
    }
  }
}
