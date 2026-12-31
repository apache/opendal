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

import React, { useEffect, useRef } from "react";
import { useHistory, useLocation } from "@docusaurus/router";
import useIsBrowser from "@docusaurus/useIsBrowser";
import styles from "./catalog.module.css";

// Render the full catalog during hydration, then use the URL as the filter state.
export function useCatalogFilters(options) {
  const history = useHistory();
  const location = useLocation();
  const params = new URLSearchParams(useIsBrowser() ? location.search : "");
  const filters = {};
  for (const [key, ids] of Object.entries(options)) {
    const value = params.get(key);
    filters[key] = ids.includes(value) ? value : "all";
  }

  function update(changes) {
    const next = new URLSearchParams(location.search);
    for (const [key, value] of Object.entries(changes)) {
      if (value === "" || (key !== "q" && value === "all")) {
        next.delete(key);
      } else {
        next.set(key, value);
      }
    }
    history.replace({ ...location, search: next.toString() });
  }

  function reset() {
    const changes = { q: "" };
    for (const key of Object.keys(options)) changes[key] = "all";
    update(changes);
  }

  return { query: params.get("q") ?? "", ...filters, update, reset };
}

export function CatalogSearch({ label, placeholder, value, onChange }) {
  const input = useRef(null);
  useEffect(() => {
    function focusSearch(event) {
      if (
        event.key !== "/" || event.defaultPrevented || event.isComposing ||
        event.metaKey || event.ctrlKey || event.altKey ||
        event.target.isContentEditable ||
        event.target.closest?.("input, textarea, select, [role=textbox]")
      ) return;
      event.preventDefault();
      input.current.focus();
    }
    document.addEventListener("keydown", focusSearch);
    return () => document.removeEventListener("keydown", focusSearch);
  }, []);

  return (
    <label className={styles.search}>
      <input
        ref={input}
        type="search"
        aria-label={label}
        aria-keyshortcuts="/"
        placeholder={placeholder}
        value={value}
        onChange={(event) => onChange(event.target.value)}
        onKeyDown={(event) => {
          if (event.key === "Escape" && !event.nativeEvent.isComposing) {
            onChange("");
          }
        }}
      />
      <kbd aria-hidden="true">/</kbd>
    </label>
  );
}

export function FilterGroup({ label, options, value, onChange }) {
  return (
    <div className={styles.filterGroup} role="group" aria-label={label}>
      <span className={styles.filterLabel}>{label}</span>
      {options.map((option) => (
        <button
          type="button"
          key={option.id}
          className={styles.filterButton}
          aria-pressed={value === option.id}
          onClick={() => onChange(option.id)}
        >
          {option.label}
          <span className={styles.filterCount}>{option.count}</span>
        </button>
      ))}
    </div>
  );
}

export function EmptyResults({ children, onReset }) {
  return (
    <div role="status" className={styles.empty}>
      {children}
      <button type="button" className={styles.filterButton} onClick={onReset}>
        Reset filters
      </button>
    </div>
  );
}
