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
import Layout from "@theme/Layout";
import Heading from "@theme/Heading";
import Link from "@docusaurus/Link";
import CodeBlock from "@theme/CodeBlock";
import languages from "@site/data/bindings";
import CatalogBreadcrumb from "../ui/CatalogBreadcrumb";
import BindingExamples from "../ui/BindingExamples";
import styles from "../services/styles.module.css";

function cx(...classNames) {
  return classNames.filter(Boolean).join(" ");
}

// Render inline `code` spans and external [label](https://...) links inside
// rustdoc prose without pulling in a full markdown renderer.
function renderRichText(text) {
  if (!text) return null;
  const tokenRe = /(`[^`]+`|\[[^\]]+\]\(https?:\/\/[^)]+\))/g;
  const parts = text.split(tokenRe);
  return parts.map((part, i) => {
    if (part.startsWith("`") && part.endsWith("`") && part.length > 1) {
      return <code key={i}>{part.slice(1, -1)}</code>;
    }
    const linkMatch = part.match(/^\[([^\]]+)\]\((https?:\/\/[^)]+)\)$/);
    if (linkMatch) {
      return (
        <a key={i} href={linkMatch[2]} target="_blank" rel="noopener noreferrer">
          {linkMatch[1]}
        </a>
      );
    }
    return <span key={i}>{part}</span>;
  });
}

function LayerConfigTable({ rows, bindingConfigs, registryName, bindingLabel }) {
  return (
    <div className={styles.tableWrap}>
      <table className={styles.table}>
        <thead className={styles.tableHead}>
          <tr className={styles.tableHeaderRow}>
            <th className={styles.tableHeaderCell} scope="col">
              Option
            </th>
            <th className={styles.tableHeaderCell} scope="col">
              Type
            </th>
            <th className={styles.tableHeaderCell} scope="col">
              Required
            </th>
            <th className={styles.tableHeaderCell} scope="col">
              Description
            </th>
          </tr>
        </thead>
        <tbody className={styles.tableBody}>
          {rows.map((c) => {
            const mapped = bindingConfigs?.[c.name] || null;
            const optionName = mapped
              ? mapped.name
              : registryName && c.registry_key
                ? `layer.${registryName}.${c.registry_key}`
                : c.name;
            const typeText = mapped
              ? mapped.unit
                ? `${mapped.type} (${mapped.unit})`
                : mapped.type
              : c.type;
            const required = mapped?.required ?? c.required;
            const defaultVal = mapped ? mapped.default : c.default;
            const rowClassName = cx(
              styles.tableRow,
              c.deprecated ? styles.deprecatedRow : ""
            );

            return (
              <tr key={c.name} className={rowClassName}>
                <td className={cx(styles.tableCell, styles.tableKeyCell)}>
                  <code className={styles.configKey}>{optionName}</code>
                  {c.deprecated && (
                    <span className={styles.badge}>deprecated</span>
                  )}
                  {!mapped && c.rust_only && (
                    <span className={styles.badge}>Rust only</span>
                  )}
                  {!mapped && !c.rust_only && registryName && c.registry_key && (
                    <span className={styles.chip}>registry config</span>
                  )}
                  {!mapped && !c.rust_only && (!registryName || !c.registry_key) && (
                    <span className={styles.chip}>
                      not in {bindingLabel}
                    </span>
                  )}
                  {defaultVal != null && (
                    <span className={styles.chip}>
                      default <code className={styles.chipCode}>{defaultVal}</code>
                    </span>
                  )}
                  {defaultVal == null && c.example != null && (
                    <span className={styles.chip}>
                      e.g. <code className={styles.chipCode}>{c.example}</code>
                    </span>
                  )}
                  {mapped &&
                    registryName &&
                    c.registry_key &&
                    optionName !== `layer.${registryName}.${c.registry_key}` && (
                      <span className={styles.chip}>
                        key{" "}
                        <code className={styles.chipCode}>
                          layer.{registryName}.{c.registry_key}
                        </code>
                      </span>
                    )}
                </td>
                <td className={styles.tableCell} data-label="Type">
                  <code>{typeText}</code>
                </td>
                <td className={styles.tableCell} data-label="Required">
                  {required ? "yes" : "no"}
                </td>
                <td
                  className={cx(styles.tableCell, styles.desc)}
                  data-label="Description"
                >
                  {renderRichText(mapped?.comments ?? c.comments)}
                  {c.values && c.values.length > 0 && (
                    <div className={styles.hint}>
                      Values:{" "}
                      {c.values.map((val, idx) => (
                        <React.Fragment key={val}>
                          {idx > 0 && ", "}
                          <code>{val}</code>
                        </React.Fragment>
                      ))}
                    </div>
                  )}
                  {c.deprecated && c.deprecated.note && (
                    <div className={styles.deprecatedNote}>
                      {`Deprecated${
                        c.deprecated.since ? ` since ${c.deprecated.since}` : ""
                      }: `}
                      {renderRichText(c.deprecated.note)}
                    </div>
                  )}
                </td>
              </tr>
            );
          })}
        </tbody>
      </table>
    </div>
  );
}

export default function LayerPage({ data }) {
  const {
    slug,
    name,
    description,
    note,
    feature,
    registry_name: registryName,
    deprecated,
    groups = [],
    configs = [],
    examples,
    labels,
  } = data;
  const [showOtherOptions, setShowOtherOptions] = useState(false);

  return (
    <Layout title={`${slug} | Layers`} description={description}>
      <article className={styles.page}>
        <CatalogBreadcrumb section="Layers" rootHref="/layers/" slug={slug} />
        <header className={styles.header}>
          <h1 className={styles.title}>
            {slug}
            {deprecated && <span className={styles.badge}>deprecated</span>}
          </h1>
          <div className="markdown">
            <p className={styles.subtitle}>
              <code>{name}</code> · {description}
            </p>
            {deprecated?.note && (
              <p className={styles.deprecatedNote}>
                Deprecated: {renderRichText(deprecated.note)}
              </p>
            )}
            {note && <p>{renderRichText(note)}</p>}
          </div>
        </header>

        <BindingExamples
          id="layer-example"
          slug={slug}
          examples={examples}
          labels={labels}
        >
          {(example) => {
            const bindingLabel = labels[example.binding] || example.binding;
            const bindingConfigs = example.configs || {};
            const extraConfigs = example.extra_configs || [];
            const mappedCount = configs.filter(
              (c) => Boolean(bindingConfigs[c.name])
            ).length;
            const totalBindingCount = mappedCount + extraConfigs.length;
            const unmappedCount = configs.length - mappedCount;
            const extraRows = extraConfigs.map((c) => ({
              ...c,
              group: "General",
              _bindingSpecific: true,
            }));
            const extraBindingMap = Object.fromEntries(
              extraConfigs.map((c) => [
                c.name,
                { name: c.name, type: c.type, default: c.default },
              ])
            );
            const mergedBindingConfigs = {
              ...bindingConfigs,
              ...extraBindingMap,
            };
            const baseVisibleConfigs =
              showOtherOptions || totalBindingCount === 0
                ? configs
                : configs.filter((c) => Boolean(bindingConfigs[c.name]));
            const visibleConfigs = [...extraRows, ...baseVisibleConfigs];
            const groupList = groups.length ? groups : ["General"];

            return (
              <>
                {example.note && (
                  <p className={styles.hint}>{renderRichText(example.note)}</p>
                )}

                {example.full && (
                  <details className={styles.details}>
                    <summary className={styles.detailsSummary}>
                      All configuration options (copy &amp; trim)
                    </summary>
                    <CodeBlock
                      language={example.language}
                      title="Full reference"
                    >
                      {example.full}
                    </CodeBlock>
                  </details>
                )}

                {example.registry && (
                  <details className={styles.details}>
                    <summary className={styles.detailsSummary}>
                      Declarative configuration (<code>layers={registryName}</code>)
                    </summary>
                    <CodeBlock
                      language={example.language}
                      title="Operator configuration"
                    >
                      {example.registry}
                    </CodeBlock>
                  </details>
                )}

                <p className={styles.hint}>
                  {example.binding === "rust" && (
                    <>
                      {feature && (
                        <>
                          Enable <code>{feature}</code> in Cargo.{" "}
                        </>
                      )}
                      Start with a <Link to="/services">configured operator</Link>{" "}
                      named <code>op</code>.{" "}
                    </>
                  )}
                  <Link to={languages[example.binding].guide}>
                    {bindingLabel} guide
                  </Link>
                  {" · "}
                  <Link to="/docs/concepts#layer">How layers compose</Link>
                  {registryName && (
                    <>
                      {" · "}
                      <Link to="/docs/specifications/operator-configuration">
                        Operator configuration spec
                      </Link>
                    </>
                  )}
                </p>

                <section className={styles.section}>
                  <Heading as="h2" id="configuration-reference">
                    Configuration reference
                  </Heading>

                  {configs.length === 0 && extraConfigs.length === 0 ? (
                    <p>This layer takes no configuration options.</p>
                  ) : (
                    <>
                      <p className={styles.hint}>
                        {totalBindingCount > 0 ? (
                          <>
                            Showing {bindingLabel} option names, types, and
                            defaults
                            {registryName && (
                              <>
                                {" "}
                                (declarative keys use{" "}
                                <code>layer.{registryName}.*</code>)
                              </>
                            )}
                            .
                          </>
                        ) : (
                          <>
                            The {bindingLabel} typed constructor takes no
                            parameters for this layer.
                            {registryName && (
                              <>
                                {" "}
                                You can pass declarative options under{" "}
                                <code>layer.{registryName}.*</code>.
                              </>
                            )}
                          </>
                        )}
                      </p>

                      {totalBindingCount > 0 && unmappedCount > 0 && (
                        <div className={styles.serviceCapControls}>
                          <label className={styles.layerToggle}>
                            <input
                              type="checkbox"
                              checked={showOtherOptions}
                              onChange={(e) =>
                                setShowOtherOptions(e.target.checked)
                              }
                            />
                            <span>
                              Show {unmappedCount} option
                              {unmappedCount === 1 ? "" : "s"} outside{" "}
                              {bindingLabel} typed API
                            </span>
                          </label>
                        </div>
                      )}

                      {groupList.map((group, i) => {
                        const rows = visibleConfigs.filter(
                          (c) => (c.group || "General") === group
                        );
                        if (rows.length === 0) return null;
                        return (
                          <details
                            key={group}
                            className={styles.group}
                            open={i === 0}
                          >
                            <summary className={styles.groupSummary}>
                              {group}
                              <span className={styles.groupCount}>
                                {rows.length}
                              </span>
                            </summary>
                            <LayerConfigTable
                              rows={rows}
                              bindingConfigs={mergedBindingConfigs}
                              registryName={registryName}
                              bindingLabel={bindingLabel}
                            />
                          </details>
                        );
                      })}
                    </>
                  )}
                </section>
              </>
            );
          }}
        </BindingExamples>
      </article>
    </Layout>
  );
}
