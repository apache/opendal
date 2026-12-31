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
import CatalogArticle from "../ui/CatalogArticle";
import Heading from "@theme/Heading";
import Link from "@docusaurus/Link";
import CodeBlock from "@theme/CodeBlock";
import languages from "@site/data/bindings";
import CatalogBreadcrumb from "../ui/CatalogBreadcrumb";
import BindingExamples from "../ui/BindingExamples";
import { resolveCapabilityCell } from "./CapabilitiesPage";
import styles from "./styles.module.css";

function cx(...classNames) {
  return classNames.filter(Boolean).join(" ");
}

// Renders inline `code` spans inside an otherwise plain doc comment so the
// reference table stays readable without pulling in a full markdown renderer.
function renderComment(text) {
  if (!text) return null;
  const parts = text.split(/(`[^`]+`)/g);
  return parts.map((part, i) => {
    if (part.startsWith("`") && part.endsWith("`") && part.length > 1) {
      return <code key={i}>{part.slice(1, -1)}</code>;
    }
    return <span key={i}>{part}</span>;
  });
}

// One group's worth of options, rendered as a table. Default/example values
// (extracted from the config source) surface as chips next to the key.
function ConfigTable({ rows }) {
  return (
    <div className={styles.tableWrap}>
      <table className={styles.table}>
        <thead className={styles.tableHead}>
          <tr className={styles.tableHeaderRow}>
            <th className={styles.tableHeaderCell} scope="col">
              Key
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
            const rowClassName = cx(
              styles.tableRow,
              c.deprecated ? styles.deprecatedRow : ""
            );

            return (
              <tr key={c.name} className={rowClassName}>
                <td className={cx(styles.tableCell, styles.tableKeyCell)}>
                  <code className={styles.configKey}>{c.name}</code>
                  {c.deprecated && (
                    <span className={styles.badge}>deprecated</span>
                  )}
                  {c.default != null && (
                    <span className={styles.chip}>
                      default <code className={styles.chipCode}>{c.default}</code>
                    </span>
                  )}
                  {c.default == null && c.example != null && (
                    <span className={styles.chip}>
                      e.g. <code className={styles.chipCode}>{c.example}</code>
                    </span>
                  )}
                </td>
                <td className={styles.tableCell} data-label="Type">
                  {c.type}
                </td>
                <td className={styles.tableCell} data-label="Required">
                  {c.required ? "yes" : "no"}
                </td>
                <td
                  className={cx(styles.tableCell, styles.desc)}
                  data-label="Description"
                >
                  {renderComment(c.comments)}
                  {c.deprecated && c.deprecated.note && (
                    <div className={styles.deprecatedNote}>
                      {`Deprecated${
                        c.deprecated.since ? ` since ${c.deprecated.since}` : ""
                      }: `}
                      {renderComment(c.deprecated.note)}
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

function CompatibleProvidersSection({ providers }) {
  return (
    <section className={styles.section}>
      <Heading as="h2" id="compatible-providers">
        Compatible providers
      </Heading>
      <p className={styles.hint}>
        The <code>provider</code> option on <code>s3</code> requires the upcoming
        Rust 0.61 release or a binding built with it. Earlier versions can ignore
        this option and send requests to AWS. Set the store’s <code>endpoint</code>{" "}
        and signing <code>region</code> explicitly on those versions.
      </p>
      <p className={styles.hint}>
        Named providers derive regional endpoints or select
        verified protocol behavior, and use direct keys, environment keys, and
        shared profile keys only without AWS endpoint, region, or compute
        metadata discovery. Set <code>provider=custom</code> with an explicit{" "}
        <code>endpoint</code> and <code>region</code> for other S3-compatible
        gateways.
      </p>
      <p className={styles.hint}>
        Cloudflare R2, Oracle Cloud Infrastructure, and Supabase Storage use
        dedicated schemes included with <code>services-s3</code> in Rust 0.61:{" "}
        {providers.preset_schemes.map((scheme, i) => (
          <React.Fragment key={scheme}>
            {i > 0 && ", "}
            <Link to={`/services/${scheme}`}>
              <code>{scheme}</code>
            </Link>
          </React.Fragment>
        ))}
        .
      </p>

      <details className={styles.group} open>
        <summary className={styles.groupSummary}>
          Regional endpoints
          <span className={styles.groupCount}>{providers.regional.length}</span>
        </summary>
        <div className={styles.tableWrap}>
          <table className={styles.table}>
            <thead className={styles.tableHead}>
              <tr className={styles.tableHeaderRow}>
                <th className={styles.tableHeaderCell} scope="col">
                  Provider
                </th>
                <th className={styles.tableHeaderCell} scope="col">
                  Default host
                </th>
                <th className={styles.tableHeaderCell} scope="col">
                  Addressing
                </th>
              </tr>
            </thead>
            <tbody className={styles.tableBody}>
              {providers.regional.map((row) => (
                <tr key={row.provider} className={styles.tableRow}>
                  <td className={cx(styles.tableCell, styles.tableKeyCell)}>
                    <code className={styles.configKey}>{row.provider}</code>
                  </td>
                  <td className={styles.tableCell} data-label="Default host">
                    {renderComment(row.default_host)}
                  </td>
                  <td className={cx(styles.tableCell, styles.desc)} data-label="Addressing">
                    {renderComment(row.addressing)}
                  </td>
                </tr>
              ))}
            </tbody>
          </table>
        </div>
      </details>

      <details className={styles.group} open>
        <summary className={styles.groupSummary}>
          Providers with protocol differences
          <span className={styles.groupCount}>{providers.protocol.length}</span>
        </summary>
        <div className={styles.tableWrap}>
          <table className={styles.table}>
            <thead className={styles.tableHead}>
              <tr className={styles.tableHeaderRow}>
                <th className={styles.tableHeaderCell} scope="col">
                  Provider
                </th>
                <th className={styles.tableHeaderCell} scope="col">
                  Signing region
                </th>
                <th className={styles.tableHeaderCell} scope="col">
                  Write verification
                </th>
              </tr>
            </thead>
            <tbody className={styles.tableBody}>
              {providers.protocol.map((row) => (
                <tr key={row.provider} className={styles.tableRow}>
                  <td className={cx(styles.tableCell, styles.tableKeyCell)}>
                    <code className={styles.configKey}>{row.provider}</code>
                  </td>
                  <td className={styles.tableCell} data-label="Signing region">
                    {renderComment(row.signing_region)}
                  </td>
                  <td
                    className={cx(styles.tableCell, styles.desc)}
                    data-label="Write verification"
                  >
                    {renderComment(row.write_verification)}
                  </td>
                </tr>
              ))}
            </tbody>
          </table>
        </div>
      </details>
    </section>
  );
}

function CapabilityTable({ rows }) {
  return (
    <div className={styles.tableWrap}>
      <table className={styles.table}>
        <thead className={styles.tableHead}>
          <tr className={styles.tableHeaderRow}>
            <th className={styles.tableHeaderCell} scope="col">
              Field
            </th>
            <th className={styles.tableHeaderCell} scope="col">
              Declaration
            </th>
            <th className={styles.tableHeaderCell} scope="col">
              Description
            </th>
          </tr>
        </thead>
        <tbody className={styles.tableBody}>
          {rows.map(({ field, cell }) => (
            <tr key={field.name} className={styles.tableRow}>
              <td
                className={cx(styles.tableCell, styles.tableKeyCell)}
                data-label="Field"
              >
                <code className={styles.configKey}>{field.name}</code>
              </td>
              <td className={styles.tableCell} data-label="Declaration">
                {cell.status === "native" && (
                  <span className={styles.supportInline}>
                    <span className={styles.capNative} aria-hidden="true">
                      ✓
                    </span>{" "}
                    Declared
                  </span>
                )}
                {cell.status === "conditional" && (
                  <div className={styles.supportCondWrap}>
                    <span className={styles.capCondBadge}>Conditional</span>
                    <div className={styles.supportCondNote}>
                      {renderComment(cell.condition)}
                    </div>
                  </div>
                )}
                {cell.status === "limit" && (
                  <div className={styles.supportCondWrap}>
                    <code className={styles.capLimit}>{cell.display}</code>
                    {cell.condition && (
                      <div className={styles.supportCondNote}>
                        {renderComment(cell.condition)}
                      </div>
                    )}
                  </div>
                )}
                {(cell.status === "unset" || cell.status === "unsupported") && (
                  <span className={styles.capUnsup}>Not declared</span>
                )}
              </td>
              <td
                className={cx(styles.tableCell, styles.desc)}
                data-label="Description"
              >
                {renderComment(field.doc)}
              </td>
            </tr>
          ))}
        </tbody>
      </table>
    </div>
  );
}

export default function ServicePage({ data }) {
  const {
    bindings,
    service,
    capability,
    capabilityGroups = [],
    capabilityFields = [],
  } = data;
  const labelOf = Object.fromEntries(bindings.map((b) => [b.id, b.label]));
  const available = service.examples.map((e) => e.binding);
  const [showUnsupported, setShowUnsupported] = useState(false);

  const visibleCapabilityGroups = capability
    ? capabilityGroups
        .map((group) => {
          const rows = capabilityFields
            .filter((field) => field.group === group.id)
            .map((field) => ({
              field,
              cell: resolveCapabilityCell(capability, field),
            }))
            .filter(({ cell }) => showUnsupported || cell.supported);
          return { group, rows };
        })
        .filter(({ rows }) => rows.length > 0)
    : [];

  const title = `${service.scheme} | Services`;
  const description = `Configuration reference and copy-paste setup for the OpenDAL ${service.scheme} service.`;

  return (
    <Layout title={title} description={description}>
      <CatalogArticle className={styles.page}>
        <CatalogBreadcrumb section="Services" rootHref="/services/" slug={service.scheme} />

        <header className={styles.header}>
          <h1 className={styles.title}>{service.scheme}</h1>
          <p className={styles.subtitle}>
            {service.title} · {service.configs.length} configuration option
            {service.configs.length === 1 ? "" : "s"} · Examples in{" "}
            {available.map((id) => labelOf[id] || id).join(", ")}
          </p>
        </header>

        {service.versionNote && (
          <p className={styles.hint}>{renderComment(service.versionNote)}</p>
        )}

        {available.length > 0 && (
          <section className={styles.section}>
            <BindingExamples
              slug={service.scheme}
              examples={service.examples}
              labels={labelOf}
              id="service-example"
            >
              {(example) => (
                <>
                  <Link to={languages[example.binding].guide} className={styles.sectionActionLink}>
                    {labelOf[example.binding]} guide
                  </Link>
                  <details className={styles.details}>
                    <summary className={styles.detailsSummary}>
                      All configuration options (copy &amp; trim)
                    </summary>
                    <CodeBlock language={example.language} title="Full reference">
                      {example.full}
                    </CodeBlock>
                  </details>
                </>
              )}
            </BindingExamples>

            <p className={styles.hint}>
              Every option is passed as a string key; OpenDAL parses it into the
              right type. For a <code>map</code> option, pass a string
              containing a JSON object whose values are strings, such
              as <code>{'{"key":"value"}'}</code>. Some services may require
              building the binding with the
              matching <code>services-*</code> feature enabled.
            </p>
          </section>
        )}

        {service.scheme === "s3" && (
          <section className={styles.section}>
            <Heading as="h2" id="amazon-s3-guides">Amazon S3 guides</Heading>
            <ul>
              <li><Link to="/docs/s3/choosing-a-client/">Choose between OpenDAL and the AWS SDK for S3</Link></li>
              <li><Link to="/docs/s3/range-reads/">Read byte ranges from S3</Link></li>
              <li><Link to="/docs/s3/streaming-uploads/">Stream large uploads to S3</Link></li>
            </ul>
          </section>
        )}

        <section className={styles.section}>
          <Heading as="h2" id="configuration-reference">
            Configuration reference
          </Heading>
          {service.configs.length === 0 ? (
            <p>This service takes no configuration options.</p>
          ) : (
            (service.groups.length ? service.groups : ["General"]).map(
              (group, i) => {
                const rows = service.configs.filter(
                  (c) => (c.group || "General") === group
                );
                if (rows.length === 0) return null;
                // First group expanded; later (advanced) groups collapsed so the
                // page opens focused on the essentials.
                return (
                  <details
                    key={group}
                    className={styles.group}
                    open={i === 0}
                  >
                    <summary className={styles.groupSummary}>
                      {group}
                      <span className={styles.groupCount}>{rows.length}</span>
                    </summary>
                    <ConfigTable rows={rows} />
                  </details>
                );
              }
            )
          )}
        </section>

        {service.providers && (
          <CompatibleProvidersSection providers={service.providers} />
        )}

        {capability && (
          <section className={styles.section}>
            <div className={styles.sectionHeaderRow}>
              <Heading
                as="h2"
                id="capabilities"
                className={styles.sectionHeading}
              >
                Capabilities and hints
              </Heading>
              <Link
                to="/services/capabilities"
                className={styles.sectionActionLink}
              >
                Compare all services →
              </Link>
            </div>

            <p className={styles.hint}>
              These are the capabilities and storage hints declared by the{" "}
              <code>{service.scheme}</code> service. The effective values depend
              on its configuration and the layers applied to your operator.
              Available options and inspection APIs depend on your binding.
            </p>

            <div className={styles.serviceCapControls}>
              <label className={styles.layerToggle}>
                <input
                  type="checkbox"
                  checked={showUnsupported}
                  onChange={(e) => setShowUnsupported(e.target.checked)}
                />
                <span>Show fields without a service declaration</span>
              </label>
            </div>

            {visibleCapabilityGroups.length === 0 ? (
              <p>No fields match the current filter.</p>
            ) : (
              visibleCapabilityGroups.map(({ group, rows }, i) => (
                <details key={group.id} className={styles.group} open={i === 0}>
                  <summary className={styles.groupSummary}>
                    {group.label}
                    <span className={styles.groupCount}>{rows.length}</span>
                  </summary>
                  <CapabilityTable rows={rows} />
                </details>
              ))
            )}
          </section>
        )}
      </CatalogArticle>
    </Layout>
  );
}
