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
import Layout from "@theme/Layout";
import Link from "@docusaurus/Link";
import Breadcrumb from "../ui/Breadcrumb";
import BindingExamples from "../ui/BindingExamples";
import styles from "../services/styles.module.css";

export default function LayerPage({ data }) {
  const { slug, name, description, note, feature, examples, labels } = data;
  return (
    <Layout title={`${slug} | Layers`} description={description}>
      <article className={styles.page}>
        <Breadcrumb
          aria-label="Breadcrumb"
          rootLabel="Layers"
          rootHref="/layers"
          items={[{ label: slug }]}
        />
        <header className={styles.header}>
          <h1 className={styles.title}>{slug}</h1>
          <div className="markdown">
            <p className={styles.subtitle}>
              <code>{name}</code> · {description}
            </p>
            <p>{note}</p>
          </div>
        </header>

        <BindingExamples
          id="layer-example"
          slug={slug}
          examples={examples}
          labels={labels}
        >
          {({ binding }) => (
            <p className={styles.hint}>
              {binding === "rust" ? (
                <>
                  {feature && <>Enable <code>{feature}</code> in Cargo. </>}
                  Start with a <Link to="/services">configured operator</Link> named{" "}
                  <code>op</code>.
                </>
              ) : (
                <Link to={`/docs/bindings/${binding}`}>{labels[binding]} guide</Link>
              )}
              {" · "}
              <Link to="/docs/concepts#layer">How layers compose</Link>
            </p>
          )}
        </BindingExamples>
      </article>
    </Layout>
  );
}
