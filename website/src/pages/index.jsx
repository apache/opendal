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
import {
  Hero,
  UsedBy,
  ValueProps,
  Capabilities,
  Services,
  Bindings,
  Ecosystem,
  FinalCta,
} from "../components/landing/sections";

export default function Home() {
  return (
    <Layout
      title="One Layer, All Storage"
      description="Read byte ranges and stream files on S3, GCS, R2, Azure Blob Storage, or local disk with Apache OpenDAL™. Upload large objects to S3 in parallel."
    >
      <main>
        <Hero />
        <ValueProps />
        <Capabilities />
        <UsedBy />
        <Bindings />
        <Services />
        <Ecosystem />
        <FinalCta />
      </main>
    </Layout>
  );
}
