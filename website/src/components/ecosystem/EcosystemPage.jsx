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
import Link from "@docusaurus/Link";
import { usePluginData } from "@docusaurus/useGlobalData";
import CommunityPage from "../ui/CommunityPage";

export default function EcosystemPage({ data: entry }) {
  const { kinds, registries } = usePluginData("opendal-ecosystem-docs");
  return (
    <CommunityPage
      entry={entry}
      section="Ecosystem"
      rootHref="/ecosystem/"
      name={entry.name}
      tag={kinds[entry.kind].label}
      registry={registries[entry.package.ecosystem]}
    >
      <Link to="/ecosystem/">About the ecosystem</Link>
    </CommunityPage>
  );
}
