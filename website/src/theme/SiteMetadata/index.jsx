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
import SiteMetadata from "@theme-original/SiteMetadata";
import { PageMetadata } from "@docusaurus/theme-common";
import { usePluginData } from "@docusaurus/useGlobalData";
import { useLocation } from "@docusaurus/router";

export default function Metadata() {
  const { pathname } = useLocation();
  const images = usePluginData("opendal-social-images");
  const preview = images[pathname.replace(/\/?$/, "/")];
  const alt = preview?.alt ?? "Apache OpenDAL — One Layer, All Storage.";
  return (
    <>
      <SiteMetadata />
      <PageMetadata description="Apache OpenDAL provides one API for reading and writing data across object stores, file systems and other storage services." />
      {preview !== null && (
        <PageMetadata image={preview?.image}>
          <meta property="og:image:type" content="image/png" />
          <meta property="og:image:width" content="1200" />
          <meta property="og:image:height" content="630" />
          <meta property="og:image:alt" content={alt} />
          <meta name="twitter:image:alt" content={alt} />
        </PageMetadata>
      )}
    </>
  );
}
