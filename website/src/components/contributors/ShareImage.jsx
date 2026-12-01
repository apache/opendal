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
import { PageMetadata } from "@docusaurus/theme-common";
import { no4 } from "./text";

export default function ShareImage({ card }) {
  const alt = card ? `${card.name}, Apache OpenDAL contributor No. ${no4(card.no)}, ${card.role}.` : "One Layer, Many Hands. Apache OpenDAL contributor cards.";
  return (
    <PageMetadata image={`/img/contributor-cards/${card ? card.no : "index"}.jpg`}>
      <meta property="og:type" content={card ? "profile" : "website"} />
      <meta property="og:image:type" content="image/jpeg" />
      <meta property="og:image:width" content="1200" />
      <meta property="og:image:height" content="630" />
      <meta property="og:image:alt" content={alt} />
      <meta name="twitter:image:alt" content={alt} />
    </PageMetadata>
  );
}
