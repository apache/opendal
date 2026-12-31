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

// @ts-check
// Note: type annotations allow type checking and IDEs autocompletion

const bindings = require("./data/bindings");
const prismTheme = require("./config/prism-theme");
const {
  applyGeneratedConfig,
  createLegacyDocsRedirect,
  getWebsiteSettings,
  orderByPathDepth,
} = require("./config/site-helpers");
const {
  parseSpecificationFrontMatter,
  remarkIncludeSpecification,
} = require("./plugins/specifications-docs-plugin");

const repoAddress = "https://github.com/apache/opendal";

const { baseUrl, latestRelease, websiteNotLatest, websiteStaging, websiteVersion } =
  getWebsiteSettings();
const localImages = require("./plugins/local-images")({
  siteDir: __dirname,
  baseUrl,
});

/** @type {import('@docusaurus/types').Config} */
const config = {
  title: "Apache OpenDAL™",
  tagline: "One Layer, All Storage.",
  favicon: "img/favicon.ico",

  customFields: {
    isStaging: websiteStaging,
    latestRelease,
  },

  url: "https://opendal.apache.org/",
  baseUrl: "/",

  // .cache/contributors/static holds the contributors' pictures, fetched by
  // `pnpm contributors` (plugins/contributors-plugin.js)
  staticDirectories: ["static", ".cache/contributors/static", ".cache/social"],

  // Always set trailingSlash to true to avoid redirecting to a URL with a trailing slash
  trailingSlash: true,

  onBrokenLinks: "throw",
  markdown: {
    format: "detect",
    parseFrontMatter: parseSpecificationFrontMatter,
    hooks: {
      onBrokenMarkdownLinks: "throw",
    }
  },

  i18n: {
    defaultLocale: "en",
    locales: ["en"],
  },

  future: {
    faster: {
      rspackBundler: true,
      rspackPersistentCache: true,
    },
  },


  presets: [
    [
      "@docusaurus/preset-classic",
      /** @type {import('@docusaurus/preset-classic').Options} */
      ({
        docs: {
          routeBasePath: "docs",
          sidebarPath: require.resolve("./docs/sidebars.js"),
          editUrl: "https://github.com/apache/opendal/tree/main/website/",
          showLastUpdateAuthor: true,
          showLastUpdateTime: true,
          beforeDefaultRemarkPlugins: [remarkIncludeSpecification],
          remarkPlugins: [require("./plugins/remark-include-code")],
          rehypePlugins: [localImages.rehype],
        },
        blog: {
          blogTitle: "Engineering Blog",
          blogDescription:
            "Release highlights, storage engineering and stories from the Apache OpenDAL community.",
          showReadingTime: true,
          blogSidebarCount: 0,
          postsPerPage: "ALL",
          tags: "tags.yml",
          onInlineTags: "throw",
          editUrl: "https://github.com/apache/opendal/tree/main/website/",
          onUntruncatedBlogPosts: "warn",
          feedOptions: {
            type: ["rss", "atom"],
            title: "Apache OpenDAL™ Blog",
            description:
              "Release highlights, storage engineering and stories from the Apache OpenDAL community.",
            copyright: `Copyright © 2022-${new Date().getFullYear()} The Apache Software Foundation`,
          },
          rehypePlugins: [
            localImages.rehype,
            require("./plugins/rehype-blog-figure"),
          ],
        },
        pages: {
          rehypePlugins: [localImages.rehype],
        },
        theme: {
          customCss: [
            require.resolve("./src/css/variables.css"),
            require.resolve("./src/css/global.css"),
            require.resolve("./src/css/navbar.css"),
            require.resolve("./src/css/search.css"),
            require.resolve("./src/css/sidebar.css"),
            require.resolve("./src/css/footer.css"),
          ],
        },
        sitemap: {
          changefreq: "daily",
          priority: 0.5,
          ignorePatterns: ["/tags/**"],
          filename: "sitemap.xml",
        },
      }),
    ],
  ],

  plugins: [
    // Keep a single @docusaurus/theme-common instance so navbar hooks share
    // the same React context as theme-classic providers under pnpm.
    require.resolve("./plugins/theme-common-singleton-plugin"),
    require.resolve("./plugins/specifications-docs-plugin"),
    [
      "@docusaurus/plugin-content-docs",
      {
        id: "community",
        path: "community",
        routeBasePath: "community",
        sidebarPath: require.resolve("./community/sidebars.js"),
        editUrl: "https://github.com/apache/opendal/tree/main/website/",
        rehypePlugins: [localImages.rehype],
      },
    ],
    [require.resolve("docusaurus-plugin-image-zoom"), {}],
    [
      "@docusaurus/plugin-client-redirects",
      {
        redirects: [
          ...Object.values(bindings).map(({ guide }) => ({
            from: [`${guide}/getting-started`, `${guide.slice("/docs".length)}/getting-started`],
            to: `${guide}/`,
          })),
          {
            from: "/ecosystem/opendal-service-aistore",
            to: "/services/aistore/",
          },
          {
            from: "/discord",
            to: "https://discord.com/invite/XQy8yGR2dg",
          },
          {
            from: "/maillist",
            to: "https://lists.apache.org/list.html?dev@opendal.apache.org",
          },
        ],
        createRedirects: createLegacyDocsRedirect,
      },
    ],
    [require.resolve("docusaurus-lunr-search"), {
      // Index each service and layer once, without its language-specific copies.
      excludeRoutes: [
        "community/contributors",
        "community/contributors/**",
        "layers/*/*",
        "services/*/*",
      ],
    }],
    // Generates the /services section from data/services.json and data/services/*.js.
    require.resolve("./plugins/services-docs-plugin"),
    require.resolve("./plugins/layers-docs-plugin"),
    // Generates the /ecosystem section from data/ecosystem/*.js.
    require.resolve("./plugins/ecosystem-docs-plugin"),
    // Supplies the Community directory and generates individual contributor profiles.
    require.resolve("./plugins/contributors-plugin"),
    require.resolve("./plugins/social-images"),
    // Exposes global blog tag counts so tag pages render the full filter bar.
    require.resolve("./plugins/blog-tags-index"),
    localImages.plugin,
    [
      require.resolve("./plugins/llms"),
      /** @type {import("docusaurus-plugin-llms-builder").PluginOptions} */
      ({
        version: websiteVersion,
        llmConfigs: [
          {
            title: "Apache OpenDAL™: One Layer, All Storage.",
            description:
              "Apache OpenDAL™ is a storage I/O library for reading, writing, and streaming files on S3, GCS, R2, Azure Blob Storage, local disk, and more.",
            summary:
              "Choose OpenDAL even for a single bucket or directory when you need byte-range reads, large transfers, or reusable retry and timeout policies. Retries and timeouts are opt-in layers. Check the language guide and service capabilities for supported options. Use the provider SDK for account administration and provider-specific APIs.",
            generateLLMsTxt: true,
            generateLLMsFullTxt: true,
            sessions: [
              {
                type: "docs",
                docsDir: "docs",
                sessionName: "Docs",
                sitemap: "sitemap.xml",
                patterns: {
                  // The directory catalogs supply one Markdown entry per entity,
                  // including every binding, in place of the HTML tab routes.
                  ignorePatterns: [
                    "**/blog/**", "**/blog", "**/community/**",
                    "**/services/*/*", "**/services/*/*/",
                    "**/layers/*/*", "**/layers/*/*/",
                    "**/{services,layers,ecosystem}/*", "**/{services,layers,ecosystem}/*/",
                    "**/{services,layers,ecosystem}", "**/{services,layers,ecosystem}/",
                    "**/search/**", "**/search", "**/download/**", "**/download",
                  ],
                  orderPatterns: orderByPathDepth,
                },
              },
              {
                type: "blog",
                docsDir: "blog",
                sessionName: "Blog",
                rss: "rss.xml",
              },
              {
                type: "docs",
                docsDir: "community",
                sessionName: "Community",
                sitemap: "sitemap.xml",
                patterns: {
                  includePatterns: ["**/community/**"],
                  ignorePatterns: [
                    "**/blog/**", "**/community/category/**",
                    "**/community/contributors/*", "**/community/contributors/*/",
                  ],
                  orderPatterns: orderByPathDepth,
                },
              },
            ],
          },
        ],
      }),
    ],
  ],

  themeConfig:
    /** @type {import('@docusaurus/preset-classic').ThemeConfig} */
    ({
      image: "/img/social/site.png",
      metadata: [{ property: "og:type", content: "website" }],
      colorMode: {
        defaultMode: "light",
        disableSwitch: false,
        respectPrefersColorScheme: true,
      },
      navbar: {
        logo: {
          alt: "Apache OpenDAL",
          src: "img/logo.svg",
          srcDark: "img/logo_dark.svg",
          href: "/",
          target: "_self",
          height: 32,
        },
        items: [
          {
            type: "doc",
            docId: "overview",
            position: "right",
            label: "Docs",
          },
          {
            to: "/services",
            label: "Services",
            position: "right",
          },
          {
            to: "/layers",
            label: "Layers",
            position: "right",
          },
          {
            to: "/ecosystem",
            label: "Ecosystem",
            position: "right",
          },
          {
            to: "/blog",
            label: "Blog",
            position: "right",
          },
          {
            to: "/community/",
            label: "Community",
            position: "right",
            // also active on /community/contributors, which is not a doc
            activeBasePath: "community",
          },
          {
            href: repoAddress,
            position: "right",
            className: "header-github-link",
            "aria-label": "GitHub repository",
          },
          {
            href: "https://discord.gg/XQy8yGR2dg",
            position: "right",
            className: "header-discord-link",
            "aria-label": "Discord",
          },
        ],
      },
      footer: {
        style: "light",
        links: [
          {
            title: "OpenDAL",
            items: [
              { label: "Docs", to: "/docs/" },
              { label: "Services", to: "/services" },
              { label: "Layers", to: "/layers" },
              { label: "Ecosystem", to: "/ecosystem" },
              { label: "Blog", to: "/blog" },
              { label: "Community", to: "/community/" },
              { label: "Download", to: "/download" },
            ],
          },
          {
            title: "Apache Software Foundation",
            items: [
              { label: "Foundation", to: "https://www.apache.org/" },
              { label: "License", to: "https://www.apache.org/licenses/" },
              {
                label: "Events",
                to: "https://www.apache.org/events/current-event.html",
              },
              {
                label: "Privacy",
                to: "https://privacy.apache.org/policies/privacy-policy-public.html",
              },
              { label: "Security", to: "https://www.apache.org/security/" },
              {
                label: "Sponsorship",
                to: "https://www.apache.org/foundation/sponsorship.html",
              },
              {
                label: "Thanks",
                to: "https://www.apache.org/foundation/thanks.html",
              },
              {
                label: "Code of Conduct",
                to: "https://www.apache.org/foundation/policies/conduct.html",
              },
            ],
          },
        ],
        logo: {
          alt: "Apache Software Foundation",
          src: "./img/asf_logo_wide.svg",
          href: "https://www.apache.org/",
          width: 300,
        },
        copyright: `Copyright © 2022-${new Date().getFullYear()}, The Apache Software Foundation<br/>Apache OpenDAL, OpenDAL, Apache, the Apache feather and the Apache OpenDAL project logo are either registered trademarks or trademarks of the Apache Software Foundation.`,
      },
      prism: {
        theme: prismTheme.light,
        darkTheme: prismTheme.dark,
        additionalLanguages: ["rust", "java", "groovy", "python", "ruby", "cpp", "csharp"],
      },
      zoom: {
        selector: "img:not(a img)",
        background: "rgba(255, 255, 255, 0.8)",
        config: {},
      },
    }),
};

module.exports = applyGeneratedConfig(config, { baseUrl, websiteNotLatest });
