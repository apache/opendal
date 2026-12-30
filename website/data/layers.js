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

// The layer APIs vary by binding. Keep the examples with the behavior they
// demonstrate and use the example keys to decide which tabs and URLs exist.
function java(layer) {
  return `import org.apache.opendal.AsyncOperator;
import org.apache.opendal.layer.*;

try (AsyncOperator base = AsyncOperator.of("memory", java.util.Collections.emptyMap());
     AsyncOperator op = base.layer(${layer})) {
    // Use op here.
}`;
}

function python(layer) {
  return `import opendal

op = opendal.Operator("memory")
op = op.layer(opendal.layers.${layer})`;
}

function nodejs(layer, settings = "") {
  return `import { Operator, layers } from "opendal";

const layer = new layers.${layer};
${settings}const op = new Operator("memory").layer(layer.build());`;
}

function ruby(layer) {
  return `require "opendal"

op = OpenDal::Operator.new("memory", {})
op = op.middleware(OpenDal::Middleware::${layer})`;
}

function dotnet(layer) {
  return `using OpenDAL;
using OpenDAL.Layer;

using var baseOp = new Operator("memory");
using var op = baseOp.WithLayer(new ${layer});`;
}

function go(option) {
  return `op, err := opendal.NewOperator(
    "memory", opendal.OperatorOptions{},
    opendal.${option},
)
if err != nil {
    log.Fatal(err)
}
defer op.Close()`;
}

function c(name, options = {}) {
  const settings = { layers: name };
  for (const [key, value] of Object.entries(options)) {
    settings[`layer.${name}.${key}`] = value;
  }
  return `opendal_operator_options *opts = opendal_operator_options_new();
${Object.entries(settings).map(([key, value]) =>
    `opendal_operator_options_set(opts, "${key}", "${value}");`
  ).join("\n")}

opendal_operator *op = NULL;
opendal_error *err = opendal_operator_new_with_layers("memory", opts, NULL, &op);
opendal_operator_options_free(opts);
if (err) {
    opendal_error_free(err);
    return 1;
}
// Use op here.
opendal_operator_free(op);`;
}

function cpp(option) {
  return `std::vector<std::unique_ptr<opendal::OperatorOption>> options;
options.push_back(opendal::${option});
opendal::Operator op("memory", {}, std::move(options));`;
}

// The order here determines the order of the groups and cards in the catalog.
exports.categories = [
  {
    id: "resilience",
    label: "Resilience & Traffic",
    slugs: ["retry", "timeout", "concurrent-limit", "throttle", "aimd", "hedge", "tail-cut"],
  },
  {
    id: "observability",
    label: "Observability",
    slugs: [
      "logging", "metrics", "tracing", "otel-metrics", "otel-trace", "prometheus",
      "prometheus-client", "fastmetrics", "fastrace", "dtrace", "async-backtrace",
      "await-tree", "hotpath",
    ],
  },
  {
    id: "caching",
    label: "Caching & Routing",
    slugs: ["cache", "foyer", "route", "immutable-index"],
  },
  {
    id: "data",
    label: "Data & Compatibility",
    slugs: ["checksum", "mime-guess", "simulate", "capability-override", "sanity-check", "chaos"],
  },
];

exports.layers = [
  {
    slug: "aimd",
    description: "Adapt the HTTP request rate to throttling signals.",
    note: "Apply this before retry so each attempt observes the rate limit. HTTP 429 and 503 responses reduce the rate. Successful windows let it recover gradually.",
    rust: "let op = op.layer(AimdLayer::default());",
  },
  {
    slug: "async-backtrace",
    description: "Inspect the logical stack of async operations.",
    note: "Use async-backtrace to inspect pending storage calls, HTTP requests and tasks on the OpenDAL executor.",
    rust: "let op = op.layer(AsyncBacktraceLayer::new());",
  },
  {
    slug: "await-tree",
    description: "Trace which futures a task is waiting for.",
    note: "Use an await-tree registry to inspect storage operations, HTTP requests and background tasks at runtime.",
    rust: "let op = op.layer(AwaitTreeLayer::new());",
  },
  {
    slug: "cache",
    description: "Cache read chunks in a second operator.",
    note: "Give each source its own cache root. Cached metadata stays fresh for 60 seconds by default, so external writes can take time to appear.",
    rust: `let cache = opendal::Operator::new(opendal::services::Memory::default())?;
let op = op.layer(CacheLayer::new(cache)?);`,
    java: `import org.apache.opendal.AsyncOperator;
import org.apache.opendal.layer.CacheLayer;
import java.util.Collections;

try (AsyncOperator base = AsyncOperator.of("memory", Collections.emptyMap());
     AsyncOperator cache = AsyncOperator.of("memory", Collections.emptyMap());
     CacheLayer layer = CacheLayer.builder(cache).build();
     AsyncOperator op = base.layer(layer)) {
    // Read through op.
}`,
  },
  {
    slug: "capability-override",
    description: "Override reported capabilities and storage hints.",
    note: "Use this to describe an endpoint with narrower support. Advertising an extra capability cannot implement the operation on the service.",
    rust: 'let op = op.layer(CapabilityOverrideLayer::from_overrides("write_with_if_not_exists=false")?);',
    java: java('new CapabilityOverrideLayer("write_with_if_not_exists=false")'),
    python: python('CapabilityOverrideLayer("write_with_if_not_exists=false")'),
    nodejs: nodejs('CapabilityOverrideLayer("write_with_if_not_exists=false")'),
    c: c("capability_override", { overrides: "write_with_if_not_exists=false" }),
    dotnet: dotnet('CapabilityOverrideLayer("write_with_if_not_exists=false")'),
  },
  {
    slug: "chaos",
    description: "Inject read failures to test error handling.",
    note: "Use this in tests. A ratio of 0.1 gives each eligible read a 10% chance of failure.",
    rust: "let op = op.layer(ChaosLayer::new(0.1));",
    java: java("new ChaosLayer(0.1)"),
  },
  {
    slug: "checksum",
    description: "Request write checksums and verify whole reads.",
    note: "By default, reads without a supported checksum succeed. Partial reads skip verification. Apply this after retry to verify a complete resumed stream.",
    rust: "let op = op.layer(ChecksumLayer::new());",
  },
  {
    slug: "concurrent-limit",
    description: "Limit concurrent storage operations.",
    note: "The permit count bounds concurrent work. Wrap retry with this layer to keep a permit across attempts.",
    rust: "let op = op.layer(ConcurrentLimitLayer::new(16));",
    java: java("new ConcurrentLimitLayer(16)"),
    python: python("ConcurrentLimitLayer(16)"),
    nodejs: nodejs("ConcurrentLimitLayer(16)"),
    ruby: ruby("ConcurrentLimit.new(16)"),
    c: c("concurrent_limit", { permits: 16 }),
    dotnet: dotnet("ConcurrentLimitLayer(16)"),
  },
  {
    slug: "dtrace",
    description: "Expose Linux tracing probes for storage calls.",
    note: "This experimental layer requires Linux. Attach a tracer that supports user statically defined tracing (USDT) probes.",
    rust: "let op = op.layer(DtraceLayer::new());",
  },
  {
    slug: "fastmetrics",
    description: "Collect metrics with fastmetrics.",
    note: "Register the metrics once and clone the layer to share it across operators that use the same global registry.",
    rust: `let metrics = FastmetricsLayer::builder().register_global()?;
let op = op.layer(metrics);`,
  },
  {
    slug: "fastrace",
    description: "Trace distributed operations with fastrace.",
    note: "Configure a fastrace reporter and run operations inside a parent span to collect traces.",
    rust: "let op = op.layer(FastraceLayer::new());",
  },
  {
    slug: "foyer",
    description: "Cache objects with Foyer (deprecated).",
    note: "For new code, use CacheLayer with the Foyer service. This legacy example uses the foyer crate in an async function.",
    rust: `let cache = foyer::HybridCacheBuilder::new()
    .memory(1024)
    .with_shards(4)
    .storage()
    .build()
    .await?;
let op = op.layer(FoyerLayer::new(cache));`,
  },
  {
    slug: "hedge",
    description: "Race extra attempts for slow reads and stats.",
    note: "Hedging can reduce tail latency at the cost of extra requests. Apply it before timeout and retry to bound each race.",
    rust: "let op = op.layer(HedgeLayer::new());",
    java: java("HedgeLayer.builder().build()"),
  },
  {
    slug: "hotpath",
    description: "Profile storage operations with hotpath.",
    note: "When profiling is enabled, initialize a hotpath guard before the first operation to avoid a panic.",
    rust: "let op = op.layer(HotpathLayer::new());",
  },
  {
    slug: "immutable-index",
    description: "List paths from a fixed index of keys.",
    note: "Supply the complete set of keys up front. Later writes do not update the index.",
    rust: `let mut index = ImmutableIndexLayer::new();
index.insert("reports/summary.csv".to_string());
let op = op.layer(index);`,
    java: java('new ImmutableIndexLayer("reports/summary.csv")'),
  },
  {
    slug: "logging",
    description: "Log storage operations and errors.",
    note: "Apply logging before retry to see individual attempts. In Rust, install a logger for the log crate. The Node.js example requires a binding built from OpenDAL's main branch. The npm package opendal@0.50.0 supports neither output nor onLog.",
    rust: "let op = op.layer(LoggingLayer::default());",
    java: java("new LoggingLayer()"),
    nodejs: nodejs("LoggingLayer({ output: true })"),
    c: c("logging"),
  },
  {
    slug: "metrics",
    description: "Record counters and histograms with metrics.",
    note: "Install a recorder for the metrics crate before running storage operations.",
    rust: "let op = op.layer(MetricsLayer::new());",
  },
  {
    slug: "mime-guess",
    description: "Infer missing content types from file extensions.",
    note: "The layer preserves content types that you or the service supply. Unknown extensions can leave the content type empty.",
    rust: "let op = op.layer(MimeGuessLayer::new());",
    java: java("new MimeGuessLayer()"),
    python: python("MimeGuessLayer()"),
    dotnet: dotnet("MimeGuessLayer()"),
  },
  {
    slug: "otel-metrics",
    description: "Record storage metrics with OpenTelemetry.",
    note: "Set up the global meter provider in the opentelemetry crate before creating the meter.",
    rust: `let meter = opentelemetry::global::meter("opendal");
let op = op.layer(OtelMetricsLayer::builder().register(&meter));`,
  },
  {
    slug: "otel-trace",
    description: "Send storage spans to OpenTelemetry.",
    note: "Install a global tracer provider before issuing operations to collect spans for storage calls and outbound HTTP requests.",
    rust: "let op = op.layer(OtelTraceLayer::new());",
  },
  {
    slug: "prometheus",
    description: "Register metrics with Prometheus.",
    note: "Register once per registry. Clone the layer to share the same collectors across operators.",
    rust: `let metrics = PrometheusLayer::builder().register_default()?;
let op = op.layer(metrics);`,
  },
  {
    slug: "prometheus-client",
    description: "Collect metrics with prometheus-client.",
    note: "Keep the registry from the prometheus-client crate so your metrics endpoint can encode the collected samples.",
    rust: `let mut registry = prometheus_client::registry::Registry::default();
let metrics = PrometheusClientLayer::builder().register(&mut registry);
let op = op.layer(metrics);`,
  },
  {
    slug: "retry",
    description: "Retry temporary failures with exponential backoff.",
    note: "Set the retry count to limit extra attempts per call. Apply timeout before retry to give each attempt its own deadline.",
    rust: "let op = op.layer(RetryLayer::new().with_max_times(3));",
    java: java("RetryLayer.builder().maxTimes(3).build()"),
    python: python("RetryLayer(max_times=3)"),
    nodejs: nodejs("RetryLayer()", "layer.maxTimes = 3;\n"),
    ruby: ruby("Retry.new"),
    go: go("WithRetry(opendal.RetryMaxTimes(3))"),
    c: c("retry", { max_times: 3 }),
    cpp: cpp("WithRetry()"),
    dotnet: dotnet("RetryLayer { MaxTimes = 3 }"),
  },
  {
    slug: "route",
    description: "Choose an operator by path pattern.",
    note: "The first matching glob wins. Unmatched paths use the original operator. Copy and rename select a route using the source path.",
    rust: `let archive = opendal::Operator::new(opendal::services::Memory::default())?;
let routes = RouteLayer::builder().route("archive/**", archive).build()?;
let op = op.layer(routes);`,
    java: `import org.apache.opendal.AsyncOperator;
import org.apache.opendal.layer.RouteLayer;
import java.util.Collections;

try (AsyncOperator base = AsyncOperator.of("memory", Collections.emptyMap());
     AsyncOperator archive = AsyncOperator.of("memory", Collections.emptyMap());
     RouteLayer routes = RouteLayer.builder().route("archive/**", archive).build();
     AsyncOperator op = base.layer(routes)) {
    // Paths under archive/ use the second operator.
}`,
  },
  {
    slug: "sanity-check",
    description: "Detect duplicate entries in listings.",
    note: "The layer remembers entries until the listing ends. Memory use grows with the number and length of paths.",
    rust: "let op = op.layer(SanityCheckLayer);",
    java: java("new SanityCheckLayer()"),
  },
  {
    slug: "simulate",
    description: "Provide fallbacks for missing service operations.",
    note: "The default auto-simulate feature installs this layer automatically. Apply it manually only when that feature is disabled.",
    rust: "let op = op.layer(SimulateLayer::default());",
  },
  {
    slug: "tail-cut",
    description: "Set adaptive deadlines from recent latency.",
    note: "The layer tracks latency samples and cancels calls that exceed the computed deadline. It needs a timer on the executor.",
    rust: "let op = op.layer(TailCutLayer::new());",
    java: java("new TailCutLayer()"),
  },
  {
    slug: "throttle",
    description: "Limit read and write bandwidth.",
    note: "Set bytes per second and a burst size in bytes. Choose a burst large enough for your largest write buffer or exact range request.",
    rust: "let op = op.layer(ThrottleLayer::new(1_048_576, 8_388_608));",
    java: java("new ThrottleLayer(1_048_576, 8_388_608)"),
    nodejs: nodejs("ThrottleLayer(1_048_576, 8_388_608)"),
    ruby: ruby("Throttle.new(1_048_576, 8_388_608)"),
    dotnet: dotnet("ThrottleLayer(1_048_576, 8_388_608)"),
  },
  {
    slug: "timeout",
    description: "Set deadlines for operations and I/O steps.",
    note: "The I/O timeout applies to each step of a transfer. A complete transfer can take longer than this limit.",
    rust: `use std::time::Duration;

let op = op.layer(
    TimeoutLayer::new()
        .with_timeout(Duration::from_secs(10))
        .with_io_timeout(Duration::from_secs(30)),
);`,
    java: java("new TimeoutLayer()\n         .withTimeout(java.time.Duration.ofSeconds(10))\n         .withIoTimeout(java.time.Duration.ofSeconds(30))"),
    python: python("TimeoutLayer(timeout=10, io_timeout=30)"),
    nodejs: nodejs("TimeoutLayer()", "layer.timeout = 10_000;\nlayer.ioTimeout = 30_000;\n"),
    ruby: ruby("Timeout.new(10, 30)"),
    go: go("WithTimeout(10*time.Second, 30*time.Second)"),
    c: c("timeout", { timeout: "10s", io_timeout: "30s" }),
    cpp: cpp("WithTimeout(std::chrono::seconds(10), std::chrono::seconds(30))"),
    dotnet: dotnet(`TimeoutLayer {
    Timeout = System.TimeSpan.FromSeconds(10),
    IoTimeout = System.TimeSpan.FromSeconds(30),
}`),
  },
  {
    slug: "tracing",
    description: "Create spans with the Rust tracing crate.",
    note: "Install a tracing subscriber to collect spans for your storage operations.",
    rust: "let op = op.layer(TracingLayer::new());",
  },
];
