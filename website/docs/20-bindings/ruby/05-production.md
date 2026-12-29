---
title: Going to production
sidebar_label: Going to production
description: Make OpenDAL robust in Ruby — middlewares, error handling, and capability checks.
---

# Going to production

The basics read and write data. Production code also has to survive transient
failures, bound its resource use, handle errors precisely, and adapt to what a
backend supports.

## Middlewares

Ruby exposes OpenDAL [layers](../../03-concepts.mdx#layer) under
`OpenDal::Middleware`. Each call to `op.middleware(...)` returns a new operator
and leaves the original unchanged. The last middleware you add wraps the
others. In this example, each retry gets its own timeout.

```ruby
require "opendal"

op = OpenDal::Operator.new("s3", {"bucket" => "my-bucket", "region" => "us-east-1"})

op = op.middleware(OpenDal::Middleware::ConcurrentLimit.new(5))
op = op.middleware(OpenDal::Middleware::Timeout.new(10, 5))
op = op.middleware(OpenDal::Middleware::Retry.new)
```

### Manage requests

| Middleware | What it does |
|------------|--------------|
| `OpenDal::Middleware::Retry` | Retries operations that fail with temporary errors. `new` takes no arguments. |
| `OpenDal::Middleware::ConcurrentLimit` | Caps the number of concurrent requests. `new(permits)`. |
| `OpenDal::Middleware::Throttle` | Limits bandwidth. `new(bandwidth, burst)`. |
| `OpenDal::Middleware::Timeout` | Sets deadlines for operations and individual I/O calls. `new(timeout, io_timeout)` takes seconds. |
| `OpenDal::Middleware::Hedge` | Starts one extra attempt for a pending stat or read request. `new(delay)` takes seconds. |

Add `Hedge` before `Timeout` and `Retry` so the timeout covers both attempts.
For example, `OpenDal::Middleware::Hedge.new(0.25)` waits 250 milliseconds.
Both requests can incur charges. For streaming reads, only opening the stream
can trigger a second attempt.

### Check data and infer content types

`Checksum` requests fast write checksums and verifies supported checksums
on whole-object reads. By default, operations can succeed without a checksum.
A mismatch raises `RuntimeError`. Add `Checksum` after `Retry` to verify the
entire stream across a resumed read.

```ruby
checked = op.middleware(OpenDal::Middleware::Checksum.new(
  require_read: true, require_write: true
))
```

Both keywords default to `false`. Set `require_write` to reject writes when the
service cannot apply the checksum policy. Set `require_read` to reject
whole-object reads without a supported checksum. Partial reads and ranges
whose coverage is unknown are exempt. When streaming, you may receive data
before verification fails.

`MimeGuess` infers missing content types from file extensions on write and
stat. It preserves existing values and leaves unknown extensions unset.
Whether a write stores the inferred type depends on the service.

```ruby
files = OpenDal::Operator.new("memory", {}).middleware(OpenDal::Middleware::MimeGuess.new)
files.write("report.json", "{}")
files.stat("report.json").content_type # => "application/json"
```

### List known paths or check for duplicates

Use `ImmutableIndex` when you know the paths on a service that cannot list
them, such as an HTTP server. Pass an array of relative paths and end
directory names with a slash. The index replaces all listings with a snapshot.
Writes and deletes leave it unchanged. Reads and stats still use the service.

```ruby
paths = ["reports/jan.csv", "reports/feb.csv"]
indexed = op.middleware(OpenDal::Middleware::ImmutableIndex.new(paths))
indexed.list("/").map(&:path) # => ["reports/"]
indexed.list("reports/", recursive: true).map(&:path) # => ["reports/feb.csv", "reports/jan.csv"]
```

To detect duplicates in a service listing, use
`op.middleware(OpenDal::Middleware::SanityCheck.new)`. Iteration raises
`RuntimeError` on the first repeated path. Each listing keeps all paths
seen so far in memory.

### Route paths to other operators

`Route` takes a hash of glob patterns to operators. The first matching pattern
wins. The target receives the full path. Unmatched paths use the original
operator.

```ruby
base = OpenDal::Operator.new("memory", {})
archive = OpenDal::Operator.new("memory", {})
routed = base.middleware(OpenDal::Middleware::Route.new("archive/**" => archive))
routed.write("archive/report.csv", "total")
archive.read("archive/report.csv") # => "total"
```

A listing uses one operator selected by the listing path. Copy and rename
use the source operator for both paths, so they cannot move data between
services. `routed.capability` describes the base operator. The selected target
can reject options it does not support.

## Error handling

Failed operations raise `RuntimeError` with a message describing what went
wrong. Rescue it around calls that may fail, for example reading a path that may
not exist:

```ruby
begin
  data = op.read("maybe-missing.txt")
rescue RuntimeError => e
  warn "read failed: #{e.message}"
  data = nil
end
```

Invalid arguments raise the standard Ruby exceptions: `op.open` with a bad mode
raises `ArgumentError`, and reading past the end with `readline` raises
`EOFError`.

## Capability checks {#capability-checks}

Not every service supports every operation. Query what a backend can do with
`capability` before calling optional operations like `copy` or `rename`:

```ruby
cap = op.capability
if cap.copy
  op.copy("a.txt", "b.txt")
end
```

`Capability` exposes a boolean (or value) per operation, including `read`,
`write`, `stat`, `delete`, `create_dir`, `copy`, `rename`, `list`, and the
`list_with_recursive` / `write_can_append` style fine-grained flags. The same
capability is available from `op.info.capability`.
