# Contributing to Apache OpenDAL™ Ruby Binding

## Development

Install gem and its dependencies:

```shell
bundle
```

Build bindings:

```shell
bundle exec rake compile
```

Run tests:

```shell
bundle exec rake test:base

# Optional
OPENDAL_TEST=fs bundle exec rake test:service
```

Run linters:

```shell
bundle exec rake standard:fix
rustfmt --config-path ../../rustfmt.toml src/*.rs # Run rustfmt for Rust files
cargo clippy --fix --all-targets # Run rust linter clippy
```

## Service tests

Rake runs `test/service/*_test.rb` against the selected setup. Inherit from
`Service::TestCase`, use `@op`, and call `skip` for missing capabilities. Keep
service selectors, setup variables, silent returns and polling out of these
cases. Use `test/*_test.rb` and explicit local operators for binding-only tests.
Run `just lint-behavior` from the repository root.

For a [setup-specific skip](../../rust/opendal/tests/behavior/README.md#setup-specific-skips),
guard the setup with `TEST_HARNESS` set to `ruby`. List exact Minitest method
names, separated by commas. The optional `behavior::` prefix is ignored. Empty,
duplicate, ambiguous, wildcard and unknown names fail before name filtering.
To retry only the listed cases locally, use the same selection with `--ignored`.

```shell
OPENDAL_TEST=memory OPENDAL_TEST_SKIP=test_read_and_write_text bundle exec rake test:service
OPENDAL_TEST=memory OPENDAL_TEST_SKIP=test_read_and_write_text bundle exec rake test:service TESTOPTS=--ignored
```
