# Unreleased

## Upgrade OpenDAL to v0.60

When upgrading to a `parquet_opendal` release built on OpenDAL 0.60, update
your direct `opendal` dependency to `0.60`. `AsyncReader::new` and
`AsyncWriter::new` expect the `Reader` and `Writer` types from that version.

## Upgrade Arrow and Parquet to v60.2

`parquet_opendal` now requires `parquet` 60.2 or later in the 60.x series.
Update any direct `parquet` and `arrow` dependencies to `60.2` or later in
the 60.x series so callers and the integration use the same Parquet traits
and Arrow types.

# Upgrade to v0.10

## Upgrade OpenDAL to v0.59

`parquet_opendal` 0.10 uses `opendal` 0.59. Update both dependencies together when they appear in the same dependency graph:

```diff
-opendal = "0.58"
-parquet_opendal = "0.9"
+opendal = "0.59"
+parquet_opendal = "0.10"
```

# Upgrade to v0.9

## Bump Arrow and Parquet versions to v59

`parquet_opendal` now requires `arrow` and `parquet` version 59.0.0 or higher.

# Upgrade to v0.8

## Bump arrow version to v58

`parquet_opendal` now requires `arrow` version 58.0.0 or higher.

# Upgrade to v0.5

## Bump arrow version to v54

`parquet_opendal` now requires `arrow` version 54.0.0 or higher.
