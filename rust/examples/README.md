# Apache OpenDAL™ Rust Core Examples

Thank you for using OpenDAL!

Those examples are designed to help you to understand how to use OpenDAL Rust Core.

## Setup

The [FIPS TLS example](fips-tls/) has its own Cargo workspace to isolate TLS features.
Follow the [FIPS TLS instructions](../http-transports/reqwest/README.md#fips-tls) to run it.

For examples that need service configuration, copy `.env.example` at the repository root to `.env` and set the values for your service.

Take `fs` for example, we need to change to enable behavior test on `fs` on `/tmp`.

```dotenv
OPENDAL_FS_ROOT=/path/to/dir
OPENDAL_FS_ATOMIC_WRITE_DIR=/path/to/dir
```

into

```dotenv
OPENDAL_FS_ROOT=/tmp/
OPENDAL_FS_ATOMIC_WRITE_DIR=/tmp/
```
