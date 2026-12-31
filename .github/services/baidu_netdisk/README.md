# Baidu Netdisk behavior tests

Create a personal software application in the [Baidu Netdisk Open Platform](https://pan.baidu.com/union/console/applist)
and follow the [authorization flow](https://pan.baidu.com/union/doc/al0rwqzzl) with the `basic,netdisk` OAuth scope.

Each contributor can run the suite with their own development account and
application. Keep the AppKey, SecretKey and tokens in a private credential
store. For each run, supply a current access token and a dedicated directory
under the application's root, for example `/apps/MyApp/opendal-tests/`.
Keep the trailing slash. The testkit appends a random subdirectory and writes
real files there. Remove that run directory after checking the results.

Set only `OPENDAL_BAIDU_NETDISK_ACCESS_TOKEN` and `OPENDAL_BAIDU_NETDISK_ROOT`
for this service in the shell or local `.env`, then run:

```sh
cd rust
# Baidu Netdisk rejects the emoji in the source name before the copy.
OPENDAL_TEST=baidu-netdisk OPENDAL_TEST_IO_TIMEOUT=300 \
  OPENDAL_TEST_SKIP=test_copy_file_with_non_ascii_name \
  cargo test --locked --test behavior --features tests,services-baidu-netdisk -- --test-threads=1

# Run the Baidu Netdisk filename case with the same credentials.
OPENDAL_TEST=baidu-netdisk cargo test --locked -p opendal-service-baidu-netdisk --test live
```

Only the access token reaches the test processes. Renew it before a run when
necessary. Have one credential owner exchange the latest refresh token and
atomically save the new token pair before starting another run. If the exchange
outcome is unknown or the latest refresh token was lost, authorize the account
again. Each contributor can obtain a separate grant without sharing credentials.

The first command skips only the shared emoji copy case. The second checks
that Baidu Netdisk rejects both emoji names, then copies a Chinese filename
to an accented Latin filename and verifies the contents. It creates a random
`filename-copy-<uuid>/` directory under the configured root and attempts to
remove it even if the case fails.
