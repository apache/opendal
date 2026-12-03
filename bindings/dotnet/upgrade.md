# Unreleased

## Operation options

`Operator.CopyAsync` and `Operator.RenameAsync` take optional `CopyOptions`
and `RenameOptions` parameters, respectively, before the cancellation token.
Rebuild callers against the updated binding. Pass an existing third positional
`CancellationToken` by name.

```diff
-await op.CopyAsync(source, destination, ct);
-await op.RenameAsync(source, destination, ct);
+await op.CopyAsync(source, destination, cancellationToken: ct);
+await op.RenameAsync(source, destination, cancellationToken: ct);
```

`IOptions` is now internal, and `NativeOptionsHandle` and
`BuildNativeOptionsHandle()` are gone. Pass the public classes in
`OpenDAL.Options` directly to operator methods without building native handles.

## Native Alluxio service removal

The .NET binding removes `OpenDAL.ServiceConfig.AlluxioServiceConfig` and
the `alluxio` scheme. If you use this service, see the
[Alluxio service migration guidance](https://github.com/apache/opendal/blob/main/core/core/src/docs/upgrade.md#native-alluxio-service-removal).
