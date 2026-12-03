# Unreleased

## Capabilities and storage hints

Read `op.Info.Hints.Shared` in place of `op.Info.Capability.Shared`.
`Hints` also reports `FileAndDirCoexist` and `DirStat`. Capability limits
remain `ulong?` and preserve their full unsigned range on all targets.

Pass best-effort options such as presentation headers, response overrides,
and page-size hints directly. Their capability flags have been removed. A
write with `UserMetadata`, including an empty dictionary, requires
`WriteWithUserMetadata`.

## Operation options

`Operator.Copy` and `Operator.CopyAsync` now take an optional `CopyOptions`
argument. `Operator.Rename` and `Operator.RenameAsync` take an optional
`RenameOptions` argument. Rebuild callers against the updated binding.

On the async methods, the new argument comes before the cancellation token.
Use the `cancellationToken` named argument in calls that previously supplied
the token as the third argument.

```diff
-await op.CopyAsync(source, destination, ct);
-await op.RenameAsync(source, destination, ct);
+await op.CopyAsync(source, destination, cancellationToken: ct);
+await op.RenameAsync(source, destination, cancellationToken: ct);
```

`IOptions` is now internal, and `NativeOptionsHandle` and
`BuildNativeOptionsHandle()` have been removed. Pass the public classes in
`OpenDAL.Options` directly to operator methods without building native handles.

## Native Alluxio service removal

The .NET binding removes `OpenDAL.ServiceConfig.AlluxioServiceConfig` and
the `alluxio` scheme. If you use this service, see the
[Alluxio service migration guidance](https://github.com/apache/opendal/blob/main/core/core/src/docs/upgrade.md#native-alluxio-service-removal).
