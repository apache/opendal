There two implementations of WebHDFS REST API:

- Native via HDFS Namenode and Datanode, data are transferred between nodes directly.
- [HttpFS](https://hadoop.apache.org/docs/stable/hadoop-hdfs-httpfs/index.html) is a gateway before hdfs nodes, data are proxied.

## Capabilities

Depending on its configuration and the backing system, this service can expose:

- [x] create_dir
- [x] stat
- [x] read
- [x] write
- [x] delete
- [x] list
- [ ] copy
- [ ] rename
- [ ] ~~presign~~

Inspect the effective capability set with [`opendal_core::Operator::info`] and
[`opendal_core::OperatorInfo::capability`] after building an operator.

WebHDFS supports native recursive delete for directories. A recursive delete
removes the directory and its descendants in a single WebHDFS request.

## Differences with HDFS

The [HDFS service](https://docs.rs/opendal-service-hdfs) uses HDFS's native
Java client and requires a working Java and Hadoop environment. WebHDFS uses
the HTTP API instead.

## WebHDFS Compatibility Guidelines

### File Creation and Write

For [File creation and write](https://hadoop.apache.org/docs/r3.1.3/hadoop-project-dist/hadoop-hdfs/WebHDFS.html#Create_and_Write_to_a_File) operations,
OpenDAL WebHDFS is optimized for Hadoop Distributed File System (HDFS) versions 2.9 and later.
This involves two API calls in webhdfs, where the initial `put` call to the namenode is redirected to the datanode handling the file data.
The optional `noredirect` flag can be set to prevent redirection. If used, the API response body contains the datanode URL, which is then utilized for the subsequent `put` call with the actual file data.
OpenDAL automatically sets the `noredirect` flag with the first `put` call. This feature is supported starting from HDFS version 2.9.
HttpFS supports the flag since Hadoop 3.2.1. Writes and appends through an older HttpFS fail.

### Multi-Write Support

OpenDAL WebHDFS supports multi-write operations by creating temporary files in the specified `atomic_write_dir`.
The final concatenation of these temporary files occurs when the writer is closed.
However, it's essential to be aware of HDFS concat restrictions for earlier versions,
where the target file must not be empty, and its last block must be full. Due to these constraints, the concat operation might fail for HDFS 2.6.
This issue, identified as [HDFS-6641](https://issues.apache.org/jira/browse/HDFS-6641), has been addressed in later versions of HDFS.

Despite the option's name, a multi-write overwrite is not atomic. Closing the writer deletes the existing file and then
renames the new file into place. Readers can find no file in between, and if the rename fails, the old file is lost. If
another client creates a directory at the target in between, HDFS moves the new file into that directory and closing the
writer still succeeds. An earlier write that failed can also replace the new file later, see [Failed Uploads](#failed-uploads).

Once the deletion may have taken effect, aborting the writer fails instead of removing the staged file from
`atomic_write_dir`. Errors from closing or aborting the writer name that file in `staged_data`, relative to `root`. A
canceled or timed-out close cannot report it. If the reply to the rename was lost, the file may already be at the target,
so check both places before you recover or remove anything.

A rename that HDFS rejects, for example because of safe mode or a quota, is not retried. Until the writer is aborted,
closing it again returns the same error. To recover the staged file:

1. Resolve the cause: wait until HDFS has left safe mode, or raise the quota.
2. Check the target. If another client has created a file or directory there, decide what to keep first. Renaming onto a
   directory moves the staged file into it.
3. Move the staged file to the target with an HDFS client, for example `hdfs dfs -mv <root>/<staged file> <root>/<target>`.
   This service does not expose a rename operation. Alternatively, write the data again with a new writer, and delete the
   staged file only after that write has succeeded.

### Streaming Writes

Pass `(reader, start..end)` as [`opendal_core::WriteInput`] to `Operator::write` or `Operator::write_with` to stream an
exact range without first collecting each chunk in memory. This requires a native target and an HTTP transport that implements
`fetch_stream`.

With `atomic_write_dir`, each `chunk` of the range becomes a temporary file, and `concurrent` controls how many are
uploaded at once. Without `chunk`, the whole range becomes one temporary file. The target is only touched after all
uploads have succeeded, and the rules for multi-writes above apply from then on. Buffered input that fits in one chunk
is still written directly to the target.

Without `atomic_write_dir`, the range is written directly to the target in one upload, and `chunk` and `concurrent` are
ignored. A failure can then leave a partial file and lose the old one.

Keep the source unchanged until the write completes, and do not write a file onto itself. Safe retries and HTTP 307 or
308 redirects can read the affected range again. An upload with an unknown outcome is not repeated, see
[Failed Uploads](#failed-uploads). That includes a source that fails during an upload, so add `RetryLayer` to the source
operator as well. It also includes a connection that is refused after the source has been read, for example by the
target of a redirect.

Dropping the write future does not clean up and can leave temporary files in `atomic_write_dir`.

### Failed Uploads

Every `CREATE` is sent with `overwrite=true`. If the connection breaks, a DataNode can still handle that upload after a
later one to the same path has finished, and replace the complete file with a partial one.

So if an upload may have reached a DataNode and its outcome is unknown, the writer does not repeat it, even with
`RetryLayer`. This includes lost replies, canceled uploads and gateway errors such as 503. `RetryLayer` can still repeat
temporary failures to get the upload URL, uploads whose connection was refused, and uploads that HDFS rejects because of
safe mode.

If such an upload fails while the writer is being closed, closing it again returns the recorded error. If it fails during a
`write`, closing the writer fails too, but the error may only say that the writer must be aborted.

The late upload can even overwrite a separate, later write to the same path that has already succeeded. This affects
all writes that go directly to the target, including buffered input that fits in one chunk when `atomic_write_dir` is
set. A late upload of a staged chunk only affects its temporary file, but can leave that file in `atomic_write_dir`
after the writer was aborted.

Appends are not protected in this way. `RetryLayer` can repeat them after a lost reply.

In summary, OpenDAL WebHDFS is designed for optimal compatibility with HDFS, specifically versions 2.9 and later.

## Configuration

Use [`crate::WebhdfsConfig`] for serializable configuration and this builder's
methods for direct construction. The field and method documentation defines
accepted values, defaults, and environment interaction.

## Examples

### Via Builder

```rust,no_run
use std::sync::Arc;

use anyhow::Result;
use opendal_service_webhdfs::Webhdfs;
use opendal_core::Operator;

#[tokio::main]
async fn main() -> Result<()> {
    let mut builder = Webhdfs::default()
        // set the root for WebHDFS, all operations will happen under this root
        //
        // Note:
        // if the root exists, the builder will automatically create the
        // root directory for you
        // if the root exists and is a directory, the builder will continue working
        // if the root exists and is a file, the builder will fail on building backend
        .root("/path/to/dir")
        // set the endpoint of webhdfs namenode, controlled by dfs.namenode.http-address
        // default is http://127.0.0.1:9870
        .endpoint("http://127.0.0.1:9870")
        // set the delegation_token for builder
        .delegation("delegation_token")
        // set atomic_write_dir for builder
        .atomic_write_dir(".opendal_tmp/");

    let op: Operator = Operator::new(builder)?;

    Ok(())
}
```
