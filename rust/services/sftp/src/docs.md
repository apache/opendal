## Capabilities

Depending on its configuration and the backing system, this service can expose:

- [x] create_dir
- [x] stat
- [x] read
- [x] write
- [x] delete
- [x] list
- [x] copy
- [x] rename
- [ ] ~~presign~~

Inspect the effective capability set with [`opendal_core::Operator::info`] and
[`opendal_core::OperatorInfo::capability`] after building an operator.

`Writer::abort` closes an open file handle and reports any close error.
Otherwise it returns `ErrorKind::Unsupported` because SFTP writes directly to
the destination and cannot roll back changes. Aborting an unused writer
leaves the destination untouched.

`copy` needs the `copy-data` SFTP extension, which OpenSSH supports from 9.0.
Without it, `copy` returns `ErrorKind::Unsupported`.

`rename` replaces an existing destination only when the server supports
`posix-rename@openssh.com`. With `if_not_exists(true)`, OpenDAL uses the
standard SFTP v3 rename request even on OpenSSH. If the server reports a
generic failure and OpenDAL confirms the destination file exists, the
operation returns `ErrorKind::ConditionNotMatch`.

If the server reports a generic failure when opening the copy destination or
renaming a file, OpenDAL returns `ErrorKind::IsADirectory` when it can confirm
that the destination is a directory.

## Streaming writes

Pass `(reader, start..end)` as [`opendal_core::WriteInput`] to
`Operator::write` or `Operator::write_with`. SFTP streams the exact range to
consecutive file offsets. Set `chunk` to split the input into sequential
ranges. On a temporary error, `RetryLayer` rereads the failed range and
writes it at the same offsets on the open handle. Keep the source unchanged
until the write finishes.

Opening the destination creates or truncates it, even for an empty range.
Use `if_not_exists(true)` to require a new file. A failed write can leave a
partial file, so use a destination distinct from the source. If the session
is lost while opening or writing the file, the writer cannot safely reopen it.

SFTP holds a destination connection while reading the source. For concurrent
SFTP-to-SFTP transfers, build separate source and destination operators or
leave enough connections in the shared pool for source reads.

## Configuration

Use [`crate::SftpConfig`] for serializable configuration and this builder's
methods for direct construction. The field and method documentation defines
accepted values, defaults, and environment interaction.

The service connects with a built-in SSH client. It does not run the `ssh`
executable and works on Linux, macOS, and Windows.

The pool holds up to 64 connections and runs up to four SSH handshakes at a
time to stay below OpenSSH's default MaxStartups threshold of ten. SSH
keepalives probe idle connections every 30 seconds and tolerate three missed
replies. Checkout checks local session state without a round trip to the server.

Use `TimeoutLayer` to bound operations, including pool waits and connection
setup. Configure both control and I/O timeouts because reads, writes, and
listings can connect on the first I/O call. Add `RetryLayer` outside it to
retry temporary errors.

The first call to `next` reads and closes one directory before returning an
entry. This releases the connection while a recursive or glob walk visits
children. First-entry latency includes all batches and the close. Memory use
scales with the entries buffered for the current directory and any parent
directories still on the traversal stack. Cancelling this load discards the
partial result. A retry opens the directory again.

### Authentication

The service logs in as `user`, which defaults to the `USER` or `USERNAME`
environment variable.

Set `password` to use only SSH password authentication. The builder and string
options preserve the supplied string, including an empty string and whitespace.
The service applies `known_hosts_strategy` before sending the password. A
server refusal returns permanent `ErrorKind::PermissionDenied`. Setting both
`key` and `password` returns `ErrorKind::ConfigInvalid` when building the
service. Supply a password through the `password` option when configuring the
service with a URI.

With `password` unset, the service tries public keys in this order:

1. The private key at `key`, when set. The service tries no other key.
2. The keys of the SSH agent at `SSH_AUTH_SOCK`, on Unix.
3. `~/.ssh/id_rsa`, `~/.ssh/id_ecdsa`, and `~/.ssh/id_ed25519`.

The service cannot decrypt a passphrase-protected key. It skips such a default
key, and returns `ErrorKind::ConfigInvalid` when `key` points to one.

### Host key verification

`known_hosts_strategy` selects how the service checks the host key of the
server against the files that OpenSSH reads by default: `~/.ssh/known_hosts`,
`~/.ssh/known_hosts2`, and `ssh_known_hosts` and `ssh_known_hosts2` in
`/etc/ssh`, or in `%PROGRAMDATA%\ssh` on Windows:

| Strategy | Recorded key | Different key or algorithm, or `@revoked` key | Host not in `known_hosts` |
| --- | --- | --- | --- |
| `strict` (default) | Accept | Reject | Reject |
| `add` | Accept | Reject | Record the key, then accept |
| `accept` | Accept | Accept | Accept |

`add` records keys only in `~/.ssh/known_hosts`, with the host name in plain
text, and rejects a new host if it cannot record the key. `strict` and `add`
reject the connection if they cannot read a file that exists. `accept` does
not read or write any file. The files can contain hashed host names, wildcard
patterns, and `[host]:port` entries. Like OpenSSH, the service asks the server
for a key type that the files record for the host first. It does not support
host certificates and ignores `@cert-authority` entries.

## Differences from the OpenSSH client

The service does not read the OpenSSH client configuration. It reads only the
options of this service and the `known_hosts` files.

| OpenSSH client feature | What to do |
| --- | --- |
| `~/.ssh/config` (`Host` aliases, `HostName`, `User`, `Port`, `IdentityFile`) | Set `endpoint`, `user`, and `key` explicitly. |
| `ProxyJump` and `ProxyCommand` | Not supported. Forward a local port to the server, for example with `ssh -N -L 2222:sftp.internal:22 jump.example.com`, and set `endpoint` to `127.0.0.1:2222`. The host key is then checked for `[127.0.0.1]:2222`. |
| Passphrase-protected keys | On Unix, load the key into the SSH agent and leave `key` unset. |
| User certificates (`*-cert.pub` files and agent certificates) | Not supported. Authenticate with a plain key. |
| SSH agent on Windows | Not supported. Set `key` to a key without a passphrase. |
| `StrictHostKeyChecking=no`, which records new keys | `accept` does not record keys. Use `add` to record them. |

Add a verified host key to `~/.ssh/known_hosts`. Compare the fingerprint that
`ssh-keygen -lf` prints with one from the server administrator first:

```shell
ssh-keyscan -p 2222 sftp.example.com > sftp.example.com.key
ssh-keygen -lf sftp.example.com.key
cat sftp.example.com.key >> ~/.ssh/known_hosts
```

Load a passphrase-protected key into the SSH agent before you start the
application:

```shell
eval "$(ssh-agent)"
ssh-add ~/.ssh/id_ed25519
```

## Example

### Via Builder

```rust,no_run
use anyhow::Result;
use opendal_service_sftp::Sftp;
use opendal_core::Operator;

#[tokio::main]
async fn main() -> Result<()> {
    let builder = Sftp::default()
        .endpoint("ssh://alice@sftp.example.com:2222")
        .key("/home/alice/.ssh/id_ed25519")
        .root("/upload");

    let op: Operator = Operator::new(builder)?;
    Ok(())
}
```
