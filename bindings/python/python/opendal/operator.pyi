# Licensed to the Apache Software Foundation (ASF) under one
# or more contributor license agreements.  See the NOTICE file
# distributed with this work for additional information
# regarding copyright ownership.  The ASF licenses this file
# to you under the Apache License, Version 2.0 (the
# "License"); you may not use this file except in compliance
# with the License.  You may obtain a copy of the License at
#
#   http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing,
# software distributed under the License is distributed on an
# "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
# KIND, either express or implied.  See the License for the
# specific language governing permissions and limitations
# under the License.

import collections.abc
from datetime import datetime, timedelta
from os import PathLike
from typing import Any, SupportsIndex, final

from typing_extensions import Unpack

from .capability import Capability, Hints
from .config import ContextConfig, LayerConfig, ServiceConfig
from .file import AsyncFile, File
from .layers import Layer
from .options import (
    ChecksumAlgorithm,
    ComposeSource,
    DeleteEntry,
    OpenKwargs,
    WriteChecksum,
)
from .services import Scheme
from .types import Entry, Metadata, PresignedRequest

__all__ = ["AsyncOperator", "Operator"]

@final
class AsyncOperator:
    """
    The async equivalent of `Operator`.

    `AsyncOperator` is the entry point for all async APIs.

    See Also
    --------
    Operator
    """

    def __new__(
        cls, /, scheme: str | Scheme, **kwargs: str | PathLike[str]
    ) -> AsyncOperator:
        """
        Create a new `AsyncOperator`.

        Parameters
        ----------
        scheme : str | Scheme
            The scheme of the service.
        **kwargs : dict
            The options for the service. Path-like values are converted to strings.

        Returns
        -------
        AsyncOperator
            The new async operator.
        """
    def __reduce__(self, /) -> Any: ...
    def capability(self, /) -> Capability:
        """
        Get all capabilities of this operator.

        Returns
        -------
        Capability
            The capability of the operator.
        """
    def check(self, /) -> collections.abc.Awaitable[None]:
        """
        Check if the operator is able to work correctly.

        Returns
        -------
        coroutine
            An awaitable that completes when the check is finished.

        Raises
        ------
        Exception
            If the operator is not able to work correctly.
        """
    def compose(
        self,
        /,
        sources: collections.abc.Iterable[str | PathLike[str] | ComposeSource],
        target: str | PathLike[str],
        *,
        cache_control: str | None = None,
        content_type: str | None = None,
        content_disposition: str | None = None,
        content_encoding: str | None = None,
        user_metadata: dict[str, str] | None = None,
        if_match: str | None = None,
        if_none_match: str | None = None,
        if_version_match: str | None = None,
        if_version_not_match: str | None = None,
        if_not_exists: bool | None = None,
        if_not_changed: Metadata | None = None,
        concurrent: SupportsIndex | None = None,
    ) -> collections.abc.Awaitable[Metadata]:
        """
        Compose complete source objects into `target` in iteration order.

        `sources` must not be empty, and `target` must not be one of the
        sources. Composition preserves every source object. It does not read
        source bytes through the client when the service supports native
        composition.

        Notes
        -----
        This method collects `sources` and converts each source before
        composition starts. A single path or `ComposeSource` is not accepted.

        Parameters
        ----------
        sources : Iterable[str | PathLike[str] | ComposeSource]
            The source objects, in order. A `ComposeSource` dict holds a
            `path` and the options of that source, such as
            `{"path": path, "version": version}`, and raises `TypeError` for
            an unknown key.
        target : str
            The path of the composed object.
        cache_control : str, optional
            The Cache-Control metadata of the target.
        content_type : str, optional
            The Content-Type metadata of the target.
        content_disposition : str, optional
            The Content-Disposition metadata of the target.
        content_encoding : str, optional
            The Content-Encoding metadata of the target.
        user_metadata : dict, optional
            The user metadata of the target.
        if_match : str, optional
            Compose only when the target has this ETag.
        if_none_match : str, optional
            Compose only when the target does not have this ETag.
        if_version_match : str, optional
            Compose only when the target has this version.
        if_version_not_match : str, optional
            Compose only when the target does not have this version.
        if_not_exists : bool, optional
            Compose only when no target exists.
        if_not_changed : Metadata, optional
            Compose only when the target still has the version or ETag that
            this `Metadata` from `stat()` or `list()` recorded.
        concurrent : int, optional
            The maximum number of backend composition tasks. Defaults to 1.

        Returns
        -------
        Awaitable[Metadata]
            An awaitable that returns the metadata of the composed object.

        Raises
        ------
        Unsupported
            If the service does not support compose or an option that is set.
        ConfigInvalid
            If `sources` is empty, or if an `if_not_changed` has neither a
            version nor a non-weak ETag.
        ConditionNotMatch
            If a target condition is false, or if an `if_not_changed`
            conflicts with an explicit condition.
        IsSameFile
            If `target` is one of the sources.
        IsADirectory
            If `target` or a source is a directory path.
        """
    def copy(
        self,
        /,
        source: str | PathLike[str],
        target: str | PathLike[str],
        *,
        if_not_exists: bool | None = None,
        if_match: str | None = None,
        if_none_match: str | None = None,
        if_version_match: str | None = None,
        if_version_not_match: str | None = None,
        if_not_changed: Metadata | None = None,
        source_version: str | None = None,
        replace_metadata: bool | None = None,
        user_metadata: dict[str, str] | None = None,
        content_type: str | None = None,
        content_language: str | None = None,
        content_disposition: str | None = None,
        content_encoding: str | None = None,
        cache_control: str | None = None,
        source_content_length_hint: SupportsIndex | None = None,
        concurrent: SupportsIndex | None = None,
        chunk: SupportsIndex | None = None,
    ) -> collections.abc.Awaitable[None]:
        """
        Copy a file from one path to another.

        Parameters
        ----------
        source : str
            The path to the source file.
        target : str
            The path to the target file.
        if_not_exists : bool, optional
            If True, require `copy_with_if_not_exists` and raise `Unsupported`
            if the service lacks it. Raise `ConditionNotMatch` if the target
            already exists. Defaults to False, which allows overwriting.
        if_match : str, optional
            Copy only when the target has this ETag.
        if_none_match : str, optional
            Copy only when the target does not have this ETag.
        if_version_match : str, optional
            Copy only when the target has this version.
        if_version_not_match : str, optional
            Copy only when the target does not have this version.
        if_not_changed : Metadata, optional
            Copy only when the target still has the version or ETag that this
            `Metadata` from `stat()` or `list()` recorded.
        source_version : str, optional
            The version of the source file to copy.
        replace_metadata : bool, optional
            Replace the target's metadata set and allow same-path copy. Defaults
            to False. Set True to supply metadata options or to clear all copied
            metadata. Requires `copy_with_replace_metadata`.
        user_metadata : dict, optional
            The complete user metadata of the target. Requires
            `replace_metadata` and `copy_with_user_metadata`.
        content_type : str, optional
            The requested Content-Type when replacing metadata (best effort).
        content_language : str, optional
            The requested Content-Language when replacing metadata (best effort).
        content_disposition : str, optional
            The requested Content-Disposition when replacing metadata (best effort).
        content_encoding : str, optional
            The requested Content-Encoding when replacing metadata (best effort).
            Copy does not re-encode the bytes.
        cache_control : str, optional
            The requested Cache-Control when replacing metadata (best effort).
        source_content_length_hint : int, optional
            The known size of the source file. Set it only when the source
            cannot change, for example with `source_version`.
        concurrent : int, optional
            The number of copy steps to run concurrently, where supported.
        chunk : int, optional
            The size of each copy step, where the service copies in steps.

        Returns
        -------
        coroutine
            An awaitable that completes when the copy is finished.
        """
    def create_dir(
        self, /, path: str | PathLike[str]
    ) -> collections.abc.Awaitable[None]:
        """
        Create a directory at the given path.

        Notes
        -----
        To indicate that a path is a directory, it must end with a `/`.
        This operation is always recursive, like `mkdir -p`.

        Parameters
        ----------
        path : str
            The path to the directory.

        Returns
        -------
        coroutine
            An awaitable that completes when the directory is created.
        """
    def delete(
        self,
        /,
        path: str | PathLike[str],
        *,
        version: str | None = None,
        recursive: bool | None = None,
        if_match: str | None = None,
        if_none_match: str | None = None,
        if_version_match: str | None = None,
        if_version_not_match: str | None = None,
        if_not_changed: Metadata | None = None,
    ) -> collections.abc.Awaitable[None]:
        """
        Delete a file at the given path.

        Notes
        -----
        Deleting a path that does not exist succeeds only when the supplied
        options are valid and supported and all supplied conditions hold.

        Parameters
        ----------
        path : str
            The path to the file.
        version : str, optional
            The version of the file to delete. Only supported on version-aware backends.
        recursive : bool, optional
            If True, delete the path recursively.
            Only supported on backends that support recursive delete.
        if_match : str, optional
            If set, only delete when the existing object's ETag matches.
        if_none_match : str, optional
            If set, only delete when the existing object's ETag does not match.
        if_version_match : str, optional
            If set, only delete when the existing object has this version.
        if_version_not_match : str, optional
            If set, only delete when the existing object does not have this
            version.
        if_not_changed : Metadata, optional
            If set, only delete when the object still has the version or ETag
            that this `Metadata` from `stat()` or `list()` recorded.

        Returns
        -------
        coroutine
            An awaitable that completes when the file is deleted.
        """
    def delete_many(
        self,
        /,
        paths: collections.abc.Iterable[DeleteEntry],
        *,
        concurrent: SupportsIndex | None = None,
    ) -> collections.abc.Awaitable[None]:
        """
        Delete a collection of paths, each with its own or default options.

        Notes
        -----
        This method collects the iterable and converts its Python path objects
        before deletion starts, using memory proportional to the number of paths.
        Empty collections do nothing. Paths that do not exist are ignored.
        Storage or path-validation errors can leave some paths deleted; this
        operation is not atomic and does not guarantee a single remote request.
        Use `remove_all` to recursively delete a path prefix.

        Parameters
        ----------
        paths : Iterable[DeleteEntry]
            The paths to delete. A `(path, options)` pair deletes `path` with
            the `delete()` keyword arguments in `options`, such as
            `{"if_not_changed": metadata}`, and raises `TypeError` for an
            unknown key. A single path is not accepted.
        concurrent : int, optional
            The maximum number of backend delete tasks in flight. Each task
            deletes one path, or one batch where the service deletes in
            batches. Defaults to one task at a time.

        Returns
        -------
        Awaitable[None]
            An awaitable that completes when deletion finishes.
        """
    def exists(self, /, path: str | PathLike[str]) -> collections.abc.Awaitable[bool]:
        """
        Check if a path exists.

        Parameters
        ----------
        path : str
            The path to check.

        Returns
        -------
        coroutine
            An awaitable that returns True if the path exists, False otherwise.
        """
    @classmethod
    def from_config(
        cls,
        /,
        config: ServiceConfig,
        *,
        context: ContextConfig | None = None,
        layers: collections.abc.Sequence[LayerConfig] | None = None,
    ) -> AsyncOperator:
        """
        Create a new `AsyncOperator` from typed configuration.

        A static type checker validates the service scheme and the options for
        the service, context, and layers. The binding converts non-string values
        such as booleans, integers, finite floats, durations, paths, and flat
        lists or tuples to the strings the registry consumes. For a service
        option that takes a map, such as ``S3Config.assume_role_session_tags``,
        a ``dict`` with ``str`` keys and values becomes a JSON object string.
        A ``dict`` for any other option, and values such as bytes, other
        mappings, and nested sequences, raise ``Unsupported``.

        Construction options are stored when pickling the operator and may
        include credentials. Pickle and copy restore these options before
        replaying layers added via ``.layer()`` in order.

        Parameters
        ----------
        config : ServiceConfig
            A service configuration such as ``opendal.config.S3Config``.
        context : ContextConfig | None
            Optional per-operator runtime settings, such as an HTTP proxy.
        layers : Sequence[LayerConfig] | None
            Optional declarative layers, applied in sequence order.

        Returns
        -------
        AsyncOperator
            The new async operator.

        Examples
        --------
        .. code-block:: python

            import opendal
            from opendal.config import S3Config

            op = opendal.AsyncOperator.from_config(
                S3Config(scheme="s3", bucket="my-bucket")
            )
        """
    @classmethod
    def from_uri(cls, /, uri: str, **kwargs: str) -> AsyncOperator:
        """
        Create a new `AsyncOperator` from a URI string.

        The URI encodes the scheme and configuration in a single string, e.g.
        ``memory://`` or ``s3://bucket/path?region=us-east-1``. The scheme must
        belong to a service enabled in this build. Encode service options as
        query parameters; use ``urllib.parse.urlencode`` when building the URI
        dynamically.

        Parameters
        ----------
        uri : str
            The URI of the service, including any options as query parameters.
        **kwargs : dict
            Overrides for URI options. Prefer the URI query string.

        Returns
        -------
        AsyncOperator
            The new async operator.

        Examples
        --------
        .. code-block:: python

            from urllib.parse import urlencode
            import opendal

            op = opendal.AsyncOperator.from_uri("memory://")
            query = urlencode({"region": "us-east-1"})
            op = opendal.AsyncOperator.from_uri(
                f"s3://bucket/path?{query}"
            )
        """
    def hints(self, /) -> Hints:
        """Get the storage properties of the composed operator."""
    def layer(self, /, layer: Layer) -> AsyncOperator:
        """
        Add a new layer to the operator.

        Pickle and copy preserve the order of all layers, including repeats.
        A shallow copy shares dynamic concurrency limits with the original.
        Operators pickled or deep-copied together share fresh limits if they
        shared them before. Spawned workers have separate counters.

        Parameters
        ----------
        layer : Layer
            The layer to add.

        Returns
        -------
        AsyncOperator
            A new operator with the layer added.
        """
    def list(
        self,
        /,
        path: str | PathLike[str],
        *,
        limit: SupportsIndex | None = None,
        start_after: str | None = None,
        recursive: bool | None = None,
        versions: bool | None = None,
        deleted: bool | None = None,
        glob: str | None = None,
    ) -> collections.abc.Awaitable[collections.abc.AsyncIterable[Entry]]:
        """
        List entries in the given directory.

        Parameters
        ----------
        path : str
            The path to the directory.
        limit : int, optional
            The maximum number of entries the service returns per request, as
            a hint. It does not cap the total: iteration continues across
            pages until every entry is returned. Some services, such as fs
            and memory, ignore it.
        start_after : str, optional
            The entry to start after.
        recursive : bool, optional
            Whether to list recursively.
        versions : bool, optional
            Whether to list versions.
        deleted : bool, optional
            Whether to list deleted entries.
        glob : str, optional
            Filter entries with a case-sensitive Unix shell style glob pattern.
            `opendal.options.ListKwargs` describes the pattern syntax.

        Returns
        -------
        coroutine
            An awaitable that returns an async iterator over the entries.
        """
    def open(
        self,
        /,
        path: str | PathLike[str],
        mode: str,
        *,
        abort_on_error: bool = False,
        **kwargs: Unpack[OpenKwargs],
    ) -> collections.abc.Awaitable[AsyncFile]:
        """
        Open an async file-like object for the given path.

        The returned file is an async context manager and reads or writes bytes.
        Use `read()` to supply response header overrides when reading.

        Parameters
        ----------
        path : str
            The path to the file.
        mode : str
            `"r"` to read, `"w"` to write (overwrite by default), `"a"` to append,
            or `"x"` to create a new file. An optional `"b"` can appear before or
            after the letter. All supported modes are binary; text modes such as
            `"rt"` raise `ValueError`. `AsyncFile` writes bytes, so encode text
            with `str.encode()` and decode reads with `bytes.decode()`.
        abort_on_error : bool, optional
            In write, append, or create mode, an exception escaping the
            `async with` block, including `asyncio.CancelledError`, closes the
            handle and discards pending buffers. Set `True` to also ask the
            service to abort the write. Unsupported cleanup is ignored.
            Other cleanup errors add a note to the original exception. Already
            visible data may remain. Normal exit commits an unfinished write.
            Use `await file.close()` to commit or `await file.abort()` to request
            cleanup explicitly.
        **kwargs : dict
            Additional options for the underlying reader or writer. In write and
            create modes, `checksum` takes a `WriteChecksum`: `"any"`, a
            `ChecksumAlgorithm` name, or an `(algorithm, digest)` tuple with the
            raw digest bytes. Omit `checksum` or pass `None` to use the service
            default.

        Raises
        ------
        TypeError
            If `**kwargs` contains an unknown keyword argument, an option with a
            non-`None` value that does not apply to `mode` or, like `limit`, to
            `open()`, or a value that the option cannot take, such as a negative
            `chunk` or `expires`.
        ValueError
            If the mode is invalid or unsupported, including text (`"t"`) and
            update (`"+"`) modes, or if the mode conflicts with `append` or
            `if_not_exists` in `**kwargs`, or if `checksum` names an unknown
            algorithm.
        ConfigInvalid
            If the `checksum` digest has the wrong length for its algorithm.
        ConditionNotMatch
            If create mode (`"x"`) targets an existing file, or another write
            condition fails. The failure can surface from `write()` or `close()`.
        Unsupported
            If the service does not support the requested read or write options,
            including the requested checksum. Append writes cannot request an
            algorithm name or a tuple.
        ChecksumMismatch
            If the checksum fails verification. The failure can surface from
            `write()` or `close()`.
        OSError
            In read mode, if reading fails, for example because the file is
            missing or a condition fails. The failure surfaces from the file's
            read methods, or from `seek()` when seeking from the end needs the
            file size. With a positive `chunk`, no `size`, and no
            `content_length_hint`, `open()` stats the file first and raises such
            errors as `opendal.exceptions` classes itself.
            In write, append, or create mode, if writing fails other than by a
            failed condition. The failure surfaces from the file's `write()`,
            while `close()` raises such errors as `opendal.exceptions` classes.

        Returns
        -------
        coroutine
            An awaitable that returns a file-like object.
        """
    def presign_delete(
        self,
        /,
        path: str | PathLike[str],
        expire_second: SupportsIndex,
        *,
        version: str | None = None,
    ) -> collections.abc.Awaitable[PresignedRequest]:
        """
        Create a presigned request for a delete operation.

        Parameters
        ----------
        path : str
            The path of the object to delete.
        expire_second : int
            The number of seconds until the presigned URL expires.
        version : str, optional
            The version of the file to delete.

        Returns
        -------
        coroutine
            An awaitable that returns a presigned request object.
        """
    def presign_read(
        self,
        /,
        path: str | PathLike[str],
        expire_second: SupportsIndex,
        *,
        version: str | None = None,
        if_match: str | None = None,
        if_none_match: str | None = None,
        if_modified_since: datetime | None = None,
        if_unmodified_since: datetime | None = None,
        content_type: str | None = None,
        cache_control: str | None = None,
        content_disposition: str | None = None,
        offset: SupportsIndex | None = None,
        size: SupportsIndex | None = None,
        if_version_match: str | None = None,
    ) -> collections.abc.Awaitable[PresignedRequest]:
        """
        Create a presigned request for a read operation.

        Parameters
        ----------
        path : str
            The path of the object to read.
        expire_second : int
            The number of seconds until the presigned URL expires.
        version : str, optional
            The version of the file.
        if_match : str, optional
            The ETag to match.
        if_none_match : str, optional
            The ETag to not match.
        if_modified_since : datetime, optional
            Only return if modified since this time.
        if_unmodified_since : datetime, optional
            Only return if unmodified since this time.
        content_type : str, optional
            Override the content type in the presigned response.
        cache_control : str, optional
            Override the cache control in the presigned response.
        content_disposition : str, optional
            Override the content disposition in the presigned response.
        offset : int, optional
            The starting byte offset, defaulting to zero.
        size : int, optional
            The number of bytes to request. Omit it to read through the end.
        if_version_match : str, optional
            Read only when the object matches this version. Use `version` to
            select the version to read.

        Returns
        -------
        coroutine
            An awaitable that returns a presigned request. Send its returned
            headers, including Range for a partial read.

        Raises
        ------
        RangeNotSatisfied
            If the size is zero or the end offset exceeds the unsigned 64-bit limit.
        Unsupported
            If the service does not support the requested condition.
        """
    def presign_stat(
        self,
        /,
        path: str | PathLike[str],
        expire_second: SupportsIndex,
        *,
        version: str | None = None,
        if_match: str | None = None,
        if_none_match: str | None = None,
        if_modified_since: datetime | None = None,
        if_unmodified_since: datetime | None = None,
        content_type: str | None = None,
        cache_control: str | None = None,
        content_disposition: str | None = None,
    ) -> collections.abc.Awaitable[PresignedRequest]:
        """
        Create a presigned request for a stat operation.

        Parameters
        ----------
        path : str
            The path of the object to stat.
        expire_second : int
            The number of seconds until the presigned URL expires.
        version : str, optional
            The version of the file.
        if_match : str, optional
            The ETag to match.
        if_none_match : str, optional
            The ETag to not match.
        if_modified_since : datetime, optional
            Only return if modified since this time.
        if_unmodified_since : datetime, optional
            Only return if unmodified since this time.
        content_type : str, optional
            Override the content type in the presigned response.
        cache_control : str, optional
            Override the cache control in the presigned response.
        content_disposition : str, optional
            Override the content disposition in the presigned response.

        Returns
        -------
        coroutine
            An awaitable that returns a presigned request object.
        """
    def presign_write(
        self,
        /,
        path: str | PathLike[str],
        expire_second: SupportsIndex,
        *,
        content_type: str | None = None,
        content_disposition: str | None = None,
        content_encoding: str | None = None,
        cache_control: str | None = None,
        if_match: str | None = None,
        if_none_match: str | None = None,
        if_not_exists: bool | None = None,
        user_metadata: dict[str, str] | None = None,
        content_language: str | None = None,
        if_version_match: str | None = None,
        if_not_changed: Metadata | None = None,
        checksum: tuple[ChecksumAlgorithm, bytes] | None = None,
    ) -> collections.abc.Awaitable[PresignedRequest]:
        """
        Create a presigned request for a write operation.

        Parameters
        ----------
        path : str
            The path of the object to write to.
        expire_second : int
            The number of seconds until the presigned URL expires.
        content_type : str, optional
            The content type header to set on the file.
        content_disposition : str, optional
            The content disposition header to set on the file.
        content_encoding : str, optional
            The content encoding header to set on the file.
        cache_control : str, optional
            The cache control header to set on the file.
        if_match : str, optional
            The ETag to match when writing the file.
        if_none_match : str, optional
            The ETag to not match when writing the file.
        if_not_exists : bool, optional
            Whether to fail if the file already exists.
        user_metadata : dict, optional
            The user metadata to set on the file.
        content_language : str, optional
            The content language to set on the file when supported by the service.
        if_version_match : str, optional
            Write only when the current object matches this version.
        if_not_changed : Metadata, optional
            Write only when the current object matches the identity in this
            metadata. Prefer a supported version match, otherwise use a strong ETag.
        checksum : tuple[ChecksumAlgorithm, bytes], optional
            A precomputed `(algorithm, digest)` tuple with the raw digest bytes.
            The service verifies the checksum when the client sends the upload.

        Returns
        -------
        coroutine
            An awaitable that returns a presigned request. Send its returned
            headers with the upload.

        Raises
        ------
        ConfigInvalid
            If the checksum digest has the wrong length or the metadata lacks
            a version and a strong ETag.
        ConditionNotMatch
            If the metadata identity conflicts with an explicit condition.
        Unsupported
            If the service cannot enforce the requested condition or checksum
            on a presigned upload. Providing a checksum name without its digest
            also raises this error.
        """
    def read(
        self,
        /,
        path: str | PathLike[str],
        *,
        version: str | None = None,
        concurrent: SupportsIndex | None = None,
        chunk: SupportsIndex | None = None,
        offset: SupportsIndex | None = None,
        prefetch: SupportsIndex | None = None,
        size: SupportsIndex | None = None,
        limit: SupportsIndex | None = None,
        if_match: str | None = None,
        if_none_match: str | None = None,
        if_version_match: str | None = None,
        if_version_not_match: str | None = None,
        if_modified_since: datetime | None = None,
        if_unmodified_since: datetime | None = None,
        content_length_hint: SupportsIndex | None = None,
        content_type: str | None = None,
        cache_control: str | None = None,
        content_disposition: str | None = None,
    ) -> collections.abc.Awaitable[bytes]:
        """
        Read all or a selected range of bytes from a file.

        A positive `prefetch` cannot be combined with `limit`, `content_type`,
        `cache_control`, or `content_disposition`. Combining them raises
        `ValueError`.

        Parameters
        ----------
        path : str
            The path to the file.
        version : str, optional
            The version of the file.
        concurrent : int, optional
            The number of chunks to read concurrently. Has no effect without
            `chunk`.
        chunk : int, optional
            The size of each chunk.
        offset : int, optional
            The byte offset to start reading from. Defaults to the start of
            the file.
        prefetch : int, optional
            The number of completed chunks that stop counting against
            `concurrent` while they wait to be consumed, in a read with `chunk`
            and a `concurrent` above one.
        size : int, optional
            The number of bytes to read from `offset`. Defaults to the rest of
            the file.
        limit : int, optional
            The maximum number of bytes to return from `offset`. The read accepts
            the end of the file before `limit` bytes. Raises `ConfigInvalid` with
            a positive `chunk` or a `concurrent` above one.
        if_match : str, optional
            The ETag of the file.
        if_none_match : str, optional
            The ETag of the file.
        if_version_match : str, optional
            Read only when the file has this exact version.
        if_version_not_match : str, optional
            Read only when the file does not have this version.
        if_modified_since : datetime, optional
            The last modified time of the file.
        if_unmodified_since : datetime, optional
            The last modified time of the file.
        content_length_hint : int, optional
            The known size of the file. A read with `chunk` and no `size` uses it
            instead of first stating the file, so a hint below the real size
            returns fewer bytes.
        content_type : str, optional
            The Content-Type response header override, where supported.
        cache_control : str, optional
            The Cache-Control response header override, where supported.
        content_disposition : str, optional
            The Content-Disposition response header override, where supported.

        Returns
        -------
        coroutine
            An awaitable that returns the contents of the file as bytes.
        """
    def remove_all(
        self, /, path: str | PathLike[str]
    ) -> collections.abc.Awaitable[None]:
        """
        Recursively remove all files and directories at the given path.

        Parameters
        ----------
        path : str
            The path to remove.

        Returns
        -------
        coroutine
            An awaitable that completes when the removal is finished.
        """
    def rename(
        self,
        /,
        source: str | PathLike[str],
        target: str | PathLike[str],
        *,
        if_not_exists: bool | None = None,
    ) -> collections.abc.Awaitable[None]:
        """
        Rename (move) a file from one path to another.

        Parameters
        ----------
        source : str
            The path to the source file.
        target : str
            The path to the target file.
        if_not_exists : bool, optional
            If True, require `rename_with_if_not_exists` and raise `Unsupported`
            if the service lacks it. Raise `ConditionNotMatch` if the target
            already exists, leaving both files unchanged. Defaults to False,
            which allows overwriting.

        Returns
        -------
        coroutine
            An awaitable that completes when the rename is finished.
        """
    def restore(
        self,
        /,
        path: str | PathLike[str],
        *,
        version: str | None = None,
        if_not_exists: bool | None = None,
    ) -> collections.abc.Awaitable[None]:
        """
        Restore a file from its latest deleted state, or restore a version.

        Restoring a path that is already live succeeds. Without a live file or
        a recoverable deleted state, `restore()` raises `NotFound`.

        Parameters
        ----------
        path : str
            The path to the file.
        version : str, optional
            The version to restore as the current version. Requires
            `restore_with_version`.
        if_not_exists : bool, optional
            If True, restore only when no file exists at `path`. Requires
            `version` and `restore_with_if_not_exists`.

        Raises
        ------
        ConfigInvalid
            If `if_not_exists` is set without `version`.
        ConditionNotMatch
            If `if_not_exists` is True and a file exists at `path`.
        NotFound
            If neither a live file nor a recoverable deleted state exists.
        Unsupported
            If the service does not support restore, `version`, or
            `if_not_exists`.

        Returns
        -------
        coroutine
            An awaitable that completes when the file is restored.
        """
    def scan(
        self,
        /,
        path: str | PathLike[str],
        *,
        limit: SupportsIndex | None = None,
        start_after: str | None = None,
        versions: bool | None = None,
        deleted: bool | None = None,
    ) -> collections.abc.Awaitable[collections.abc.AsyncIterable[Entry]]:
        """
        Recursively list entries in the given directory.

        Notes
        -----
        This method is deprecated. Use `list()` with `recursive=True` instead.

        Parameters
        ----------
        path : str
            The path to the directory.
        limit : int, optional
            The maximum number of entries the service returns per request, as
            a hint. It does not cap the total: iteration continues across
            pages until every entry is returned. Some services, such as fs
            and memory, ignore it.
        start_after : str, optional
            The entry to start after.
        versions : bool, optional
            Whether to list versions.
        deleted : bool, optional
            Whether to list deleted entries.

        Returns
        -------
        coroutine
            An awaitable that returns an async iterator over the entries.
        """
    def stat(
        self,
        /,
        path: str | PathLike[str],
        *,
        version: str | None = None,
        if_match: str | None = None,
        if_none_match: str | None = None,
        if_version_match: str | None = None,
        if_version_not_match: str | None = None,
        if_modified_since: datetime | None = None,
        if_unmodified_since: datetime | None = None,
        content_type: str | None = None,
        cache_control: str | None = None,
        content_disposition: str | None = None,
        checksum: bool = False,
    ) -> collections.abc.Awaitable[Metadata]:
        """
        Get the metadata of a file at the given path.

        Parameters
        ----------
        path : str
            The path to the file.
        version : str, optional
            The version of the file.
        if_match : str, optional
            The ETag of the file.
        if_none_match : str, optional
            The ETag of the file.
        if_version_match : str, optional
            Stat only when the file has this exact version.
        if_version_not_match : str, optional
            Stat only when the file does not have this version.
        if_modified_since : datetime, optional
            The last modified time of the file.
        if_unmodified_since : datetime, optional
            The last modified time of the file.
        content_type : str, optional
            The content type of the file.
        cache_control : str, optional
            The cache control of the file.
        content_disposition : str, optional
            The content disposition of the file.
        checksum : bool, optional
            Request the service's full-object checksum when available.
            Defaults to False. See `Metadata.checksum` for the returned value.

        Returns
        -------
        coroutine
            An awaitable that returns the metadata of the file.
        """
    def to_operator(self, /) -> Operator:
        """
        Create a new blocking `Operator` from this async operator.

        Returns
        -------
        Operator
            The blocking operator.
        """
    def write(
        self,
        /,
        path: str | PathLike[str],
        bs: bytes,
        *,
        append: bool | None = None,
        chunk: SupportsIndex | None = None,
        concurrent: SupportsIndex | None = None,
        cache_control: str | None = None,
        content_type: str | None = None,
        content_disposition: str | None = None,
        content_encoding: str | None = None,
        content_language: str | None = None,
        if_match: str | None = None,
        if_none_match: str | None = None,
        if_version_match: str | None = None,
        if_version_not_match: str | None = None,
        if_not_exists: bool | None = None,
        if_not_changed: Metadata | None = None,
        user_metadata: dict[str, str] | None = None,
        expires: timedelta | None = None,
        checksum: WriteChecksum | None = None,
    ) -> collections.abc.Awaitable[None]:
        """
        Write bytes to a file at the given path.

        This function will create a file if it does not exist, and will
        overwrite its contents if it does.

        Parameters
        ----------
        path : str
            The path to the file.
        bs : bytes
            The contents to write to the file.
        append : bool, optional
            Whether to append to the file instead of overwriting it.
        chunk : int, optional
            The chunk size to use when writing the file.
        concurrent : int, optional
            The number of writes to run concurrently. Without `chunk`, `write()`
            passes its bytes to the service writer as one write, which only a
            service that splits it internally can write concurrently.
        cache_control : str, optional
            The cache control header to set on the file.
        content_type : str, optional
            The content type header to set on the file.
        content_disposition : str, optional
            The content disposition header to set on the file.
        content_encoding : str, optional
            The content encoding header to set on the file.
        content_language : str, optional
            The content language to set on the file, such as `fr-CA, en`.
        if_match : str, optional
            The ETag to match when writing the file.
        if_none_match : str, optional
            The ETag to not match when writing the file.
        if_version_match : str, optional
            The version to match when writing the file.
        if_version_not_match : str, optional
            The version to not match when writing the file.
        if_not_exists : bool, optional
            Whether to fail if the file already exists.
        if_not_changed : Metadata, optional
            Write only when the file still has the version or ETag that this
            `Metadata` from `stat()` or `list()` recorded.
        user_metadata : dict, optional
            The user metadata to set on the file.
            Supplying a dictionary, including an empty one, requires
            `op.capability().write_with_user_metadata`.
        expires : datetime.timedelta, optional
            How long the file lives after the write commits. It overrides the
            service's default TTL.
        checksum : WriteChecksum | None, optional
            The checksum verification for this write: `"any"`, a
            `ChecksumAlgorithm` name, or an `(algorithm, digest)` tuple with the
            raw digest bytes. See `WriteChecksum` for each form. Omit it or pass
            `None` to use the service default.

        Raises
        ------
        TypeError
            If `checksum` is neither a str nor an `(algorithm, digest)` tuple.
        ValueError
            If `checksum` names an unknown algorithm, or if `expires` is negative.
        ConfigInvalid
            If `expires` is zero or too large for the service, if
            `if_not_changed` holds neither a version nor a non-weak ETag, or if
            the `checksum` digest has the wrong length for its algorithm.
        ConditionNotMatch
            If `if_match`, `if_none_match`, `if_version_match`,
            `if_version_not_match`, `if_not_exists`, or `if_not_changed` fails.
        Unsupported
            If the service does not support `append`, `expires`, `user_metadata`,
            a requested condition, or the requested checksum. Append writes
            cannot request an algorithm name or a tuple.
        ChecksumMismatch
            If the checksum fails verification.

        Returns
        -------
        coroutine
            An awaitable that completes when the write is finished.
        """

@final
class Operator:
    """
    The blocking equivalent of `AsyncOperator`.

    `Operator` is the entry point for all blocking APIs.

    See Also
    --------
    AsyncOperator
    """

    def __new__(
        cls, /, scheme: str | Scheme, **kwargs: str | PathLike[str]
    ) -> Operator:
        """
        Create a new blocking `Operator`.

        Parameters
        ----------
        scheme : str | Scheme
            The scheme of the service.
        **kwargs : dict
            The options for the service. Path-like values are converted to strings.

        Returns
        -------
        Operator
            The new operator.
        """
    def __reduce__(self, /) -> Any: ...
    def capability(self, /) -> Capability:
        """
        Get all capabilities of this operator.

        Returns
        -------
        Capability
            The capability of the operator.
        """
    def check(self, /) -> None:
        """
        Check if the operator is able to work correctly.

        Raises
        ------
        Exception
            If the operator is not able to work correctly.
        """
    def compose(
        self,
        /,
        sources: collections.abc.Iterable[str | PathLike[str] | ComposeSource],
        target: str | PathLike[str],
        *,
        cache_control: str | None = None,
        content_type: str | None = None,
        content_disposition: str | None = None,
        content_encoding: str | None = None,
        user_metadata: dict[str, str] | None = None,
        if_match: str | None = None,
        if_none_match: str | None = None,
        if_version_match: str | None = None,
        if_version_not_match: str | None = None,
        if_not_exists: bool | None = None,
        if_not_changed: Metadata | None = None,
        concurrent: SupportsIndex | None = None,
    ) -> Metadata:
        """
        Compose complete source objects into `target` in iteration order.

        `sources` must not be empty, and `target` must not be one of the
        sources. Composition preserves every source object. It does not read
        source bytes through the client when the service supports native
        composition.

        Notes
        -----
        This method collects `sources` and converts each source before
        composition starts. A single path or `ComposeSource` is not accepted.

        Parameters
        ----------
        sources : Iterable[str | PathLike[str] | ComposeSource]
            The source objects, in order. A `ComposeSource` dict holds a
            `path` and the options of that source, such as
            `{"path": path, "version": version}`, and raises `TypeError` for
            an unknown key.
        target : str
            The path of the composed object.
        cache_control : str, optional
            The Cache-Control metadata of the target.
        content_type : str, optional
            The Content-Type metadata of the target.
        content_disposition : str, optional
            The Content-Disposition metadata of the target.
        content_encoding : str, optional
            The Content-Encoding metadata of the target.
        user_metadata : dict, optional
            The user metadata of the target.
        if_match : str, optional
            Compose only when the target has this ETag.
        if_none_match : str, optional
            Compose only when the target does not have this ETag.
        if_version_match : str, optional
            Compose only when the target has this version.
        if_version_not_match : str, optional
            Compose only when the target does not have this version.
        if_not_exists : bool, optional
            Compose only when no target exists.
        if_not_changed : Metadata, optional
            Compose only when the target still has the version or ETag that
            this `Metadata` from `stat()` or `list()` recorded.
        concurrent : int, optional
            The maximum number of backend composition tasks. Defaults to 1.

        Returns
        -------
        Metadata
            The metadata of the composed object.

        Raises
        ------
        Unsupported
            If the service does not support compose or an option that is set.
        ConfigInvalid
            If `sources` is empty, or if an `if_not_changed` has neither a
            version nor a non-weak ETag.
        ConditionNotMatch
            If a target condition is false, or if an `if_not_changed`
            conflicts with an explicit condition.
        IsSameFile
            If `target` is one of the sources.
        IsADirectory
            If `target` or a source is a directory path.

        Examples
        --------
        The examples keep scratch objects under a unique prefix. In `finally`,
        they delete the listed version of each scratch object, so neither a
        failure nor a versioned bucket leaves scratch data behind.

        Upload parts in parallel, then compose them into one object:

        .. code-block:: python

            from concurrent.futures import ThreadPoolExecutor
            from uuid import uuid4

            scratch = f"upload/{uuid4()}/"
            parts = [f"{scratch}{i:05}" for i in range(len(chunks))]
            try:
                with ThreadPoolExecutor() as pool:
                    list(pool.map(op.write, parts, chunks))
                op.compose(parts, "data.bin")
            finally:
                listed = [
                    e for e in op.list(scratch) if e.metadata.is_file
                ]
                op.delete_many(
                    [
                        (e.path, {"version": e.metadata.version})
                        for e in listed
                    ]
                )

        Compact small objects. `if_not_changed` composes the version that
        `list()` returned, and `version` deletes only that version, so a newer
        write to a source survives:

        .. code-block:: python

            entries = [
                e for e in op.list("logs/day/") if e.metadata.is_file
            ]
            op.compose(
                [
                    {"path": e.path, "if_not_changed": e.metadata}
                    for e in entries
                ],
                "logs/day.log",
            )
            op.delete_many(
                [
                    (e.path, {"version": e.metadata.version})
                    for e in entries
                ]
            )

        Append to an object. `target` cannot be a source, so compose a copy of
        the current version with the new bytes. `if_version_match` raises
        `ConditionNotMatch` if another writer changed the object first. It
        needs a version, because `None` composes without a condition:

        .. code-block:: python

            from uuid import uuid4

            version = op.stat("log").version
            if version is None:
                raise ValueError(
                    "append needs a service that reports versions"
                )
            scratch = f"tmp/{uuid4()}/"
            try:
                op.write(f"{scratch}tail", chunk)
                op.copy("log", f"{scratch}head", source_version=version)
                sources = [f"{scratch}head", f"{scratch}tail"]
                version = op.compose(
                    sources, "log", if_version_match=version
                ).version
            finally:
                listed = [
                    e for e in op.list(scratch) if e.metadata.is_file
                ]
                op.delete_many(
                    [
                        (e.path, {"version": e.metadata.version})
                        for e in listed
                    ]
                )
        """
    def copy(
        self,
        /,
        source: str | PathLike[str],
        target: str | PathLike[str],
        *,
        if_not_exists: bool | None = None,
        if_match: str | None = None,
        if_none_match: str | None = None,
        if_version_match: str | None = None,
        if_version_not_match: str | None = None,
        if_not_changed: Metadata | None = None,
        source_version: str | None = None,
        replace_metadata: bool | None = None,
        user_metadata: dict[str, str] | None = None,
        content_type: str | None = None,
        content_language: str | None = None,
        content_disposition: str | None = None,
        content_encoding: str | None = None,
        cache_control: str | None = None,
        source_content_length_hint: SupportsIndex | None = None,
        concurrent: SupportsIndex | None = None,
        chunk: SupportsIndex | None = None,
    ) -> None:
        """
        Copy a file from one path to another.

        Parameters
        ----------
        source : str
            The path to the source file.
        target : str
            The path to the target file.
        if_not_exists : bool, optional
            If True, require `copy_with_if_not_exists` and raise `Unsupported`
            if the service lacks it. Raise `ConditionNotMatch` if the target
            already exists. Defaults to False, which allows overwriting.
        if_match : str, optional
            Copy only when the target has this ETag.
        if_none_match : str, optional
            Copy only when the target does not have this ETag.
        if_version_match : str, optional
            Copy only when the target has this version.
        if_version_not_match : str, optional
            Copy only when the target does not have this version.
        if_not_changed : Metadata, optional
            Copy only when the target still has the version or ETag that this
            `Metadata` from `stat()` or `list()` recorded.
        source_version : str, optional
            The version of the source file to copy.
        replace_metadata : bool, optional
            Replace the target's metadata set and allow same-path copy. Defaults
            to False. Set True to supply metadata options or to clear all copied
            metadata. Requires `copy_with_replace_metadata`.
        user_metadata : dict, optional
            The complete user metadata of the target. Requires
            `replace_metadata` and `copy_with_user_metadata`.
        content_type : str, optional
            The requested Content-Type when replacing metadata (best effort).
        content_language : str, optional
            The requested Content-Language when replacing metadata (best effort).
        content_disposition : str, optional
            The requested Content-Disposition when replacing metadata (best effort).
        content_encoding : str, optional
            The requested Content-Encoding when replacing metadata (best effort).
            Copy does not re-encode the bytes.
        cache_control : str, optional
            The requested Cache-Control when replacing metadata (best effort).
        source_content_length_hint : int, optional
            The known size of the source file. Set it only when the source
            cannot change, for example with `source_version`.
        concurrent : int, optional
            The number of copy steps to run concurrently, where supported.
        chunk : int, optional
            The size of each copy step, where the service copies in steps.
        """
    def create_dir(self, /, path: str | PathLike[str]) -> None:
        """
        Create a directory at the given path.

        Notes
        -----
        To indicate that a path is a directory, it must end with a `/`.
        This operation is always recursive, like `mkdir -p`.

        Parameters
        ----------
        path : str
            The path to the directory.
        """
    def delete(
        self,
        /,
        path: str | PathLike[str],
        *,
        version: str | None = None,
        recursive: bool | None = None,
        if_match: str | None = None,
        if_none_match: str | None = None,
        if_version_match: str | None = None,
        if_version_not_match: str | None = None,
        if_not_changed: Metadata | None = None,
    ) -> None:
        """
        Delete a file at the given path.

        Notes
        -----
        Deleting a path that does not exist succeeds only when the supplied
        options are valid and supported and all supplied conditions hold.

        Parameters
        ----------
        path : str
            The path to the file.
        version : str, optional
            The version of the file to delete. Only supported on version-aware backends.
        recursive : bool, optional
            If True, delete the path recursively.
            Only supported on backends that support recursive delete.
        if_match : str, optional
            If set, only delete when the existing object's ETag matches.
        if_none_match : str, optional
            If set, only delete when the existing object's ETag does not match.
        if_version_match : str, optional
            If set, only delete when the existing object has this version.
        if_version_not_match : str, optional
            If set, only delete when the existing object does not have this
            version.
        if_not_changed : Metadata, optional
            If set, only delete when the object still has the version or ETag
            that this `Metadata` from `stat()` or `list()` recorded.
        """
    def delete_many(
        self,
        /,
        paths: collections.abc.Iterable[DeleteEntry],
        *,
        concurrent: SupportsIndex | None = None,
    ) -> None:
        """
        Delete a collection of paths, each with its own or default options.

        Notes
        -----
        This method collects the iterable and converts its Python path objects
        before deletion starts, using memory proportional to the number of paths.
        Empty collections do nothing. Paths that do not exist are ignored.
        Storage or path-validation errors can leave some paths deleted; this
        operation is not atomic and does not guarantee a single remote request.
        Use `remove_all` to recursively delete a path prefix.

        Parameters
        ----------
        paths : Iterable[DeleteEntry]
            The paths to delete. A `(path, options)` pair deletes `path` with
            the `delete()` keyword arguments in `options`, such as
            `{"if_not_changed": metadata}`, and raises `TypeError` for an
            unknown key. A single path is not accepted.
        concurrent : int, optional
            The maximum number of backend delete tasks in flight. Each task
            deletes one path, or one batch where the service deletes in
            batches. Defaults to one task at a time.
        """
    def exists(self, /, path: str | PathLike[str]) -> bool:
        """
        Check if a path exists.

        Parameters
        ----------
        path : str
            The path to check.

        Returns
        -------
        bool
            True if the path exists, False otherwise.
        """
    @classmethod
    def from_config(
        cls,
        /,
        config: ServiceConfig,
        *,
        context: ContextConfig | None = None,
        layers: collections.abc.Sequence[LayerConfig] | None = None,
    ) -> Operator:
        """
        Create a new blocking `Operator` from typed configuration.

        A static type checker validates the service scheme and the options for
        the service, context, and layers. The binding converts non-string values
        such as booleans, integers, finite floats, durations, paths, and flat
        lists or tuples to the strings the registry consumes. For a service
        option that takes a map, such as ``S3Config.assume_role_session_tags``,
        a ``dict`` with ``str`` keys and values becomes a JSON object string.
        A ``dict`` for any other option, and values such as bytes, other
        mappings, and nested sequences, raise ``Unsupported``.

        Construction options are stored when pickling the operator and may
        include credentials. Pickle and copy restore these options before
        replaying layers added via ``.layer()`` in order.

        Parameters
        ----------
        config : ServiceConfig
            A service configuration such as ``opendal.config.S3Config``.
        context : ContextConfig | None
            Optional per-operator runtime settings, such as an HTTP proxy.
        layers : Sequence[LayerConfig] | None
            Optional declarative layers, applied in sequence order.

        Returns
        -------
        Operator
            The new operator.

        Examples
        --------
        .. code-block:: python

            import opendal
            from opendal.config import S3Config

            op = opendal.Operator.from_config(
                S3Config(scheme="s3", bucket="my-bucket")
            )
        """
    @classmethod
    def from_uri(cls, /, uri: str, **kwargs: str) -> Operator:
        """
        Create a new blocking `Operator` from a URI string.

        The URI encodes the scheme and configuration in a single string, e.g.
        ``memory://`` or ``s3://bucket/path?region=us-east-1``. The scheme must
        belong to a service enabled in this build. Encode service options as
        query parameters; use ``urllib.parse.urlencode`` when building the URI
        dynamically.

        Parameters
        ----------
        uri : str
            The URI of the service, including any options as query parameters.
        **kwargs : dict
            Overrides for URI options. Prefer the URI query string.

        Returns
        -------
        Operator
            The new operator.

        Examples
        --------
        .. code-block:: python

            from urllib.parse import urlencode
            import opendal

            op = opendal.Operator.from_uri("memory://")
            query = urlencode({"region": "us-east-1"})
            op = opendal.Operator.from_uri(f"s3://bucket/path?{query}")
        """
    def hints(self, /) -> Hints:
        """Get the storage properties of the composed operator."""
    def layer(self, /, layer: Layer) -> Operator:
        """
        Add a new layer to this operator.

        Pickle and copy preserve the order of all layers, including repeats.
        A shallow copy shares dynamic concurrency limits with the original.
        Operators pickled or deep-copied together share fresh limits if they
        shared them before. Spawned workers have separate counters.

        Parameters
        ----------
        layer : Layer
            The layer to add.

        Returns
        -------
        Operator
            A new operator with the layer added.
        """
    def list(
        self,
        /,
        path: str | PathLike[str],
        *,
        limit: SupportsIndex | None = None,
        start_after: str | None = None,
        recursive: bool | None = None,
        versions: bool | None = None,
        deleted: bool | None = None,
        glob: str | None = None,
    ) -> collections.abc.Iterable[Entry]:
        """
        List entries in the given directory.

        Parameters
        ----------
        path : str
            The path to the directory.
        limit : int, optional
            The maximum number of entries the service returns per request, as
            a hint. It does not cap the total: iteration continues across
            pages until every entry is returned. Some services, such as fs
            and memory, ignore it.
        start_after : str, optional
            The entry to start after.
        recursive : bool, optional
            Whether to list recursively.
        versions : bool, optional
            Whether to list versions.
        deleted : bool, optional
            Whether to list deleted entries.
        glob : str, optional
            Filter entries with a case-sensitive Unix shell style glob pattern.
            `opendal.options.ListKwargs` describes the pattern syntax.

        Returns
        -------
        BlockingLister
            An iterator over the entries in the directory.
        """
    def open(
        self,
        /,
        path: str | PathLike[str],
        mode: str,
        *,
        abort_on_error: bool = False,
        **kwargs: Unpack[OpenKwargs],
    ) -> File:
        """
        Open a file-like object for the given path.

        The returned file is a context manager and reads or writes bytes.
        Use `read()` to supply response header overrides when reading.

        Parameters
        ----------
        path : str
            The path to the file.
        mode : str
            `"r"` to read, `"w"` to write (overwrite by default), `"a"` to append,
            or `"x"` to create a new file. An optional `"b"` can appear before or
            after the letter. All supported modes are binary; text modes such as
            `"rt"` raise `ValueError`. Wrap the returned file with
            `io.TextIOWrapper` to read or write text.
        abort_on_error : bool, optional
            In write, append, or create mode, an exception escaping the `with`
            block closes the handle and discards pending buffers. Set `True`
            to also ask the service to abort the write.
            Unsupported cleanup is ignored. Other cleanup errors add a note to
            the original exception. Already visible data may remain. Normal exit
            commits an unfinished write. Call `close()` to commit or `abort()`
            to request cleanup explicitly.
        **kwargs
            Additional options for the underlying reader or writer. In write and
            create modes, `checksum` takes a `WriteChecksum`: `"any"`, a
            `ChecksumAlgorithm` name, or an `(algorithm, digest)` tuple with the
            raw digest bytes. Omit `checksum` or pass `None` to use the service
            default.

        Raises
        ------
        TypeError
            If `**kwargs` contains an unknown keyword argument, an option with a
            non-`None` value that does not apply to `mode` or, like `limit`, to
            `open()`, or a value that the option cannot take, such as a negative
            `chunk` or `expires`.
        ValueError
            If the mode is invalid or unsupported, including text (`"t"`) and
            update (`"+"`) modes, or if the mode conflicts with `append` or
            `if_not_exists` in `**kwargs`, or if `checksum` names an unknown
            algorithm.
        ConfigInvalid
            If the `checksum` digest has the wrong length for its algorithm.
        ConditionNotMatch
            If create mode (`"x"`) targets an existing file, or another write
            condition fails. The failure can surface from `write()`, `flush()`,
            or `close()`.
        Unsupported
            If the service does not support the requested read or write options,
            including the requested checksum. Append writes cannot request an
            algorithm name or a tuple.
        ChecksumMismatch
            If the checksum fails verification. The failure can surface from
            `write()`, `flush()`, or `close()`.
        OSError
            In read mode, if reading fails, for example because the file is
            missing or a condition fails. The failure surfaces from the file's
            read methods, or from `seek()` when seeking from the end needs the
            file size. With a positive `chunk`, no `size`, and no
            `content_length_hint`, `open()` stats the file first and raises such
            errors as `opendal.exceptions` classes itself.
            In write, append, or create mode, if writing fails other than by a
            failed condition. The failure surfaces from the file's `write()` or
            `flush()`, while `close()` raises such errors as `opendal.exceptions`
            classes.

        Returns
        -------
        File
            A file-like object.
        """
    def presign_delete(
        self,
        /,
        path: str | PathLike[str],
        expire_second: SupportsIndex,
        *,
        version: str | None = None,
    ) -> PresignedRequest:
        """
        Create a presigned request for a delete operation.

        Parameters
        ----------
        path
            The path of the object to delete.
        expire_second
            The number of seconds until the presigned URL expires.
        version
            The version of the file to delete.

        Returns
        -------
        PresignedRequest
            The presigned request.
        """
    def presign_read(
        self,
        /,
        path: str | PathLike[str],
        expire_second: SupportsIndex,
        *,
        version: str | None = None,
        if_match: str | None = None,
        if_none_match: str | None = None,
        if_modified_since: datetime | None = None,
        if_unmodified_since: datetime | None = None,
        content_type: str | None = None,
        cache_control: str | None = None,
        content_disposition: str | None = None,
        offset: SupportsIndex | None = None,
        size: SupportsIndex | None = None,
        if_version_match: str | None = None,
    ) -> PresignedRequest:
        """
        Create a presigned request for a read operation.

        Parameters
        ----------
        path
            The path of the object to read.
        expire_second
            The number of seconds until the presigned URL expires.
        version
            The version of the file.
        if_match
            The ETag to match.
        if_none_match
            The ETag to not match.
        if_modified_since
            Only return if modified since this time.
        if_unmodified_since
            Only return if unmodified since this time.
        content_type
            Override the content type in the presigned response.
        cache_control
            Override the cache control in the presigned response.
        content_disposition
            Override the content disposition in the presigned response.
        offset
            The starting byte offset, defaulting to zero.
        size
            The number of bytes to request. Omit it to read through the end.
        if_version_match
            Read only when the object matches this version. Use `version` to
            select the version to read.

        Returns
        -------
        PresignedRequest
            The presigned request. Send its returned headers, including Range
            for a partial read.

        Raises
        ------
        RangeNotSatisfied
            If the size is zero or the end offset exceeds the unsigned 64-bit limit.
        Unsupported
            If the service does not support the requested condition.
        """
    def presign_stat(
        self,
        /,
        path: str | PathLike[str],
        expire_second: SupportsIndex,
        *,
        version: str | None = None,
        if_match: str | None = None,
        if_none_match: str | None = None,
        if_modified_since: datetime | None = None,
        if_unmodified_since: datetime | None = None,
        content_type: str | None = None,
        cache_control: str | None = None,
        content_disposition: str | None = None,
    ) -> PresignedRequest:
        """
        Create a presigned request for a stat operation.

        Parameters
        ----------
        path
            The path of the object to stat.
        expire_second
            The number of seconds until the presigned URL expires.
        version
            The version of the file.
        if_match
            The ETag to match.
        if_none_match
            The ETag to not match.
        if_modified_since
            Only return if modified since this time.
        if_unmodified_since
            Only return if unmodified since this time.
        content_type
            Override the content type in the presigned response.
        cache_control
            Override the cache control in the presigned response.
        content_disposition
            Override the content disposition in the presigned response.

        Returns
        -------
        PresignedRequest
            The presigned request.
        """
    def presign_write(
        self,
        /,
        path: str | PathLike[str],
        expire_second: SupportsIndex,
        *,
        content_type: str | None = None,
        content_disposition: str | None = None,
        content_encoding: str | None = None,
        cache_control: str | None = None,
        if_match: str | None = None,
        if_none_match: str | None = None,
        if_not_exists: bool | None = None,
        user_metadata: dict[str, str] | None = None,
        content_language: str | None = None,
        if_version_match: str | None = None,
        if_not_changed: Metadata | None = None,
        checksum: tuple[ChecksumAlgorithm, bytes] | None = None,
    ) -> PresignedRequest:
        """
        Create a presigned request for a write operation.

        Parameters
        ----------
        path
            The path of the object to write to.
        expire_second
            The number of seconds until the presigned URL expires.
        content_type
            The content type header to set on the file.
        content_disposition
            The content disposition header to set on the file.
        content_encoding
            The content encoding header to set on the file.
        cache_control
            The cache control header to set on the file.
        if_match
            The ETag to match when writing the file.
        if_none_match
            The ETag to not match when writing the file.
        if_not_exists
            Whether to fail if the file already exists.
        user_metadata
            The user metadata to set on the file.
        content_language
            The content language to set on the file when supported by the service.
        if_version_match
            Write only when the current object matches this version.
        if_not_changed
            Write only when the current object matches the identity in this
            metadata. Prefer a supported version match, otherwise use a strong ETag.
        checksum
            A precomputed `(algorithm, digest)` tuple with the raw digest bytes.
            The service verifies the checksum when the client sends the upload.

        Returns
        -------
        PresignedRequest
            The presigned request. Send its returned headers with the upload.

        Raises
        ------
        ConfigInvalid
            If the checksum digest has the wrong length or the metadata lacks
            a version and a strong ETag.
        ConditionNotMatch
            If the metadata identity conflicts with an explicit condition.
        Unsupported
            If the service cannot enforce the requested condition or checksum
            on a presigned upload. Providing a checksum name without its digest
            also raises this error.
        """
    def read(
        self,
        /,
        path: str | PathLike[str],
        *,
        version: str | None = None,
        concurrent: SupportsIndex | None = None,
        chunk: SupportsIndex | None = None,
        offset: SupportsIndex | None = None,
        prefetch: SupportsIndex | None = None,
        size: SupportsIndex | None = None,
        limit: SupportsIndex | None = None,
        if_match: str | None = None,
        if_none_match: str | None = None,
        if_version_match: str | None = None,
        if_version_not_match: str | None = None,
        if_modified_since: datetime | None = None,
        if_unmodified_since: datetime | None = None,
        content_length_hint: SupportsIndex | None = None,
        content_type: str | None = None,
        cache_control: str | None = None,
        content_disposition: str | None = None,
    ) -> bytes:
        """
        Read all or a selected range of bytes from a file.

        A positive `prefetch` cannot be combined with `limit`, `content_type`,
        `cache_control`, or `content_disposition`. Combining them raises
        `ValueError`.

        Parameters
        ----------
        path : str
            The path to the file.
        version : str, optional
            The version of the file.
        concurrent : int, optional
            The number of chunks to read concurrently. Has no effect without
            `chunk`.
        chunk : int, optional
            The size of each chunk.
        offset : int, optional
            The byte offset to start reading from. Defaults to the start of
            the file.
        prefetch : int, optional
            The number of completed chunks that stop counting against
            `concurrent` while they wait to be consumed, in a read with `chunk`
            and a `concurrent` above one.
        size : int, optional
            The number of bytes to read from `offset`. Defaults to the rest of
            the file.
        limit : int, optional
            The maximum number of bytes to return from `offset`. The read accepts
            the end of the file before `limit` bytes. Raises `ConfigInvalid` with
            a positive `chunk` or a `concurrent` above one.
        if_match : str, optional
            The ETag of the file.
        if_none_match : str, optional
            The ETag of the file.
        if_version_match : str, optional
            Read only when the file has this exact version.
        if_version_not_match : str, optional
            Read only when the file does not have this version.
        if_modified_since : datetime, optional
            The last modified time of the file.
        if_unmodified_since : datetime, optional
            The last modified time of the file.
        content_length_hint : int, optional
            The known size of the file. A read with `chunk` and no `size` uses it
            instead of first stating the file, so a hint below the real size
            returns fewer bytes.
        content_type : str, optional
            The Content-Type response header override, where supported.
        cache_control : str, optional
            The Cache-Control response header override, where supported.
        content_disposition : str, optional
            The Content-Disposition response header override, where supported.

        Returns
        -------
        bytes
            The contents of the file as bytes.
        """
    def remove_all(self, /, path: str | PathLike[str]) -> None:
        """
        Recursively remove all files and directories at the given path.

        Parameters
        ----------
        path : str
            The path to remove.
        """
    def rename(
        self,
        /,
        source: str | PathLike[str],
        target: str | PathLike[str],
        *,
        if_not_exists: bool | None = None,
    ) -> None:
        """
        Rename (move) a file from one path to another.

        Parameters
        ----------
        source : str
            The path to the source file.
        target : str
            The path to the target file.
        if_not_exists : bool, optional
            If True, require `rename_with_if_not_exists` and raise `Unsupported`
            if the service lacks it. Raise `ConditionNotMatch` if the target
            already exists, leaving both files unchanged. Defaults to False,
            which allows overwriting.
        """
    def restore(
        self,
        /,
        path: str | PathLike[str],
        *,
        version: str | None = None,
        if_not_exists: bool | None = None,
    ) -> None:
        """
        Restore a file from its latest deleted state, or restore a version.

        Restoring a path that is already live succeeds. Without a live file or
        a recoverable deleted state, `restore()` raises `NotFound`.

        Parameters
        ----------
        path : str
            The path to the file.
        version : str, optional
            The version to restore as the current version. Requires
            `restore_with_version`.
        if_not_exists : bool, optional
            If True, restore only when no file exists at `path`. Requires
            `version` and `restore_with_if_not_exists`.

        Raises
        ------
        ConfigInvalid
            If `if_not_exists` is set without `version`.
        ConditionNotMatch
            If `if_not_exists` is True and a file exists at `path`.
        NotFound
            If neither a live file nor a recoverable deleted state exists.
        Unsupported
            If the service does not support restore, `version`, or
            `if_not_exists`.
        """
    def scan(
        self,
        /,
        path: str | PathLike[str],
        *,
        limit: SupportsIndex | None = None,
        start_after: str | None = None,
        versions: bool | None = None,
        deleted: bool | None = None,
    ) -> collections.abc.Iterable[Entry]:
        """
        Recursively list entries in the given directory.

        Notes
        -----
        This method is deprecated. Use `list()` with `recursive=True` instead.

        Parameters
        ----------
        path : str
            The path to the directory.
        limit : int, optional
            The maximum number of entries the service returns per request, as
            a hint. It does not cap the total: iteration continues across
            pages until every entry is returned. Some services, such as fs
            and memory, ignore it.
        start_after : str, optional
            The entry to start after.
        versions : bool, optional
            Whether to list versions.
        deleted : bool, optional
            Whether to list deleted entries.

        Returns
        -------
        BlockingLister
            An iterator over the entries in the directory.
        """
    def stat(
        self,
        /,
        path: str | PathLike[str],
        *,
        version: str | None = None,
        if_match: str | None = None,
        if_none_match: str | None = None,
        if_version_match: str | None = None,
        if_version_not_match: str | None = None,
        if_modified_since: datetime | None = None,
        if_unmodified_since: datetime | None = None,
        content_type: str | None = None,
        cache_control: str | None = None,
        content_disposition: str | None = None,
        checksum: bool = False,
    ) -> Metadata:
        """
        Get the metadata of a file at the given path.

        Parameters
        ----------
        path : str
            The path to the file.
        version : str, optional
            The version of the file.
        if_match : str, optional
            The ETag of the file.
        if_none_match : str, optional
            The ETag of the file.
        if_version_match : str, optional
            Stat only when the file has this exact version.
        if_version_not_match : str, optional
            Stat only when the file does not have this version.
        if_modified_since : datetime, optional
            The last modified time of the file.
        if_unmodified_since : datetime, optional
            The last modified time of the file.
        content_type : str, optional
            The content type of the file.
        cache_control : str, optional
            The cache control of the file.
        content_disposition : str, optional
            The content disposition of the file.
        checksum : bool, optional
            Request the service's full-object checksum when available.
            Defaults to False. See `Metadata.checksum` for the returned value.

        Returns
        -------
        Metadata
            The metadata of the file.
        """
    def to_async_operator(self, /) -> AsyncOperator:
        """
        Create a new `AsyncOperator` from this blocking operator.

        Returns
        -------
        AsyncOperator
            The async operator.
        """
    def write(
        self,
        /,
        path: str | PathLike[str],
        bs: bytes,
        *,
        append: bool | None = None,
        chunk: SupportsIndex | None = None,
        concurrent: SupportsIndex | None = None,
        cache_control: str | None = None,
        content_type: str | None = None,
        content_disposition: str | None = None,
        content_encoding: str | None = None,
        content_language: str | None = None,
        if_match: str | None = None,
        if_none_match: str | None = None,
        if_version_match: str | None = None,
        if_version_not_match: str | None = None,
        if_not_exists: bool | None = None,
        if_not_changed: Metadata | None = None,
        user_metadata: dict[str, str] | None = None,
        expires: timedelta | None = None,
        checksum: WriteChecksum | None = None,
    ) -> None:
        """
        Write bytes to a file at the given path.

        This function will create a file if it does not exist, and will
        overwrite its contents if it does.

        Parameters
        ----------
        path : str
            The path to the file.
        bs : bytes
            The contents to write to the file.
        append : bool, optional
            Whether to append to the file instead of overwriting it.
        chunk : int, optional
            The chunk size to use when writing the file.
        concurrent : int, optional
            The number of writes to run concurrently. Without `chunk`, `write()`
            passes its bytes to the service writer as one write, which only a
            service that splits it internally can write concurrently.
        cache_control : str, optional
            The cache control header to set on the file.
        content_type : str, optional
            The content type header to set on the file.
        content_disposition : str, optional
            The content disposition header to set on the file.
        content_encoding : str, optional
            The content encoding header to set on the file.
        content_language : str, optional
            The content language to set on the file, such as `fr-CA, en`.
        if_match : str, optional
            The ETag to match when writing the file.
        if_none_match : str, optional
            The ETag to not match when writing the file.
        if_version_match : str, optional
            The version to match when writing the file.
        if_version_not_match : str, optional
            The version to not match when writing the file.
        if_not_exists : bool, optional
            Whether to fail if the file already exists.
        if_not_changed : Metadata, optional
            Write only when the file still has the version or ETag that this
            `Metadata` from `stat()` or `list()` recorded.
        user_metadata : dict, optional
            The user metadata to set on the file.
            Supplying a dictionary, including an empty one, requires
            `op.capability().write_with_user_metadata`.
        expires : datetime.timedelta, optional
            How long the file lives after the write commits. It overrides the
            service's default TTL.
        checksum : WriteChecksum | None, optional
            The checksum verification for this write: `"any"`, a
            `ChecksumAlgorithm` name, or an `(algorithm, digest)` tuple with the
            raw digest bytes. See `WriteChecksum` for each form. Omit it or pass
            `None` to use the service default.

        Raises
        ------
        TypeError
            If `checksum` is neither a str nor an `(algorithm, digest)` tuple.
        ValueError
            If `checksum` names an unknown algorithm, or if `expires` is negative.
        ConfigInvalid
            If `expires` is zero or too large for the service, if
            `if_not_changed` holds neither a version nor a non-weak ETag, or if
            the `checksum` digest has the wrong length for its algorithm.
        ConditionNotMatch
            If `if_match`, `if_none_match`, `if_version_match`,
            `if_version_not_match`, `if_not_exists`, or `if_not_changed` fails.
        Unsupported
            If the service does not support `append`, `expires`, `user_metadata`,
            a requested condition, or the requested checksum. Append writes
            cannot request an algorithm name or a tuple.
        ChecksumMismatch
            If the checksum fails verification.
        """
