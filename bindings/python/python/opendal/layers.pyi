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

from typing import SupportsFloat, SupportsIndex, final

from typing_extensions import disjoint_base

__all__ = [
    "CapabilityOverrideLayer",
    "ConcurrentLimitLayer",
    "Layer",
    "MimeGuessLayer",
    "RetryLayer",
    "TimeoutLayer",
]

@final
class CapabilityOverrideLayer(Layer):
    """Override the capabilities and storage hints exposed by an operator."""

    def __new__(cls, /, overrides: str) -> CapabilityOverrideLayer:
        """
        Create a new CapabilityOverrideLayer from capability override entries.

        Parameters
        ----------
        overrides : str
            Comma-separated capability and storage hint override entries.

        Returns
        -------
        CapabilityOverrideLayer
        """

@final
class ConcurrentLimitLayer(Layer):
    """
    A layer that limits the number of concurrent operations.

    Notes
    -----
    Operators that reuse this layer share its permits. Operations with a
    dedicated limit use only their own permits. All other operations share
    the default permits, so total concurrency can exceed ``limit``.
    """

    def __new__(
        cls,
        /,
        limit: SupportsIndex,
        read_permits: SupportsIndex | None = None,
        write_permits: SupportsIndex | None = None,
        list_permits: SupportsIndex | None = None,
    ) -> ConcurrentLimitLayer:
        """
        Create a new ConcurrentLimitLayer.

        Parameters
        ----------
        limit : int
            Number of permits shared by operations without a dedicated limit.
        read_permits : Optional[int]
            Dedicated read permits. If omitted, reads share ``limit``.
        write_permits : Optional[int]
            Dedicated write permits. If omitted, writes share ``limit``.
        list_permits : Optional[int]
            Dedicated list permits. If omitted, listings share ``limit``.

        Returns
        -------
        ConcurrentLimitLayer

        Raises
        ------
        ConfigInvalid
            If ``limit`` or any supplied permit count is ``0``.
        """

@disjoint_base
class Layer:
    """
    Base class for all layers.

    A layer wraps an operator to intercept operations on the underlying
    storage, adding behavior such as retries, timeouts, concurrency limits,
    or content-type detection.

    This class is not meant to be instantiated directly. Use a concrete
    subclass such as `RetryLayer` or `TimeoutLayer` and apply it with
    `Operator.layer` or `AsyncOperator.layer`.
    """

    def __reduce__(self, /) -> tuple[type, tuple[object, ...]]: ...

@final
class MimeGuessLayer(Layer):
    """
    A layer that guesses MIME types for objects based on their paths or content.

    This layer uses the `mime_guess` crate
    (see https://crates.io/crates/mime_guess) to infer the
    ``Content-Type``.

    Notes
    -----
    This layer will not override a ``Content-Type`` that has already
    been set, either manually or by the backend service. It is only
    applied if no content type is present.

    A ``Content-Type`` is not guaranteed. If the file extension is
    uncommon or unknown, the content type will remain unset.
    """

    def __new__(cls, /) -> MimeGuessLayer:
        """
        Create a new MimeGuessLayer.

        Returns
        -------
        MimeGuessLayer
        """

@final
class RetryLayer(Layer):
    """
    A layer that retries operations that fail with temporary errors.

    OpenDAL decides whether to retry before raising a Python exception.
    If retries run out, the call raises an exception for the last failure.

    For example, if you apply ``TimeoutLayer`` first and then ``RetryLayer``,
    each ``stat()`` attempt gets its own timeout. If every attempt times
    out, ``stat()`` raises ``opendal.exceptions.Unexpected``.

    Notes
    -----
    Retrying a timed-out streaming or append write can replay data that
    the service has already stored.
    """

    def __new__(
        cls,
        /,
        max_times: SupportsIndex | None = None,
        factor: SupportsFloat | SupportsIndex | None = None,
        jitter: bool = False,
        max_delay: SupportsFloat | SupportsIndex | None = None,
        min_delay: SupportsFloat | SupportsIndex | None = None,
    ) -> RetryLayer:
        """
        Create a new RetryLayer.

        Parameters
        ----------
        max_times : Optional[int]
            Maximum retries after the first attempt of each wrapped I/O call.
            Set to ``0`` to disable retries by this layer. Defaults to ``3``.
        factor : Optional[float]
            Backoff factor applied between retries. Must be a finite value
            ``>= 1.0``. Defaults to ``2.0``.
        jitter : bool
            Whether to apply jitter to the backoff. Defaults to ``False``.
        max_delay : Optional[float]
            Maximum delay (in seconds) between retries. Must be finite and
            non-negative. Defaults to ``60.0``.
        min_delay : Optional[float]
            Minimum delay (in seconds) between retries. Must be finite and
            non-negative. Defaults to ``1.0``.

        Returns
        -------
        RetryLayer

        Raises
        ------
        ConfigInvalid
            If ``factor``, ``max_delay``, or ``min_delay`` is out of range.
        """

@final
class TimeoutLayer(Layer):
    """
    A layer that adds timeouts to operations.

    Timeouts prevent slow or stalled work from hanging indefinitely, for
    example when a TCP connection stops emitting IO events. ``timeout``
    applies to control operations such as ``stat`` and ``rename``.
    ``io_timeout`` applies to each I/O step in operations such as ``read``,
    ``write`` and ``delete``.

    Notes
    -----
    A small amount of overhead is added to IO operations to implement the
    timeout correctly.
    """

    def __new__(
        cls,
        /,
        timeout: SupportsFloat | SupportsIndex | None = None,
        io_timeout: SupportsFloat | SupportsIndex | None = None,
    ) -> TimeoutLayer:
        """
        Create a new TimeoutLayer.

        Parameters
        ----------
        timeout : Optional[float]
            Timeout (in seconds) for control operations like ``stat`` and
            ``rename``. Must be a positive, finite number. Defaults to ``60.0``.
        io_timeout : Optional[float]
            Timeout (in seconds) for each I/O step in operations like ``read``,
            ``write`` and ``delete``. Must be a positive, finite number.
            Defaults to ``10.0``.

        Returns
        -------
        TimeoutLayer

        Raises
        ------
        ConfigInvalid
            If ``timeout`` or ``io_timeout`` is out of range.
        """
