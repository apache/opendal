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

from typing import Final, final

from _typeshed import Incomplete, SupportsGetItem

from . import (
    capability as capability,
)
from . import (
    exceptions as exceptions,
)
from . import (
    file as file,
)
from . import (
    layers as layers,
)
from . import (
    operator as operator,
)
from . import (
    services as services,
)
from . import (
    types as types,
)
from .layers import Layer
from .operator import AsyncOperator, Operator

__version__: Final[str]

@final
class DeleteOptions:
    """
    Options for delete operations.

    Each condition checks the file currently stored at the delete path, and
    every condition must hold for the delete to proceed:

    - A false condition fails the delete with
    `opendal.exceptions.ConditionNotMatch`.
    - A condition the service does not advertise through its capability fails
    the delete with `opendal.exceptions.Unsupported`; OpenDAL never
    silently drops a condition. A service that cannot preserve a
    combination of conditions also raises `opendal.exceptions.Unsupported`.
    - A service-side conflict unrelated to these conditions surfaces as
    `opendal.exceptions.Conflict`.

    With valid, supported options, deleting a missing file remains a
    successful no-op once every condition holds.

    See the conditional operation specification
    for the complete cross-operation contract.
    """

@final
class ListOptions:
    """
    Options for list operations.

    # Groups
    - Traversal: `recursive`.
    - Pagination: `limit`, `start_after`.
    - Versioning: `versions`, `deleted`.

    The operation fails with `opendal.exceptions.Unsupported` when an option
    requires a capability that the operator lacks.
    """

@final
class ReadOptions:
    """
    Options for read operations.

    Each condition checks the file being read, and every condition must hold
    for the read to proceed. Once the option and capability checks pass, a
    read that reaches storage fails with `opendal.exceptions.NotFound` for a
    missing file, no matter which conditions are set. An existing file that
    fails a condition raises `opendal.exceptions.ConditionNotMatch`, and a
    condition the service does not advertise through its capability raises
    `opendal.exceptions.Unsupported`; OpenDAL never silently drops a
    condition. A read with `limit=0` or `size=0` validates the read
    options and capabilities, then returns empty bytes without accessing
    storage or evaluating conditions against the file.

    See the conditional operation specification
    for the complete cross-operation contract.
    """

@final
class StatOptions:
    """
    Options for stat operations.

    Each condition checks the file being observed, and every condition must
    hold for the stat to return metadata. With valid, supported options, stat
    raises `opendal.exceptions.NotFound` for a missing file. An existing
    file that fails a condition raises
    `opendal.exceptions.ConditionNotMatch`, and a condition the service does
    not advertise through its capability raises
    `opendal.exceptions.Unsupported`; OpenDAL never silently drops a
    condition.

    See the conditional operation specification
    for the complete cross-operation contract.
    """

@final
class WriteOptions:
    """
    Options for write operations.

    Each condition checks the file currently stored at the write path, and
    the service evaluates it atomically with the write's visible commit:

    - A false condition fails the write with
    `opendal.exceptions.ConditionNotMatch` and leaves the previously
    visible file unchanged. In a write mode, `open()` does not access storage,
    so depending on the service, a check against the stored file fails
    while writing to the file or when closing it. Combining `if_not_changed`
    with a conflicting `if_match` or `if_version_match` fails before
    `write()` or `open()` accesses storage.
    - A condition the service does not advertise through its capability fails
    the write with `opendal.exceptions.Unsupported`; OpenDAL never
    silently drops a condition. A service that cannot preserve a
    combination of conditions also raises `opendal.exceptions.Unsupported`.
    - A service-side conflict unrelated to these conditions surfaces as
    `opendal.exceptions.Conflict`, or as `OSError` from the `write()` or
    `flush()` of a file from `open()`.

    See the conditional operation specification
    for the complete cross-operation contract.
    """

def _reconstruct_async_operator(
    scheme: str, map: dict[str, str], layers: SupportsGetItem[int, Layer] = ...
) -> AsyncOperator:
    """
    Rebuild an `AsyncOperator` from its configuration and dynamic layers.

    Older pickles supply only the scheme and map. Apply dynamic layers after
    the declared layers, preserving repeated instances and their order.
    """

def _reconstruct_operator(
    scheme: str, map: dict[str, str], layers: SupportsGetItem[int, Layer] = ...
) -> Operator:
    """
    Rebuild a blocking [`Operator`] while unpickling.

    Routes through `from_uri`, not the scheme-based `__new__`, whose scheme
    normalization would corrupt a URI held in `__scheme`. Bare schemes work too:
    the core resolves both through the same path.
    """

def __getattr__(name: str) -> Incomplete: ...
