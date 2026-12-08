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

import pytest

import opendal
from opendal.capability import Hints
from opendal.layers import CapabilityOverrideLayer


def test_capability(service_name, operator):
    cap = operator.capability()
    assert cap is not None
    assert cap.read is not None


def test_capability_list_flags(service_name, operator):
    cap = operator.capability()
    assert cap is not None
    assert cap.list_with_start_after is not None
    assert cap.list_with_recursive is not None
    assert cap.list_with_versions is not None
    assert cap.list_with_deleted is not None


def test_capability_exception(service_name, operator):
    cap = operator.capability()
    assert cap is not None
    with pytest.raises(AttributeError):
        _ = cap.read_demo


@pytest.mark.parametrize("operator_class", [opendal.Operator, opendal.AsyncOperator])
def test_hints_and_unsigned_capability_limits(operator_class):
    op = operator_class("memory")
    assert isinstance(op.hints(), Hints)
    assert op.hints().shared is False
    assert op.capability().presign is False
    assert op.capability().write_multi_max_size is None
    assert not hasattr(op.capability(), "shared")
    assert not hasattr(op.capability(), "write_with_content_type")

    max_size = 2**64 - 1
    layered = op.layer(
        CapabilityOverrideLayer(
            "shared=true,file_and_dir_coexist=true,dir_stat=false,"
            f"write_multi_max_size={max_size},presign_delete=true"
        )
    )
    assert layered.hints().shared is True
    assert layered.hints().file_and_dir_coexist is True
    assert layered.hints().dir_stat is False
    assert layered.capability().write_multi_max_size == max_size
    assert layered.capability().presign_delete is True
    assert layered.capability().presign is True
