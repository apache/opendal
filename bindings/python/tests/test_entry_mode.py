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

from opendal.types import EntryMode


def test_entry_mode_predicates():
    assert EntryMode.File.is_file() is True
    assert EntryMode.File.is_dir() is False

    assert EntryMode.Dir.is_file() is False
    assert EntryMode.Dir.is_dir() is True

    assert EntryMode.Unknown.is_file() is False
    assert EntryMode.Unknown.is_dir() is False


def test_entry_mode_equality_and_hash():
    assert EntryMode.File == EntryMode.File
    assert EntryMode.File != EntryMode.Dir
    assert EntryMode.Dir != EntryMode.Unknown
    assert len({EntryMode.File, EntryMode.File, EntryMode.Dir, EntryMode.Unknown}) == 3
