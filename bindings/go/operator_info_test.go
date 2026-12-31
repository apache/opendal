// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements.  See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership.  The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License.  You may obtain a copy of the License at
//
//   http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing,
// software distributed under the License is distributed on an
// "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
// KIND, either express or implied.  See the License for the
// specific language governing permissions and limitations
// under the License.

package opendal

import "testing"

func TestOperatorInfoAndDeprecatedCapabilityAliases(t *testing.T) {
	info := &OperatorInfo{
		scheme: "memory",
		root:   "/root/",
		name:   "mem-op",
		hints:  Hints{bits: 1},
	}
	if info.GetScheme() != "memory" {
		t.Fatalf("GetScheme() = %q, want memory", info.GetScheme())
	}
	if info.GetRoot() != "/root/" {
		t.Fatalf("GetRoot() = %q, want /root/", info.GetRoot())
	}
	if info.GetName() != "mem-op" {
		t.Fatalf("GetName() = %q, want mem-op", info.GetName())
	}
	if info.GetHints() != (Hints{bits: 1}) {
		t.Fatalf("GetHints() = %+v, want bits=1", info.GetHints())
	}

	cap := info.GetCapability()
	if !cap.Blocking() {
		t.Fatal("Capability.Blocking() = false, want true")
	}
	if cap.StatWithIfmatch() != cap.StatWithIfMatch() {
		t.Fatalf("StatWithIfmatch() = %v, want %v", cap.StatWithIfmatch(), cap.StatWithIfMatch())
	}
	cap.inner.flags[0] = 1 << 1
	if !cap.StatWithIfmatch() {
		t.Fatal("StatWithIfmatch() = false when statWithIfMatch=1, want true")
	}
}
