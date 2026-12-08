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

import "unsafe"

// Info returns metadata about the Operator.
//
// This method provides access to essential information about the Operator,
// including its storage scheme, root path, name, capabilities, and hints.
//
// Returns:
//   - *OperatorInfo: A pointer to an OperatorInfo struct containing the
//     Operator's metadata, or nil once the Operator is closed.
func (op *Operator) Info() *OperatorInfo {
	opInner, release, err := op.acquire()
	if err != nil {
		return nil
	}
	defer release()
	inner := op.ffi.cOperatorInfoNew(opInner)
	defer op.ffi.cOperatorInfoFree(inner)

	info := &OperatorInfo{
		scheme: op.ffi.operatorInfoGetScheme(inner),
		root:   op.ffi.operatorInfoGetRoot(inner),
		name:   op.ffi.operatorInfoGetName(inner),
		hints:  Hints{bits: op.ffi.cOperatorInfoGetHints(inner)},
	}
	capability := &info.capability.inner
	op.ffi.cOperatorInfoGetCapability(inner, capability, unsafe.Sizeof(*capability))
	return info
}

// OperatorInfo provides metadata about an Operator instance.
//
// This struct contains essential information about the storage backend
// and its capabilities, allowing users to query details about the
// Operator they are working with.
type OperatorInfo struct {
	scheme     string
	root       string
	name       string
	capability Capability
	hints      Hints
}

// GetCapability returns the supported operations and limits of the operator.
func (i *OperatorInfo) GetCapability() *Capability {
	return &i.capability
}

// GetHints returns behavioral properties of the backend and layer stack.
func (i *OperatorInfo) GetHints() Hints {
	return i.hints
}

func (i *OperatorInfo) GetScheme() string {
	return i.scheme
}

func (i *OperatorInfo) GetRoot() string {
	return i.root
}

func (i *OperatorInfo) GetName() string {
	return i.name
}

// StatWithIfmatch is a misspelled alias of StatWithIfMatch.
//
// Deprecated: use StatWithIfMatch instead.
func (c *Capability) StatWithIfmatch() bool {
	return c.StatWithIfMatch()
}

// Blocking always returns true.
//
// Deprecated: blocking is not a core capability; every operator supports it.
func (c *Capability) Blocking() bool {
	return true
}

func (ffi *bindings) operatorInfoGetScheme(info *opendalOperatorInfo) string {
	return copyCStringAndFree(ffi.cOperatorInfoGetScheme(info), ffi.cStringFree)
}

func (ffi *bindings) operatorInfoGetRoot(info *opendalOperatorInfo) string {
	return copyCStringAndFree(ffi.cOperatorInfoGetRoot(info), ffi.cStringFree)
}

func (ffi *bindings) operatorInfoGetName(info *opendalOperatorInfo) string {
	return copyCStringAndFree(ffi.cOperatorInfoGetName(info), ffi.cStringFree)
}
