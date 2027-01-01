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

import (
	"context"
	"runtime"
)

// Restore recovers the latest deleted state of a file.
// Use [Operator.RestoreWith] to select a historical version.
func (op *Operator) Restore(ctx context.Context, path string) error {
	return op.RestoreWith(ctx, path, nil)
}

// RestoreWith restores a file using opts. Passing nil is equivalent to
// calling [Operator.Restore]. Set [RestoreOptions.Version] together with
// [RestoreOptions.IfNotExists] to protect a file recreated at path.
func (op *Operator) RestoreWith(ctx context.Context, path string, opts *RestoreOptions) error {
	inner, release, err := op.acquire()
	if err != nil {
		return err
	}
	defer release()
	if err := checkContext(ctx); err != nil {
		return err
	}

	var cOpts *opendalRestoreOptions
	if opts != nil {
		cOpts, err = newOpendalRestoreOptions(op.ffi, opts)
		if err != nil {
			return err
		}
		defer op.ffi.cRestoreOptionsFree(cOpts)
	}
	return withCancelToken(op.ffi, ctx, func(token *opendalCancelToken) error {
		return op.ffi.operatorRestore(inner, path, cOpts, token)
	})
}

func (ffi *bindings) operatorRestore(op *opendalOperator, path string, opts *opendalRestoreOptions, cancel *opendalCancelToken) error {
	bytePath, err := BytePtrFromString(path)
	if err != nil {
		return err
	}
	e := ffi.cOperatorRestore(op, bytePath, opts, cancel)
	runtime.KeepAlive(bytePath)
	return parseError(ffi, e)
}
