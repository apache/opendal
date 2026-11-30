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

// Copy duplicates a file from the source path to the destination path.
//
// Copy is a wrapper around the C-binding function `opendal_operator_copy_with_cancel`.
//
// # Parameters
//
//   - ctx: The context controlling cancellation and deadlines.
//   - src: The source file path.
//   - dest: The destination file path.
//   - opts: Optional copy options.
//
// # Returns
//
//   - error: An error if the copy operation fails, or nil if successful.
//
// # Behavior
//
//   - Both src and dest must be file paths, not directories.
//   - If dest already exists, it will be overwritten.
//   - If src and dest are identical, an IsSameFile error will be returned.
//   - The copy operation is idempotent; repeated calls with the same parameters will yield the same result.
//
// # Example
//
//	func exampleCopy(ctx context.Context, op *opendal.Operator) {
//		err := op.Copy(ctx, "path/from/file", "path/to/file")
//		if err != nil {
//			log.Fatal(err)
//		}
//	}
//
// Note: This example assumes proper error handling and import statements.
func (op *Operator) Copy(ctx context.Context, src, dest string, opts ...WithCopyFn) error {
	inner, release, err := op.acquire()
	if err != nil {
		return err
	}
	defer release()
	if err := checkContext(ctx); err != nil {
		return err
	}

	var cOpts *opendalCopyOptions
	var keepAlive [][]byte
	if len(opts) > 0 {
		o := parseCopyOptions(opts...)
		cOpts, keepAlive, err = newOpendalCopyOptions(op.ctx, o)
		if err != nil {
			return err
		}
		defer ffiCopyOptionsFree.symbol(op.ctx)(cOpts)
	}
	err = withCancelToken(op.ctx, ctx, func(token *opendalCancelToken) error {
		return ffiOperatorCopy.symbol(op.ctx)(inner, src, dest, cOpts, token)
	})
	// cOpts holds raw pointers into the Go buffers tracked by keepAlive; keep
	// them reachable until the native call above has returned.
	runtime.KeepAlive(keepAlive)
	return err
}

var ffiOperatorCopy = newFFI(
	"opendal_operator_copy_with_cancel",
	func(ctx context.Context, cFunc func(op *opendalOperator, src, dest *byte, opts *opendalCopyOptions, cancel *opendalCancelToken) *opendalError) func(op *opendalOperator, src, dest string, opts *opendalCopyOptions, cancel *opendalCancelToken) error {
		return func(op *opendalOperator, src, dest string, opts *opendalCopyOptions, cancel *opendalCancelToken) error {
			byteSrc, err := BytePtrFromString(src)
			if err != nil {
				return err
			}
			byteDest, err := BytePtrFromString(dest)
			if err != nil {
				return err
			}
			e := cFunc(op, byteSrc, byteDest, opts, cancel)
			runtime.KeepAlive(byteSrc)
			runtime.KeepAlive(byteDest)
			return parseError(ctx, e)
		}
	},
)
