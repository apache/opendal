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

// Rename changes the name or location of a file from the source path to the destination path.
//
// This function moves a file from 'from' to 'to', effectively renaming or relocating it.
//
// # Parameters
//
//   - ctx: The context controlling cancellation and deadlines.
//   - src: The current file path.
//   - dest: The new file path.
//
// # Returns
//
//   - error: An error if the rename operation fails, or nil if successful.
//
// # Behavior
//
//   - Both 'src' and 'dest' must be file paths, not directories.
//   - If 'dest' already exists, it will be overwritten.
//   - If 'src' and 'dest' are identical, an 'IsSameFile' error will be returned.
//
// # Example
//
//	func exampleRename(ctx context.Context, op *opendal.Operator) {
//		err := op.Rename(ctx, "path/from/file", "path/to/file")
//		if err != nil {
//			log.Printf("Rename operation failed: %v", err)
//		} else {
//			log.Println("File renamed successfully")
//		}
//	}
//
// Note: This example assumes proper error handling and import statements.
func (op *Operator) Rename(ctx context.Context, src, dest string) error {
	return op.RenameWithOptions(ctx, src, dest)
}

// RenameWithOptions moves src to dest. By default it overwrites an existing file
// like [Operator.Rename]. Pass RenameWithIfNotExists(true) to require an absent
// destination on services that support [Capability.RenameWithIfNotExists].
func (op *Operator) RenameWithOptions(ctx context.Context, src, dest string, opts ...WithRenameFn) error {
	inner, release, err := op.acquire()
	if err != nil {
		return err
	}
	defer release()
	if err := checkContext(ctx); err != nil {
		return err
	}

	var cOpts *opendalRenameOptions
	if len(opts) > 0 {
		cOpts, err = newOpendalRenameOptions(op.ffi, parseRenameOptions(opts...))
		if err != nil {
			return err
		}
		defer op.ffi.cRenameOptionsFree(cOpts)
	}
	return withCancelToken(op.ffi, ctx, func(token *opendalCancelToken) error {
		return op.ffi.operatorRename(inner, src, dest, cOpts, token)
	})
}

// Check verifies if the operator is functioning correctly.
//
// Check is a wrapper around the C-binding function `opendal_operator_check_with_cancel`.
// It performs a health check against the underlying backend, returning any
// error encountered while reaching it.
//
// # Parameters
//
//   - ctx: The context controlling cancellation and deadlines.
//
// # Returns
//
//   - error: An error if the check fails, or nil if the operator is working correctly.
//
// # Example
//
//	func exampleCheck(ctx context.Context, op *opendal.Operator) {
//		err := op.Check(ctx)
//		if err != nil {
//			log.Printf("Operator check failed: %v", err)
//		} else {
//			log.Println("Operator is functioning correctly")
//		}
//	}
//
// Note: This example assumes proper error handling and import statements.
func (op *Operator) Check(ctx context.Context) error {
	inner, release, err := op.acquire()
	if err != nil {
		return err
	}
	defer release()
	return withCancelToken(op.ffi, ctx, func(token *opendalCancelToken) error {
		return op.ffi.operatorCheck(inner, token)
	})
}

func (ffi *bindings) operatorNewWithLayers(source string, opts *operatorOptions, layers *operatorLayers) (*opendalOperator, error) {
	name, err := BytePtrFromString(source)
	if err != nil {
		return nil, err
	}
	var op *opendalOperator
	nativeErr := ffi.cOperatorNewWithLayers(name, opts, layers, &op)
	runtime.KeepAlive(name)
	if nativeErr != nil {
		return nil, parseError(ffi, nativeErr)
	}
	return op, nil
}

type operatorOptions struct{}

func (ffi *bindings) operatorOptionsSet(opts *operatorOptions, key, value string) (err error) {
	var (
		byteKey   *byte
		byteValue *byte
	)
	byteKey, err = BytePtrFromString(key)
	if err != nil {
		return err
	}
	byteValue, err = BytePtrFromString(value)
	if err != nil {
		return err
	}
	ffi.cOperatorOptionsSet(opts, byteKey, byteValue)
	runtime.KeepAlive(byteKey)
	runtime.KeepAlive(byteValue)
	return nil
}

func (ffi *bindings) operatorRename(op *opendalOperator, src, dest string, opts *opendalRenameOptions, cancel *opendalCancelToken) (err error) {
	var (
		byteSrc  *byte
		byteDest *byte
	)
	byteSrc, err = BytePtrFromString(src)
	if err != nil {
		return err
	}
	byteDest, err = BytePtrFromString(dest)
	if err != nil {
		return err
	}
	e := ffi.cOperatorRename(op, byteSrc, byteDest, opts, cancel)
	runtime.KeepAlive(byteSrc)
	runtime.KeepAlive(byteDest)
	return parseError(ffi, e)
}

func (ffi *bindings) operatorCheck(op *opendalOperator, cancel *opendalCancelToken) error {
	e := ffi.cOperatorCheck(op, cancel)
	return parseError(ffi, e)
}
