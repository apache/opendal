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

// Stat retrieves metadata for the specified path.
//
// Stat is a wrapper around the C-binding function `opendal_operator_stat_with_cancel`.
//
// # Parameters
//
//   - ctx: The context controlling cancellation and deadlines.
//   - path: The path of the file or directory to get metadata for.
//   - opts: Optional stat options.
//
// # Returns
//
//   - *Metadata: Metadata of the specified path.
//   - error: An error if the operation fails, or nil if successful.
//
// # Notes
//
//   - If the path does not exist, an error with code opendal.CodeNotFound will be returned.
//
// # Example
//
//	func exampleStat(ctx context.Context, op *opendal.Operator) {
//		meta, err := op.Stat(ctx, "/path/to/file")
//		if err != nil {
//			if e, ok := err.(*opendal.Error); ok && e.Code() == opendal.CodeNotFound {
//				fmt.Println("File not found")
//				return
//			}
//			log.Fatalf("Stat operation failed: %v", err)
//		}
//		fmt.Printf("File size: %d bytes\n", meta.ContentLength())
//		fmt.Printf("Last modified: %v\n", meta.LastModified())
//	}
//
// Note: This example assumes proper error handling and import statements.
func (op *Operator) Stat(ctx context.Context, path string, opts ...WithStatFn) (*Metadata, error) {
	inner, release, err := op.acquire()
	if err != nil {
		return nil, err
	}
	defer release()
	if err := checkContext(ctx); err != nil {
		return nil, err
	}

	var cOpts *opendalStatOptions
	var keepAlive [][]byte
	if len(opts) > 0 {
		o := parseStatOptions(opts...)
		cOpts, keepAlive, err = newOpendalStatOptions(op.ctx, o)
		if err != nil {
			return nil, err
		}
		defer ffiStatOptionsFree.symbol(op.ctx)(cOpts)
	}
	meta, err := withCancelTokenValue(op.ctx, ctx, func(token *opendalCancelToken) (*opendalMetadata, error) {
		return ffiOperatorStat.symbol(op.ctx)(inner, path, cOpts, token)
	})
	runtime.KeepAlive(keepAlive)
	if err != nil {
		return nil, err
	}
	return newMetadata(op.ctx, meta), nil
}

// IsExist checks if a file or directory exists at the specified path.
//
// This method provides a convenient way to determine the existence of a resource
// without fetching its full metadata.
//
// # Parameters
//
//   - ctx: The context controlling cancellation and deadlines.
//   - path: The path of the file or directory to check.
//
// # Returns
//
//   - bool: true if the resource exists, false otherwise.
//   - error: An error if the check operation fails, or nil if the check is successful.
//     Note that a false return value with a nil error indicates that the resource does not exist.
//
// # Example
//
//	exists, err := op.IsExist(ctx, "path/to/file")
//	if err != nil {
//		log.Fatalf("Error checking existence: %v", err)
//	}
//	if exists {
//		fmt.Println("The file exists")
//	} else {
//		fmt.Println("The file does not exist")
//	}
func (op *Operator) IsExist(ctx context.Context, path string) (bool, error) {
	inner, release, err := op.acquire()
	if err != nil {
		return false, err
	}
	defer release()
	return withCancelTokenValue(op.ctx, ctx, func(token *opendalCancelToken) (bool, error) {
		return ffiOperatorIsExist.symbol(op.ctx)(inner, path, token)
	})
}

var ffiOperatorStat = newFFI(
	"opendal_operator_stat_with_cancel",
	func(ctx context.Context, cFunc func(op *opendalOperator, path *byte, opts *opendalStatOptions, cancel *opendalCancelToken, meta **opendalMetadata) *opendalError) func(op *opendalOperator, path string, opts *opendalStatOptions, cancel *opendalCancelToken) (*opendalMetadata, error) {
		return func(op *opendalOperator, path string, opts *opendalStatOptions, cancel *opendalCancelToken) (*opendalMetadata, error) {
			bytePath, err := BytePtrFromString(path)
			if err != nil {
				return nil, err
			}
			var meta *opendalMetadata
			e := cFunc(op, bytePath, opts, cancel, &meta)
			runtime.KeepAlive(bytePath)
			if e != nil {
				return nil, parseError(ctx, e)
			}
			return meta, nil
		}
	},
)

var ffiOperatorIsExist = newFFI(
	"opendal_operator_exists_with_cancel",
	func(ctx context.Context, cFunc func(op *opendalOperator, path *byte, cancel *opendalCancelToken, isExist *bool) *opendalError) func(op *opendalOperator, path string, cancel *opendalCancelToken) (bool, error) {
		return func(op *opendalOperator, path string, cancel *opendalCancelToken) (bool, error) {
			bytePath, err := BytePtrFromString(path)
			if err != nil {
				return false, err
			}
			var isExist bool
			e := cFunc(op, bytePath, cancel, &isExist)
			runtime.KeepAlive(bytePath)
			if e != nil {
				return false, parseError(ctx, e)
			}
			return isExist, nil
		}
	},
)
