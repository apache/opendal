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

// Copy copies the file at src to dest, overwriting any existing destination.
// Both paths must be file paths. Copying a file to itself returns [CodeIsSameFile].
// Use [Operator.CopyWith] to set conditions or replace metadata.
func (op *Operator) Copy(ctx context.Context, src, dest string) error {
	return op.CopyWith(ctx, src, dest, nil)
}

// CopyWith copies the file at src to dest using opts. Passing nil is equivalent
// to calling [Operator.Copy].
//
// Set [CopyOptions.ReplaceMetadata] to supply destination headers or user
// metadata. Include every field you want to keep, since replacement can clear
// omitted fields.
//
//	err := op.CopyWith(ctx, "archive.gz", "backup.gz", &opendal.CopyOptions{
//		ReplaceMetadata:    true,
//		ContentDisposition: new("attachment"),
//		ContentEncoding:    new("gzip"),
//		CacheControl:       new("no-store"),
//	})
func (op *Operator) CopyWith(ctx context.Context, src, dest string, opts *CopyOptions) error {
	inner, release, err := op.acquire()
	if err != nil {
		return err
	}
	defer release()
	if err := checkContext(ctx); err != nil {
		return err
	}

	var cOpts *opendalCopyOptions
	if opts != nil {
		cOpts, err = newOpendalCopyOptions(op.ffi, opts)
		if err != nil {
			return err
		}
		defer op.ffi.cCopyOptionsFree(cOpts)
	}
	return withCancelToken(op.ffi, ctx, func(token *opendalCancelToken) error {
		return op.ffi.operatorCopy(inner, src, dest, cOpts, token)
	})
}

func (ffi *bindings) operatorCopy(op *opendalOperator, src, dest string, opts *opendalCopyOptions, cancel *opendalCancelToken) error {
	byteSrc, err := BytePtrFromString(src)
	if err != nil {
		return err
	}
	byteDest, err := BytePtrFromString(dest)
	if err != nil {
		return err
	}
	e := ffi.cOperatorCopy(op, byteSrc, byteDest, opts, cancel)
	runtime.KeepAlive(byteSrc)
	runtime.KeepAlive(byteDest)
	return parseError(ffi, e)
}
