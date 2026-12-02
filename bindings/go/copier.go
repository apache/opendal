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
	"sync"
)

// Copier drives a long-running copy operation from a source to a destination.
//
// Unlike Copy, which performs the whole copy in a single call, a Copier lets the
// caller advance the copy step by step via Next, which is useful for reporting
// progress on large copies. The copy is complete once Next reports that no more
// progress is available. Always call Close to release the resources held by the
// Copier.
//
// # Example
//
//	func exampleCopier(ctx context.Context, op *opendal.Operator) {
//		copier, err := op.Copier(ctx, "path/from/file", "path/to/file")
//		if err != nil {
//			log.Fatal(err)
//		}
//		defer copier.Close()
//		for {
//			n, ok, err := copier.Next(ctx)
//			if err != nil {
//				log.Fatal(err)
//			}
//			if !ok {
//				break
//			}
//			log.Printf("copied %d bytes", n)
//		}
//	}
type Copier struct {
	// mu serializes access to inner. The C copier hands out a &mut to the
	// underlying Rust copier, so two goroutines calling in at once would alias
	// it, which is undefined behavior rather than merely a data race.
	mu    sync.Mutex
	inner *opendalCopier
	ffi   *bindings
}

// Copier creates a Copier to copy a file from src to dest.
//
// Copier is a wrapper around the C-binding function `opendal_operator_copier_with_cancel`.
//
// # Parameters
//
//   - ctx: The context controlling cancellation and deadlines.
//   - src: The source file path.
//   - dest: The destination file path.
//   - opts: Optional copy options (shared with Copy).
//
// # Returns
//
//   - *Copier: A Copier used to drive the copy, or an error if the operation fails.
//
// # Behavior
//
//   - Both src and dest must be file paths, not directories.
//   - The returned Copier must be released with Close.
func (op *Operator) Copier(ctx context.Context, src, dest string, opts ...WithCopyFn) (*Copier, error) {
	opInner, release, err := op.acquire()
	if err != nil {
		return nil, err
	}
	defer release()
	if err := checkContext(ctx); err != nil {
		return nil, err
	}

	var cOpts *opendalCopyOptions
	var keepAlive [][]byte
	if len(opts) > 0 {
		o := parseCopyOptions(opts...)
		cOpts, keepAlive, err = newOpendalCopyOptions(op.ffi, o)
		if err != nil {
			return nil, err
		}
		defer op.ffi.cCopyOptionsFree(cOpts)
	}
	inner, err := withCancelTokenValue(op.ffi, ctx, func(token *opendalCancelToken) (*opendalCopier, error) {
		return op.ffi.operatorCopier(opInner, src, dest, cOpts, token)
	})
	// cOpts holds raw pointers into the Go buffers tracked by keepAlive.
	// Keep them reachable until the native call above has returned.
	runtime.KeepAlive(keepAlive)
	if err != nil {
		return nil, err
	}
	return &Copier{inner: inner, ffi: op.ffi}, nil
}

// Next drives the copy forward by one step.
//
// It returns the number of bytes copied in this step. ok is false when the copy
// has completed; once that happens, further calls keep returning (0, false, nil).
// A non-nil error reports a failed copy. Calling Next on a closed Copier also
// returns (0, false, nil).
func (c *Copier) Next(ctx context.Context) (size uint, ok bool, err error) {
	if c == nil {
		return 0, false, nil
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.inner == nil {
		return 0, false, nil
	}
	err = withCancelToken(c.ffi, ctx, func(token *opendalCancelToken) error {
		var callErr error
		size, ok, callErr = c.ffi.copierNext(c.inner, token)
		return callErr
	})
	return size, ok, err
}

// Abort aborts the pending copy operation.
//
// After Abort, the Copier should still be released with Close. Calling Abort
// on a closed Copier is a no-op.
func (c *Copier) Abort(ctx context.Context) error {
	if c == nil {
		return nil
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.inner == nil {
		return nil
	}
	return withCancelToken(c.ffi, ctx, func(token *opendalCancelToken) error {
		return c.ffi.copierAbort(c.inner, token)
	})
}

// Close releases the resources held by the Copier. It must be called once the
// Copier is no longer needed. Close is safe to call more than once; subsequent
// calls are no-ops.
func (c *Copier) Close() error {
	if c == nil {
		return nil
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.inner == nil {
		return nil
	}
	c.ffi.cCopierFree(c.inner)
	c.inner = nil
	return nil
}

func (ffi *bindings) operatorCopier(op *opendalOperator, src, dest string, opts *opendalCopyOptions, cancel *opendalCancelToken) (*opendalCopier, error) {
	byteSrc, err := BytePtrFromString(src)
	if err != nil {
		return nil, err
	}
	byteDest, err := BytePtrFromString(dest)
	if err != nil {
		return nil, err
	}
	var copier *opendalCopier
	e := ffi.cOperatorCopier(op, byteSrc, byteDest, opts, cancel, &copier)
	runtime.KeepAlive(byteSrc)
	runtime.KeepAlive(byteDest)
	if e != nil {
		return nil, parseError(ffi, e)
	}
	return copier, nil
}

func (ffi *bindings) copierNext(c *opendalCopier, cancel *opendalCancelToken) (uint, bool, error) {
	var size uint
	var hasNext bool
	e := ffi.cCopierNext(c, cancel, &size, &hasNext)
	if e != nil {
		return 0, false, parseError(ffi, e)
	}
	return size, hasNext, nil
}

func (ffi *bindings) copierAbort(c *opendalCopier, cancel *opendalCancelToken) error {
	e := ffi.cCopierAbort(c, cancel)
	return parseError(ffi, e)
}
