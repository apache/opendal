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
	"errors"
	"fmt"
	"net/http"
	"runtime"
	"time"
	"unsafe"
)

func presignExpireSeconds(expire time.Duration) (uint64, error) {
	if expire < 0 {
		return 0, errors.New("presign expire must be non-negative")
	}
	if expire > 0 && expire < time.Second {
		return 0, errors.New("presign expire must be at least 1 second")
	}
	return uint64(expire / time.Second), nil
}

// PresignRead returns a presigned HTTP request that can be used to read the object at the given path.
func (op *Operator) PresignRead(ctx context.Context, path string, expire time.Duration, opts ...WithReadFn) (*http.Request, error) {
	inner, release, err := op.acquire()
	if err != nil {
		return nil, err
	}
	defer release()
	if err := checkContext(ctx); err != nil {
		return nil, err
	}
	expireSeconds, err := presignExpireSeconds(expire)
	if err != nil {
		return nil, err
	}

	var cOpts *opendalReadOptions
	if len(opts) > 0 {
		o := parseReadOptions(opts...)
		cOpts, err = newOpendalReadOptions(op.ffi, o)
		if err != nil {
			return nil, err
		}
		defer op.ffi.cReadOptionsFree(cOpts)
	}
	req, err := withCancelTokenValue(op.ffi, ctx, func(token *opendalCancelToken) (*opendalPresignedRequest, error) {
		return op.ffi.operatorPresignRead(inner, path, expireSeconds, cOpts, token)
	})
	return op.buildPresignedRequest(req, err)
}

// PresignWrite returns a presigned HTTP request that can be used to write the object at the given path.
func (op *Operator) PresignWrite(ctx context.Context, path string, expire time.Duration) (*http.Request, error) {
	return op.PresignWriteWith(ctx, path, expire, nil)
}

// PresignWriteWith signs a write with the supplied options. For S3 checksum
// verification, supply an expected digest and send the matching body with
// all headers returned by this method.
// Pass nil to use defaults.
func (op *Operator) PresignWriteWith(ctx context.Context, path string, expire time.Duration, opts *WriteOptions) (*http.Request, error) {
	inner, release, err := op.acquire()
	if err != nil {
		return nil, err
	}
	defer release()
	if err := checkContext(ctx); err != nil {
		return nil, err
	}
	expireSeconds, err := presignExpireSeconds(expire)
	if err != nil {
		return nil, err
	}

	var cOpts *opendalWriteOptions
	if opts != nil {
		cOpts, err = newOpendalWriteOptions(op.ffi, opts)
		if err != nil {
			return nil, err
		}
		defer op.ffi.cWriteOptionsFree(cOpts)
	}
	req, err := withCancelTokenValue(op.ffi, ctx, func(token *opendalCancelToken) (*opendalPresignedRequest, error) {
		return op.ffi.operatorPresignWrite(inner, path, expireSeconds, cOpts, token)
	})
	return op.buildPresignedRequest(req, err)
}

// PresignDelete returns a presigned HTTP request that can be used to delete the object at the given path.
func (op *Operator) PresignDelete(ctx context.Context, path string, expire time.Duration, opts ...WithDeleteFn) (*http.Request, error) {
	inner, release, err := op.acquire()
	if err != nil {
		return nil, err
	}
	defer release()
	if err := checkContext(ctx); err != nil {
		return nil, err
	}
	expireSeconds, err := presignExpireSeconds(expire)
	if err != nil {
		return nil, err
	}

	var cOpts *opendalDeleteOptions
	if len(opts) > 0 {
		o := parseDeleteOptions(opts...)
		cOpts, err = newOpendalDeleteOptions(op.ffi, o)
		if err != nil {
			return nil, err
		}
		defer op.ffi.cDeleteOptionsFree(cOpts)
	}
	req, err := withCancelTokenValue(op.ffi, ctx, func(token *opendalCancelToken) (*opendalPresignedRequest, error) {
		return op.ffi.operatorPresignDelete(inner, path, expireSeconds, cOpts, token)
	})
	return op.buildPresignedRequest(req, err)
}

// PresignStat returns a presigned HTTP request that can be used to stat the object at the given path.
func (op *Operator) PresignStat(ctx context.Context, path string, expire time.Duration, opts ...WithStatFn) (*http.Request, error) {
	inner, release, err := op.acquire()
	if err != nil {
		return nil, err
	}
	defer release()
	if err := checkContext(ctx); err != nil {
		return nil, err
	}
	expireSeconds, err := presignExpireSeconds(expire)
	if err != nil {
		return nil, err
	}

	var cOpts *opendalStatOptions
	if len(opts) > 0 {
		o := parseStatOptions(opts...)
		cOpts, err = newOpendalStatOptions(op.ffi, o)
		if err != nil {
			return nil, err
		}
		defer op.ffi.cStatOptionsFree(cOpts)
	}
	req, err := withCancelTokenValue(op.ffi, ctx, func(token *opendalCancelToken) (*opendalPresignedRequest, error) {
		return op.ffi.operatorPresignStat(inner, path, expireSeconds, cOpts, token)
	})
	return op.buildPresignedRequest(req, err)
}

func (op *Operator) buildPresignedRequest(req *opendalPresignedRequest, err error) (*http.Request, error) {
	if err != nil {
		return nil, err
	}
	if req == nil {
		return nil, fmt.Errorf("presigned request should not be nil")
	}
	defer op.ffi.cPresignedRequestFree(req)

	return buildHTTPPresignedRequest(op.ffi, req)
}

func buildHTTPPresignedRequest(ffi *bindings, ptr *opendalPresignedRequest) (req *http.Request, err error) {
	mptr := ffi.cPresignedRequestMethod(ptr)
	uptr := ffi.cPresignedRequestUri(ptr)

	method := BytePtrToString(mptr)
	uri := BytePtrToString(uptr)

	req, err = http.NewRequest(method, uri, nil)
	if err != nil {
		return
	}

	hptr := ffi.cPresignedRequestHeaders(ptr)
	hl := ffi.cPresignedRequestHeadersLen(ptr)
	if hptr == nil || hl == 0 {
		return
	}

	pairs := unsafe.Slice(hptr, int(hl))
	for i := range pairs {
		key := BytePtrToString(pairs[i].key)
		value := BytePtrToString(pairs[i].value)
		if key == "" {
			continue
		}
		req.Header.Add(key, value)
	}

	return
}

func (ffi *bindings) operatorPresignRead(op *opendalOperator, path string, expire uint64, opts *opendalReadOptions, cancel *opendalCancelToken) (*opendalPresignedRequest, error) {
	bytePath, err := BytePtrFromString(path)
	if err != nil {
		return nil, err
	}
	var req *opendalPresignedRequest
	e := ffi.cOperatorPresignRead(op, bytePath, expire, opts, cancel, &req)
	runtime.KeepAlive(bytePath)
	if e != nil {
		return nil, parseError(ffi, e)
	}
	return req, nil
}

func (ffi *bindings) operatorPresignWrite(op *opendalOperator, path string, expire uint64, opts *opendalWriteOptions, cancel *opendalCancelToken) (*opendalPresignedRequest, error) {
	bytePath, err := BytePtrFromString(path)
	if err != nil {
		return nil, err
	}
	var req *opendalPresignedRequest
	e := ffi.cOperatorPresignWrite(op, bytePath, expire, opts, cancel, &req)
	runtime.KeepAlive(bytePath)
	if e != nil {
		return nil, parseError(ffi, e)
	}
	return req, nil
}

func (ffi *bindings) operatorPresignDelete(op *opendalOperator, path string, expire uint64, opts *opendalDeleteOptions, cancel *opendalCancelToken) (*opendalPresignedRequest, error) {
	bytePath, err := BytePtrFromString(path)
	if err != nil {
		return nil, err
	}
	var req *opendalPresignedRequest
	e := ffi.cOperatorPresignDelete(op, bytePath, expire, opts, cancel, &req)
	runtime.KeepAlive(bytePath)
	if e != nil {
		return nil, parseError(ffi, e)
	}
	return req, nil
}

func (ffi *bindings) operatorPresignStat(op *opendalOperator, path string, expire uint64, opts *opendalStatOptions, cancel *opendalCancelToken) (*opendalPresignedRequest, error) {
	bytePath, err := BytePtrFromString(path)
	if err != nil {
		return nil, err
	}
	var req *opendalPresignedRequest
	e := ffi.cOperatorPresignStat(op, bytePath, expire, opts, cancel, &req)
	runtime.KeepAlive(bytePath)
	if e != nil {
		return nil, parseError(ffi, e)
	}
	return req, nil
}
