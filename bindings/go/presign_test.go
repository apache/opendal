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
	"errors"
	"slices"
	"testing"
	"time"
)

func TestPresignExpireSeconds(t *testing.T) {
	invalid := []time.Duration{-time.Second, -time.Nanosecond, time.Millisecond, 999 * time.Millisecond}
	for _, expire := range invalid {
		if _, err := presignExpireSeconds(expire); err == nil {
			t.Fatalf("presignExpireSeconds(%v) succeeded, want error", expire)
		}
	}

	valid := []struct {
		expire time.Duration
		want   uint64
	}{
		{0, 0},
		{time.Second, 1},
		{1500 * time.Millisecond, 1},
		{5 * time.Minute, 300},
	}
	for _, tc := range valid {
		got, err := presignExpireSeconds(tc.expire)
		if err != nil {
			t.Fatalf("presignExpireSeconds(%v) failed: %v", tc.expire, err)
		}
		if got != tc.want {
			t.Fatalf("presignExpireSeconds(%v) = %d, want %d", tc.expire, got, tc.want)
		}
	}
}

func TestBuildPresignedRequest(t *testing.T) {
	sentinel := errors.New("presign failed")
	op := &Operator{ffi: &bindings{
		cPresignedRequestFree: func(*opendalPresignedRequest) {
			t.Fatal("cPresignedRequestFree must not be called on error or nil request")
		},
	}}

	if _, err := op.buildPresignedRequest(nil, sentinel); !errors.Is(err, sentinel) {
		t.Fatalf("buildPresignedRequest(nil, sentinel) = %v, want %v", err, sentinel)
	}
	if _, err := op.buildPresignedRequest(nil, nil); err == nil {
		t.Fatal("buildPresignedRequest(nil, nil) succeeded, want error")
	}

	nativeReq := &opendalPresignedRequest{}
	method := mustBytePtrFromString(t, "PUT")
	uri := mustBytePtrFromString(t, "https://example.com/object?sig=1")
	headers := []opendalHttpHeaderPair{
		{key: mustBytePtrFromString(t, "X-Test"), value: mustBytePtrFromString(t, "one")},
		{key: mustBytePtrFromString(t, ""), value: mustBytePtrFromString(t, "ignored")},
		{key: mustBytePtrFromString(t, "X-Test"), value: mustBytePtrFromString(t, "two")},
	}
	freed := 0
	op.ffi = &bindings{
		cPresignedRequestFree: func(req *opendalPresignedRequest) {
			if req != nativeReq {
				t.Fatalf("freed unexpected presigned request: %p", req)
			}
			freed++
		},
		cPresignedRequestMethod:     func(*opendalPresignedRequest) *byte { return method },
		cPresignedRequestUri:        func(*opendalPresignedRequest) *byte { return uri },
		cPresignedRequestHeaders:    func(*opendalPresignedRequest) *opendalHttpHeaderPair { return &headers[0] },
		cPresignedRequestHeadersLen: func(*opendalPresignedRequest) uintptr { return uintptr(len(headers)) },
	}

	req, err := op.buildPresignedRequest(nativeReq, nil)
	if err != nil {
		t.Fatalf("buildPresignedRequest failed: %v", err)
	}
	if freed != 1 {
		t.Fatalf("cPresignedRequestFree called %d times, want 1", freed)
	}
	if req.Method != "PUT" {
		t.Fatalf("Method = %q, want PUT", req.Method)
	}
	if req.URL.String() != "https://example.com/object?sig=1" {
		t.Fatalf("URL = %q, want https://example.com/object?sig=1", req.URL.String())
	}
	if got := req.Header.Values("X-Test"); !slices.Equal(got, []string{"one", "two"}) {
		t.Fatalf("Header.Values(X-Test) = %v, want [one two]", got)
	}

	invalidURI := mustBytePtrFromString(t, "://bad-url")
	op.ffi.cPresignedRequestUri = func(*opendalPresignedRequest) *byte { return invalidURI }
	if _, err := op.buildPresignedRequest(nativeReq, nil); err == nil {
		t.Fatal("buildPresignedRequest with invalid URI succeeded, want error")
	}
	if freed != 2 {
		t.Fatalf("cPresignedRequestFree called %d times after error, want 2", freed)
	}
}
