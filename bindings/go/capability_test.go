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
	"reflect"
	"strings"
	"testing"
	"unsafe"
)

// The Capability methods released in v0.59.5. They must keep these exact
// signatures.
var (
	_ func(*Capability) bool = (*Capability).Stat
	_ func(*Capability) bool = (*Capability).StatWithIfMatch
	_ func(*Capability) bool = (*Capability).StatWithIfmatch
	_ func(*Capability) bool = (*Capability).StatWithIfNoneMatch
	_ func(*Capability) bool = (*Capability).StatWithIfModifiedSince
	_ func(*Capability) bool = (*Capability).StatWithIfUnmodifiedSince
	_ func(*Capability) bool = (*Capability).StatWithOverrideCacheControl
	_ func(*Capability) bool = (*Capability).StatWithOverrideContentDisposition
	_ func(*Capability) bool = (*Capability).StatWithOverrideContentType
	_ func(*Capability) bool = (*Capability).StatWithVersion
	_ func(*Capability) bool = (*Capability).Read
	_ func(*Capability) bool = (*Capability).ReadWithIfMatch
	_ func(*Capability) bool = (*Capability).ReadWithIfNoneMatch
	_ func(*Capability) bool = (*Capability).ReadWithOverrideCacheControl
	_ func(*Capability) bool = (*Capability).ReadWithOverrideContentDisposition
	_ func(*Capability) bool = (*Capability).ReadWithOverrideContentType
	_ func(*Capability) bool = (*Capability).ReadWithIfModifiedSince
	_ func(*Capability) bool = (*Capability).ReadWithIfUnmodifiedSince
	_ func(*Capability) bool = (*Capability).ReadWithVersion
	_ func(*Capability) bool = (*Capability).Write
	_ func(*Capability) bool = (*Capability).WriteCanMulti
	_ func(*Capability) bool = (*Capability).WriteCanEmpty
	_ func(*Capability) bool = (*Capability).WriteCanAppend
	_ func(*Capability) bool = (*Capability).WriteWithContentType
	_ func(*Capability) bool = (*Capability).WriteWithContentDisposition
	_ func(*Capability) bool = (*Capability).WriteWithCacheControl
	_ func(*Capability) bool = (*Capability).WriteWithContentEncoding
	_ func(*Capability) bool = (*Capability).WriteWithIfMatch
	_ func(*Capability) bool = (*Capability).WriteWithIfNoneMatch
	_ func(*Capability) bool = (*Capability).WriteWithIfNotExists
	_ func(*Capability) bool = (*Capability).WriteWithUserMetadata
	_ func(*Capability) uint = (*Capability).WriteMultiMaxSize
	_ func(*Capability) uint = (*Capability).WriteMultiMinSize
	_ func(*Capability) uint = (*Capability).WriteTotalMaxSize
	_ func(*Capability) bool = (*Capability).CreateDir
	_ func(*Capability) bool = (*Capability).Delete
	_ func(*Capability) bool = (*Capability).DeleteWithVersion
	_ func(*Capability) bool = (*Capability).DeleteWithRecursive
	_ func(*Capability) bool = (*Capability).Copy
	_ func(*Capability) bool = (*Capability).CopyWithIfNotExists
	_ func(*Capability) bool = (*Capability).CopyWithIfMatch
	_ func(*Capability) bool = (*Capability).CopyWithSourceVersion
	_ func(*Capability) bool = (*Capability).CopyCanMulti
	_ func(*Capability) uint = (*Capability).CopyMultiMaxSize
	_ func(*Capability) uint = (*Capability).CopyMultiMinSize
	_ func(*Capability) bool = (*Capability).Rename
	_ func(*Capability) bool = (*Capability).List
	_ func(*Capability) bool = (*Capability).ListWithLimit
	_ func(*Capability) bool = (*Capability).ListWithStartAfter
	_ func(*Capability) bool = (*Capability).ListWithRecursive
	_ func(*Capability) bool = (*Capability).ListWithVersions
	_ func(*Capability) bool = (*Capability).ListWithDeleted
	_ func(*Capability) bool = (*Capability).Presign
	_ func(*Capability) bool = (*Capability).PresignRead
	_ func(*Capability) bool = (*Capability).PresignStat
	_ func(*Capability) bool = (*Capability).PresignWrite
	_ func(*Capability) bool = (*Capability).PresignDelete
	_ func(*Capability) bool = (*Capability).Shared
	_ func(*Capability) bool = (*Capability).Blocking
)

// TestNewCapabilityReadsEachFunction sets one capability at a time and checks
// that only its own field and method report it.
func TestNewCapabilityReadsEachFunction(t *testing.T) {
	info := &opendalOperatorInfo{}
	fields := reflect.TypeFor[Capability]()
	for i := range fields.NumField() {
		field := fields.Field(i)
		var want Capability
		value := reflect.NewAt(field.Type, unsafe.Pointer(reflect.ValueOf(&want).Elem().Field(i).UnsafeAddr())).Elem()
		switch field.Type.Kind() {
		case reflect.Bool:
			value.SetBool(true)
		case reflect.Uint:
			value.SetUint(uint64(i) + 1)
		default:
			t.Fatalf("unsupported capability field %s %s", field.Name, field.Type)
		}

		got := newCapability(withCapability(context.Background(), t, info, want), info)
		if *got != want {
			t.Fatalf("with only %s set, newCapability() = %+v", field.Name, *got)
		}
		method := reflect.ValueOf(got).MethodByName(strings.ToUpper(field.Name[:1]) + field.Name[1:])
		if !method.IsValid() {
			t.Fatalf("Capability has no method for field %s", field.Name)
		}
		if out := method.Call(nil)[0]; out.Interface() != value.Interface() {
			t.Fatalf("method for %s = %v, want %v", field.Name, out, value)
		}
	}
}
