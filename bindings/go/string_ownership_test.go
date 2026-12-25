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
	"net/http"
	"testing"
	"time"
	"unsafe"
)

func TestCopyCStringAndFreeNil(t *testing.T) {
	var freed int
	freeCString := func(*byte) {
		freed++
	}

	got := copyCStringAndFree(nil, freeCString)
	if got != "" {
		t.Fatalf("copyCStringAndFree(nil) = %q, want empty string", got)
	}
	if freed != 0 {
		t.Fatalf("copyCStringAndFree(nil) freed %d pointers, want 0", freed)
	}
}

func TestOperatorInfoSnapshotsAndFreesNativeData(t *testing.T) {
	var freed []*byte
	freeCString := func(ptr *byte) {
		freed = append(freed, ptr)
	}

	schemePtr := mustBytePtrFromString(t, "memory")
	rootPtr := mustBytePtrFromString(t, "/tmp/")
	namePtr := mustBytePtrFromString(t, "namespace")
	infoInner := &opendalOperatorInfo{}
	infoFreed := 0
	capabilityCalls, hintCalls := 0, 0

	ffi := &bindings{}
	ffi.cStringFree = freeCString
	ffi.cOperatorInfoNew = func(op *opendalOperator) *opendalOperatorInfo {
		if op == nil {
			t.Fatal("Info() passed nil operator")
		}
		return infoInner
	}
	ffi.cOperatorInfoFree = func(info *opendalOperatorInfo) {
		if info != infoInner {
			t.Fatalf("Info() freed unexpected operator info: %p", info)
		}
		infoFreed++
	}
	ffi.cOperatorInfoGetScheme = func(info *opendalOperatorInfo) *byte {
		assertOperatorInfoPointer(t, infoInner, info)
		return schemePtr
	}
	ffi.cOperatorInfoGetRoot = func(info *opendalOperatorInfo) *byte {
		assertOperatorInfoPointer(t, infoInner, info)
		return rootPtr
	}
	ffi.cOperatorInfoGetName = func(info *opendalOperatorInfo) *byte {
		assertOperatorInfoPointer(t, infoInner, info)
		return namePtr
	}
	ffi.cOperatorInfoGetCapability = func(info *opendalOperatorInfo, cap *opendalCapability, capacity uintptr) uintptr {
		assertOperatorInfoPointer(t, infoInner, info)
		capabilityCalls++
		if cap == nil || capacity != 72 {
			t.Fatalf("Info() capability buffer = %p, %d bytes, want non-nil, 72 bytes", cap, capacity)
		}
		*cap = opendalCapability{
			structSize:        72,
			flags:             [2]uint64{1}, // ABI v2 places stat at bit zero.
			writeMultiMaxSize: 5 << 30,
		}
		return 80 // A library with a larger snapshot can still fill this prefix.
	}
	ffi.cOperatorInfoGetHints = func(info *opendalOperatorInfo) uint64 {
		assertOperatorInfoPointer(t, infoInner, info)
		hintCalls++
		return 1 // ABI v2 places shared at bit zero of the separate mask.
	}

	op := &Operator{
		ffi:   ffi,
		inner: &opendalOperator{},
	}

	info := op.Info()
	if info.GetScheme() != "memory" {
		t.Fatalf("Info().GetScheme() = %q, want memory", info.GetScheme())
	}
	if info.GetRoot() != "/tmp/" {
		t.Fatalf("Info().GetRoot() = %q, want /tmp/", info.GetRoot())
	}
	if info.GetName() != "namespace" {
		t.Fatalf("Info().GetName() = %q, want namespace", info.GetName())
	}
	if !info.GetCapability().Stat() {
		t.Fatal("Info().GetCapability().Stat() = false, want true")
	}
	if size := info.GetCapability().WriteMultiMaxSize(); size != 5<<30 {
		t.Fatalf("write multipart limit = %d, want 5 GiB", size)
	}
	if !info.GetHints().Shared() || info.GetHints().DirStat() {
		t.Fatalf("unexpected hints: shared=%v dir_stat=%v", info.GetHints().Shared(), info.GetHints().DirStat())
	}
	if capabilityCalls != 1 || hintCalls != 1 || infoFreed != 1 {
		t.Fatalf("Info() native calls: capability=%d hints=%d free=%d, want one each", capabilityCalls, hintCalls, infoFreed)
	}
	assertFreedPointers(t, freed, schemePtr, rootPtr, namePtr)
}

func TestNewEntryCopiesAndFreesOwnedStrings(t *testing.T) {
	var freed []*byte
	freeCString := func(ptr *byte) {
		freed = append(freed, ptr)
	}

	namePtr := mustBytePtrFromString(t, "file.txt")
	pathPtr := mustBytePtrFromString(t, "dir/file.txt")
	entryInner := &opendalEntry{}
	entryFreed := 0

	ffi := &bindings{}
	ffi.cStringFree = freeCString
	ffi.cEntryFree = func(entry *opendalEntry) {
		if entry != entryInner {
			t.Fatalf("newEntry() freed unexpected entry: %p", entry)
		}
		entryFreed++
	}
	ffi.cEntryName = func(entry *opendalEntry) *byte {
		assertEntryPointer(t, entryInner, entry)
		return namePtr
	}
	ffi.cEntryPath = func(entry *opendalEntry) *byte {
		assertEntryPointer(t, entryInner, entry)
		return pathPtr
	}

	// Mock the metadata path exercised by newEntry()
	metaInner := &opendalMetadata{}
	metaFreed := 0
	ffi.cEntryMetadata = func(e *opendalEntry) *opendalMetadata {
		if e != entryInner {
			t.Fatalf("ffiEntryMetadata called with unexpected entry")
		}
		return metaInner
	}
	ffi.cMetadataFree = func(m *opendalMetadata) {
		if m != metaInner {
			t.Fatalf("metadata freed unexpected pointer: %p", m)
		}
		metaFreed++
	}
	ffi.cMetaCacheControl = func(m *opendalMetadata) *byte {
		assertMetadataPointer(t, metaInner, m)
		return nil
	}
	ffi.cMetaContentDisposition = func(m *opendalMetadata) *byte {
		assertMetadataPointer(t, metaInner, m)
		return nil
	}
	ffi.cMetaContentEncoding = func(m *opendalMetadata) *byte {
		assertMetadataPointer(t, metaInner, m)
		return nil
	}
	ffi.cMetaContentLanguage = func(m *opendalMetadata) *byte {
		assertMetadataPointer(t, metaInner, m)
		return nil
	}
	ffi.cMetaContentLength = func(m *opendalMetadata) uint64 {
		assertMetadataPointer(t, metaInner, m)
		return 4096
	}
	ffi.cMetaContentMD5 = func(m *opendalMetadata) *byte {
		assertMetadataPointer(t, metaInner, m)
		return nil
	}
	contentType := mustBytePtrFromString(t, "text/plain")
	ffi.cMetaContentType = func(m *opendalMetadata) *byte {
		assertMetadataPointer(t, metaInner, m)
		return contentType
	}
	ffi.cMetaETag = func(m *opendalMetadata) *byte {
		assertMetadataPointer(t, metaInner, m)
		return nil
	}
	ffi.cMetaIsCurrent = func(m *opendalMetadata) uint8 {
		assertMetadataPointer(t, metaInner, m)
		return 2
	}
	ffi.cMetaIsDeleted = func(m *opendalMetadata) bool {
		assertMetadataPointer(t, metaInner, m)
		return false
	}
	ffi.cMetaIsFile = func(m *opendalMetadata) bool {
		assertMetadataPointer(t, metaInner, m)
		return true
	}
	ffi.cMetaIsDir = func(m *opendalMetadata) bool {
		assertMetadataPointer(t, metaInner, m)
		return false
	}
	ffi.cMetaLastModified = func(m *opendalMetadata) int64 {
		assertMetadataPointer(t, metaInner, m)
		return 1700000000000
	}
	ffi.cMetaMode = func(m *opendalMetadata) uint8 {
		assertMetadataPointer(t, metaInner, m)
		return uint8(EntryModeFile)
	}
	ffi.cMetaVersion = func(m *opendalMetadata) *byte {
		assertMetadataPointer(t, metaInner, m)
		return nil
	}
	ffi.cMetaChecksum = func(*opendalMetadata, *opendalBytes) *byte { return nil }
	ffi.cMetaUserMetadata = func(m *opendalMetadata) *opendalMetadataUserMetadata {
		assertMetadataPointer(t, metaInner, m)
		return nil
	}

	entry := newEntry(ffi, entryInner)
	if entry.Name() != "file.txt" {
		t.Fatalf("newEntry().Name() = %q, want file.txt", entry.Name())
	}
	if entry.Path() != "dir/file.txt" {
		t.Fatalf("newEntry().Path() = %q, want dir/file.txt", entry.Path())
	}
	if entryFreed != 1 {
		t.Fatalf("newEntry() freed entry %d times, want 1", entryFreed)
	}
	assertFreedPointers(t, freed, namePtr, pathPtr, contentType)

	// Verify Metadata() support
	meta := entry.Metadata()
	if meta == nil {
		t.Fatal("newEntry().Metadata() returned nil, expected non-nil")
	}
	if meta.ContentLength() != 4096 {
		t.Fatalf("Metadata().ContentLength() = %d, want 4096", meta.ContentLength())
	}
	if !meta.IsFile() {
		t.Fatal("Metadata().IsFile() = false, want true")
	}
	if meta.IsDir() {
		t.Fatal("Metadata().IsDir() = true, want false")
	}
	if meta.LastModified().UnixMilli() != 1700000000000 {
		t.Fatalf("Metadata().LastModified().UnixMilli() = %d, want 1700000000000", meta.LastModified().UnixMilli())
	}
	if meta.Mode() != EntryModeFile {
		t.Fatalf("Metadata().Mode() = %d, want %d", meta.Mode(), EntryModeFile)
	}
	if contentType, ok := meta.ContentType(); !ok || contentType != "text/plain" {
		t.Fatalf("Metadata().ContentType() = %q, %v, want text/plain, true", contentType, ok)
	}
	if _, ok := meta.CacheControl(); ok {
		t.Fatal("Metadata().CacheControl() ok = true, want false")
	}
	if metaFreed != 1 {
		t.Fatalf("newEntry() freed metadata %d times, want 1", metaFreed)
	}
}

func TestNewMetadataCopiesAllFieldsAndFreesOwnedValues(t *testing.T) {
	var freed []*byte
	freeCString := func(ptr *byte) {
		freed = append(freed, ptr)
	}

	cacheControlPtr := mustBytePtrFromString(t, "max-age=60")
	contentDispositionPtr := mustBytePtrFromString(t, "attachment")
	contentEncodingPtr := mustBytePtrFromString(t, "gzip")
	contentLanguagePtr := mustBytePtrFromString(t, "en-US")
	contentMD5Ptr := mustBytePtrFromString(t, "1B2M2Y8AsgTpgAmY7PhCfg==")
	contentTypePtr := mustBytePtrFromString(t, "application/json")
	etagPtr := mustBytePtrFromString(t, `"etag"`)
	versionPtr := mustBytePtrFromString(t, "v42")

	metadataInner := &opendalMetadata{}
	userMetadataInner := &opendalMetadataUserMetadata{}
	pairs := []opendalMetadataUserMetadataPair{
		{key: mustBytePtrFromString(t, "foo"), value: mustBytePtrFromString(t, "bar")},
		{key: mustBytePtrFromString(t, "empty"), value: mustBytePtrFromString(t, "")},
	}
	metadataFreed := 0
	userMetadataFreed := 0

	ffi := &bindings{}
	ffi.cStringFree = freeCString
	ffi.cMetadataFree = func(m *opendalMetadata) {
		assertMetadataPointer(t, metadataInner, m)
		metadataFreed++
	}
	ffi.cMetaCacheControl = metadataStringFunc(t, metadataInner, cacheControlPtr)
	ffi.cMetaContentDisposition = metadataStringFunc(t, metadataInner, contentDispositionPtr)
	ffi.cMetaContentEncoding = metadataStringFunc(t, metadataInner, contentEncodingPtr)
	ffi.cMetaContentLanguage = metadataStringFunc(t, metadataInner, contentLanguagePtr)
	ffi.cMetaContentLength = func(m *opendalMetadata) uint64 {
		assertMetadataPointer(t, metadataInner, m)
		return 4096
	}
	ffi.cMetaContentMD5 = metadataStringFunc(t, metadataInner, contentMD5Ptr)
	ffi.cMetaContentType = metadataStringFunc(t, metadataInner, contentTypePtr)
	ffi.cMetaETag = metadataStringFunc(t, metadataInner, etagPtr)
	ffi.cMetaIsCurrent = func(m *opendalMetadata) uint8 {
		assertMetadataPointer(t, metadataInner, m)
		return 1
	}
	ffi.cMetaIsDeleted = func(m *opendalMetadata) bool {
		assertMetadataPointer(t, metadataInner, m)
		return true
	}
	ffi.cMetaIsFile = func(m *opendalMetadata) bool {
		assertMetadataPointer(t, metadataInner, m)
		return false
	}
	ffi.cMetaIsDir = func(m *opendalMetadata) bool {
		assertMetadataPointer(t, metadataInner, m)
		return true
	}
	ffi.cMetaLastModified = func(m *opendalMetadata) int64 {
		assertMetadataPointer(t, metadataInner, m)
		return 1700000000000
	}
	ffi.cMetaMode = func(m *opendalMetadata) uint8 {
		assertMetadataPointer(t, metadataInner, m)
		return uint8(EntryModeDir)
	}
	ffi.cMetaVersion = metadataStringFunc(t, metadataInner, versionPtr)
	ffi.cMetaUserMetadataPairs = func(m *opendalMetadataUserMetadata) *opendalMetadataUserMetadataPair {
		assertUserMetadataPointer(t, userMetadataInner, m)
		return &pairs[0]
	}
	ffi.cMetaUserMetadataLen = func(m *opendalMetadataUserMetadata) uintptr {
		assertUserMetadataPointer(t, userMetadataInner, m)
		return uintptr(len(pairs))
	}
	ffi.cMetaUserMetadataFree = func(m *opendalMetadataUserMetadata) {
		assertUserMetadataPointer(t, userMetadataInner, m)
		userMetadataFreed++
	}
	ffi.cMetaChecksum = func(*opendalMetadata, *opendalBytes) *byte { return nil }
	ffi.cMetaUserMetadata = func(m *opendalMetadata) *opendalMetadataUserMetadata {
		assertMetadataPointer(t, metadataInner, m)
		return userMetadataInner
	}

	meta := newMetadata(ffi, metadataInner)
	assertOptionalString(t, "CacheControl", meta.CacheControl, "max-age=60")
	assertOptionalString(t, "ContentDisposition", meta.ContentDisposition, "attachment")
	assertOptionalString(t, "ContentEncoding", meta.ContentEncoding, "gzip")
	assertOptionalString(t, "ContentLanguage", meta.ContentLanguage, "en-US")
	assertOptionalString(t, "ContentMD5", meta.ContentMD5, "1B2M2Y8AsgTpgAmY7PhCfg==")
	assertOptionalString(t, "ContentType", meta.ContentType, "application/json")
	assertOptionalString(t, "ETag", meta.ETag, `"etag"`)
	assertOptionalString(t, "Version", meta.Version, "v42")
	if meta.ContentLength() != 4096 {
		t.Fatalf("ContentLength() = %d, want 4096", meta.ContentLength())
	}
	current, ok := meta.IsCurrent()
	if !ok || !current {
		t.Fatalf("IsCurrent() = %v, %v, want true, true", current, ok)
	}
	if !meta.IsDeleted() {
		t.Fatal("IsDeleted() = false, want true")
	}
	if meta.IsFile() {
		t.Fatal("IsFile() = true, want false")
	}
	if !meta.IsDir() {
		t.Fatal("IsDir() = false, want true")
	}
	if meta.LastModified().UnixMilli() != 1700000000000 {
		t.Fatalf("LastModified().UnixMilli() = %d, want 1700000000000", meta.LastModified().UnixMilli())
	}
	if meta.LastModified().Location() != time.UTC {
		t.Fatalf("LastModified().Location() = %v, want UTC", meta.LastModified().Location())
	}
	if meta.Mode() != EntryModeDir {
		t.Fatalf("Mode() = %d, want %d", meta.Mode(), EntryModeDir)
	}
	assertStringMap(t, meta.UserMetadata(), map[string]string{"foo": "bar", "empty": ""})

	userMetadata := meta.UserMetadata()
	userMetadata["foo"] = "changed"
	assertStringMap(t, meta.UserMetadata(), map[string]string{"foo": "bar", "empty": ""})

	if metadataFreed != 1 {
		t.Fatalf("metadata freed %d times, want 1", metadataFreed)
	}
	if userMetadataFreed != 1 {
		t.Fatalf("user metadata freed %d times, want 1", userMetadataFreed)
	}
	assertFreedPointers(t, freed, cacheControlPtr, contentMD5Ptr, contentTypePtr, contentEncodingPtr, contentLanguagePtr, etagPtr, contentDispositionPtr, versionPtr)
}

func TestNewMetadataOptionalValuesCanBeAbsent(t *testing.T) {
	metadataInner := &opendalMetadata{}
	metadataFreed := 0

	ffi := &bindings{}
	ffi.cMetadataFree = func(m *opendalMetadata) {
		assertMetadataPointer(t, metadataInner, m)
		metadataFreed++
	}
	ffi.cMetaCacheControl = func(m *opendalMetadata) *byte {
		assertMetadataPointer(t, metadataInner, m)
		return nil
	}
	ffi.cMetaContentDisposition = func(m *opendalMetadata) *byte {
		assertMetadataPointer(t, metadataInner, m)
		return nil
	}
	ffi.cMetaContentEncoding = func(m *opendalMetadata) *byte {
		assertMetadataPointer(t, metadataInner, m)
		return nil
	}
	ffi.cMetaContentLanguage = func(m *opendalMetadata) *byte {
		assertMetadataPointer(t, metadataInner, m)
		return nil
	}
	ffi.cMetaContentLength = func(m *opendalMetadata) uint64 {
		assertMetadataPointer(t, metadataInner, m)
		return 0
	}
	ffi.cMetaContentMD5 = func(m *opendalMetadata) *byte {
		assertMetadataPointer(t, metadataInner, m)
		return nil
	}
	ffi.cMetaContentType = func(m *opendalMetadata) *byte {
		assertMetadataPointer(t, metadataInner, m)
		return nil
	}
	ffi.cMetaETag = func(m *opendalMetadata) *byte {
		assertMetadataPointer(t, metadataInner, m)
		return nil
	}
	ffi.cMetaIsCurrent = func(m *opendalMetadata) uint8 {
		assertMetadataPointer(t, metadataInner, m)
		return 2
	}
	ffi.cMetaIsDeleted = func(m *opendalMetadata) bool {
		assertMetadataPointer(t, metadataInner, m)
		return false
	}
	ffi.cMetaIsFile = func(m *opendalMetadata) bool {
		assertMetadataPointer(t, metadataInner, m)
		return false
	}
	ffi.cMetaIsDir = func(m *opendalMetadata) bool {
		assertMetadataPointer(t, metadataInner, m)
		return false
	}
	ffi.cMetaLastModified = func(m *opendalMetadata) int64 {
		assertMetadataPointer(t, metadataInner, m)
		return -1
	}
	ffi.cMetaMode = func(m *opendalMetadata) uint8 {
		assertMetadataPointer(t, metadataInner, m)
		return uint8(EntryModeUnknown)
	}
	ffi.cMetaVersion = func(m *opendalMetadata) *byte {
		assertMetadataPointer(t, metadataInner, m)
		return nil
	}
	ffi.cMetaChecksum = func(*opendalMetadata, *opendalBytes) *byte { return nil }
	ffi.cMetaUserMetadata = func(m *opendalMetadata) *opendalMetadataUserMetadata {
		assertMetadataPointer(t, metadataInner, m)
		return nil
	}

	meta := newMetadata(ffi, metadataInner)
	if _, ok := meta.CacheControl(); ok {
		t.Fatal("CacheControl() ok = true, want false")
	}
	if _, ok := meta.ContentDisposition(); ok {
		t.Fatal("ContentDisposition() ok = true, want false")
	}
	if _, ok := meta.ContentEncoding(); ok {
		t.Fatal("ContentEncoding() ok = true, want false")
	}
	if _, ok := meta.ContentLanguage(); ok {
		t.Fatal("ContentLanguage() ok = true, want false")
	}
	if _, ok := meta.ContentMD5(); ok {
		t.Fatal("ContentMD5() ok = true, want false")
	}
	if _, ok := meta.ContentType(); ok {
		t.Fatal("ContentType() ok = true, want false")
	}
	if _, ok := meta.ETag(); ok {
		t.Fatal("ETag() ok = true, want false")
	}
	if _, ok := meta.Version(); ok {
		t.Fatal("Version() ok = true, want false")
	}
	if current, ok := meta.IsCurrent(); ok || current {
		t.Fatalf("IsCurrent() = %v, %v, want false, false", current, ok)
	}
	if !meta.LastModified().IsZero() {
		t.Fatalf("LastModified() = %v, want zero", meta.LastModified())
	}
	if algorithm, digest, ok := meta.Checksum(); ok || algorithm != "" || digest != nil {
		t.Fatalf("Checksum() = %q, %x, %t, want empty, nil, false", algorithm, digest, ok)
	}
	if meta.UserMetadata() != nil {
		t.Fatalf("UserMetadata() = %v, want nil", meta.UserMetadata())
	}
	if metadataFreed != 1 {
		t.Fatalf("metadata freed %d times, want 1", metadataFreed)
	}
}

func TestBoolPtrFromOptionalByte(t *testing.T) {
	if got := boolPtrFromOptionalByte(2); got != nil {
		t.Fatalf("boolPtrFromOptionalByte(2) = %v, want nil", *got)
	}
	for _, tc := range []struct {
		value uint8
		want  bool
	}{
		{value: 0, want: false},
		{value: 1, want: true},
	} {
		got := boolPtrFromOptionalByte(tc.value)
		if got == nil || *got != tc.want {
			t.Fatalf("boolPtrFromOptionalByte(%d) = %v, want %v", tc.value, got, tc.want)
		}
	}
}

func mustBytePtrFromString(t *testing.T, value string) *byte {
	t.Helper()

	ptr, err := BytePtrFromString(value)
	if err != nil {
		t.Fatalf("BytePtrFromString(%q) failed: %v", value, err)
	}
	return ptr
}

func metadataStringFunc(t *testing.T, want *opendalMetadata, ptr *byte) func(m *opendalMetadata) *byte {
	t.Helper()
	return func(m *opendalMetadata) *byte {
		assertMetadataPointer(t, want, m)
		return ptr
	}
}

func assertOptionalString(t *testing.T, name string, fn func() (string, bool), want string) {
	t.Helper()

	got, ok := fn()
	if !ok || got != want {
		t.Fatalf("%s() = %q, %v, want %q, true", name, got, ok, want)
	}
}

func assertStringMap(t *testing.T, got, want map[string]string) {
	t.Helper()

	if len(got) != len(want) {
		t.Fatalf("map length = %d, want %d: %v", len(got), len(want), got)
	}
	for key, wantValue := range want {
		if gotValue, ok := got[key]; !ok || gotValue != wantValue {
			t.Fatalf("map[%q] = %q, %v, want %q, true", key, gotValue, ok, wantValue)
		}
	}
}

func assertOperatorInfoPointer(t *testing.T, want *opendalOperatorInfo, got *opendalOperatorInfo) {
	t.Helper()

	if got != want {
		t.Fatalf("operator info getter received %p, want %p", got, want)
	}
}

func assertEntryPointer(t *testing.T, want *opendalEntry, got *opendalEntry) {
	t.Helper()

	if got != want {
		t.Fatalf("entry getter received %p, want %p", got, want)
	}
}

func assertMetadataPointer(t *testing.T, want *opendalMetadata, got *opendalMetadata) {
	t.Helper()

	if got != want {
		t.Fatalf("metadata getter received %p, want %p", got, want)
	}
}

func assertUserMetadataPointer(t *testing.T, want *opendalMetadataUserMetadata, got *opendalMetadataUserMetadata) {
	t.Helper()

	if got != want {
		t.Fatalf("user metadata getter received %p, want %p", got, want)
	}
}

func assertFreedPointers(t *testing.T, got []*byte, want ...*byte) {
	t.Helper()

	if len(got) != len(want) {
		t.Fatalf("freed %d pointers, want %d", len(got), len(want))
	}
	for i := range want {
		if got[i] != want[i] {
			t.Fatalf("freed pointer[%d] = %p, want %p", i, got[i], want[i])
		}
	}
}

func TestPresignWithoutOptionsUsesSimpleSymbols(t *testing.T) {
	ffi, reqInner, freeCount := presignTestBindings(t, "GET", "https://example.com/simple")
	opInner := &opendalOperator{}
	op := &Operator{ffi: ffi, inner: opInner}

	ffi.cOperatorPresignRead = func(op *opendalOperator, path *byte, expire uint64, opts *opendalReadOptions, _ *opendalCancelToken, out **opendalPresignedRequest) *opendalError {
		assertPresignCall(t, opInner, op, "file.txt", BytePtrToString(path), uint64(60), expire)
		if opts != nil {
			t.Fatalf("expected nil read options, got %p", opts)
		}
		*out = reqInner
		return nil
	}
	ffi.cOperatorPresignWrite = func(op *opendalOperator, path *byte, expire uint64, opts *opendalWriteOptions, _ *opendalCancelToken, out **opendalPresignedRequest) *opendalError {
		assertPresignCall(t, opInner, op, "file.txt", BytePtrToString(path), uint64(60), expire)
		if opts != nil {
			t.Fatalf("expected nil write options, got %p", opts)
		}
		*out = reqInner
		return nil
	}
	ffi.cOperatorPresignDelete = func(op *opendalOperator, path *byte, expire uint64, opts *opendalDeleteOptions, _ *opendalCancelToken, out **opendalPresignedRequest) *opendalError {
		assertPresignCall(t, opInner, op, "file.txt", BytePtrToString(path), uint64(60), expire)
		if opts != nil {
			t.Fatalf("expected nil delete options, got %p", opts)
		}
		*out = reqInner
		return nil
	}
	ffi.cOperatorPresignStat = func(op *opendalOperator, path *byte, expire uint64, opts *opendalStatOptions, _ *opendalCancelToken, out **opendalPresignedRequest) *opendalError {
		assertPresignCall(t, opInner, op, "file.txt", BytePtrToString(path), uint64(60), expire)
		if opts != nil {
			t.Fatalf("expected nil stat options, got %p", opts)
		}
		*out = reqInner
		return nil
	}

	bg := context.Background()
	for name, call := range map[string]func() (*http.Request, error){
		"read":   func() (*http.Request, error) { return op.PresignRead(bg, "file.txt", time.Minute) },
		"write":  func() (*http.Request, error) { return op.PresignWrite(bg, "file.txt", time.Minute) },
		"delete": func() (*http.Request, error) { return op.PresignDelete(bg, "file.txt", time.Minute) },
		"stat":   func() (*http.Request, error) { return op.PresignStat(bg, "file.txt", time.Minute) },
	} {
		req, err := call()
		if err != nil {
			t.Fatalf("Presign%s() failed: %v", name, err)
		}
		if req.Method != "GET" || req.URL.String() != "https://example.com/simple" {
			t.Fatalf("Presign%s() request = %s %s", name, req.Method, req.URL.String())
		}
	}
	if *freeCount != 4 {
		t.Fatalf("presigned request freed %d times, want 4", *freeCount)
	}
}

func TestPresignReadWithOptions(t *testing.T) {
	ffi, reqInner, _ := presignTestBindings(t, "GET", "https://example.com/read")
	opInner := &opendalOperator{}
	cOpts := &opendalReadOptions{}
	var version string
	var overrideContentType string
	var rangeOffset, rangeLength uint64

	ffi.cReadOptionsNew = func() *opendalReadOptions { return cOpts }
	ffi.cReadOptionsFree = func(opts *opendalReadOptions) {
		assertReadOptionsPointer(t, cOpts, opts)
	}
	ffi.cReadOptionsSetRange = func(opts *opendalReadOptions, offset, length uint64) {
		assertReadOptionsPointer(t, cOpts, opts)
		rangeOffset = offset
		rangeLength = length
	}
	ffi.cReadOptionsSetVersion = func(opts *opendalReadOptions, value *byte) {
		assertReadOptionsPointer(t, cOpts, opts)
		version = BytePtrToString(value)
	}
	ffi.cReadOptionsSetIfMatch = noopReadOptionsSetString
	ffi.cReadOptionsSetIfNoneMatch = noopReadOptionsSetString
	ffi.cReadOptionsSetOverrideContentType = func(opts *opendalReadOptions, value *byte) {
		assertReadOptionsPointer(t, cOpts, opts)
		overrideContentType = BytePtrToString(value)
	}
	ffi.cReadOptionsSetOverrideCacheControl = noopReadOptionsSetString
	ffi.cReadOptionsSetOverrideContentDisposition = noopReadOptionsSetString
	ffi.cOperatorPresignRead = func(op *opendalOperator, path *byte, expire uint64, opts *opendalReadOptions, _ *opendalCancelToken, req **opendalPresignedRequest) *opendalError {
		assertPresignCall(t, opInner, op, "file.txt", BytePtrToString(path), uint64(60), expire)
		assertReadOptionsPointer(t, cOpts, opts)
		if rangeOffset != 1 || rangeLength != 2 {
			t.Fatalf("read range = %d, %d, want 1, 2", rangeOffset, rangeLength)
		}
		if version != "v1" {
			t.Fatalf("read version = %q, want v1", version)
		}
		if overrideContentType != "text/plain" {
			t.Fatalf("read override content type = %q, want text/plain", overrideContentType)
		}
		*req = reqInner
		return nil
	}

	op := &Operator{ffi: ffi, inner: opInner}
	_, err := op.PresignRead(context.Background(), "file.txt", time.Minute,
		ReadWithRange(1, 2),
		ReadWithVersion("v1"),
		ReadWithOverrideContentType("text/plain"),
	)
	if err != nil {
		t.Fatalf("PresignRead with options failed: %v", err)
	}
}

func TestPresignWriteWithOptions(t *testing.T) {
	ffi, reqInner, _ := presignTestBindings(t, "PUT", "https://example.com/write")
	opInner := &opendalOperator{}
	cOpts := &opendalWriteOptions{}
	var contentType string
	var userMetadata map[string]string

	ffi.cWriteOptionsNew = func() *opendalWriteOptions { return cOpts }
	ffi.cWriteOptionsFree = func(opts *opendalWriteOptions) {
		assertWriteOptionsPointer(t, cOpts, opts)
	}
	ffi.cWriteOptionsSetAppend = func(opts *opendalWriteOptions, append bool) {
		assertWriteOptionsPointer(t, cOpts, opts)
	}
	ffi.cWriteOptionsSetIfNotExists = func(opts *opendalWriteOptions, ifNotExists bool) {
		assertWriteOptionsPointer(t, cOpts, opts)
	}
	ffi.cWriteOptionsSetContentType = func(opts *opendalWriteOptions, value *byte) {
		assertWriteOptionsPointer(t, cOpts, opts)
		contentType = BytePtrToString(value)
	}
	ffi.cWriteOptionsSetCacheControl = noopWriteOptionsSetString
	ffi.cWriteOptionsSetContentDisposition = noopWriteOptionsSetString
	ffi.cWriteOptionsSetContentEncoding = noopWriteOptionsSetString
	ffi.cWriteOptionsSetIfMatch = noopWriteOptionsSetString
	ffi.cWriteOptionsSetIfNoneMatch = noopWriteOptionsSetString
	ffi.cWriteOptionsSetUserMetadata = func(opts *opendalWriteOptions, pairs *opendalWriteUserMetadataPair, length uint) {
		assertWriteOptionsPointer(t, cOpts, opts)
		userMetadata = make(map[string]string, length)
		for _, pair := range unsafe.Slice(pairs, length) {
			userMetadata[BytePtrToString(pair.key)] = BytePtrToString(pair.value)
		}
	}
	ffi.cOperatorPresignWrite = func(op *opendalOperator, path *byte, expire uint64, opts *opendalWriteOptions, _ *opendalCancelToken, req **opendalPresignedRequest) *opendalError {
		assertPresignCall(t, opInner, op, "file.txt", BytePtrToString(path), uint64(60), expire)
		assertWriteOptionsPointer(t, cOpts, opts)
		if contentType != "text/plain" {
			t.Fatalf("write content type = %q, want text/plain", contentType)
		}
		if len(userMetadata) != 1 {
			t.Fatalf("write user metadata len = %d, want 1", len(userMetadata))
		}
		if got := userMetadata["foo"]; got != "bar" {
			t.Fatalf("write metadata foo = %q, want bar", got)
		}
		*req = reqInner
		return nil
	}

	op := &Operator{ffi: ffi, inner: opInner}
	_, err := op.PresignWrite(context.Background(), "file.txt", time.Minute,
		WriteWithContentType("text/plain"),
		WriteWithUserMetadata(map[string]string{"foo": "bar"}),
	)
	if err != nil {
		t.Fatalf("PresignWrite with options failed: %v", err)
	}
}

func TestPresignStatWithOptions(t *testing.T) {
	ffi, reqInner, _ := presignTestBindings(t, "HEAD", "https://example.com/stat")
	opInner := &opendalOperator{}
	cOpts := &opendalStatOptions{}
	var version string
	var overrideContentType string

	ffi.cStatOptionsNew = func() *opendalStatOptions { return cOpts }
	ffi.cStatOptionsFree = func(opts *opendalStatOptions) {
		assertStatOptionsPointer(t, cOpts, opts)
	}
	ffi.cStatOptionsSetVersion = func(opts *opendalStatOptions, value *byte) {
		assertStatOptionsPointer(t, cOpts, opts)
		version = BytePtrToString(value)
	}
	ffi.cStatOptionsSetIfMatch = noopStatOptionsSetString
	ffi.cStatOptionsSetIfNoneMatch = noopStatOptionsSetString
	ffi.cStatOptionsSetOverrideContentType = func(opts *opendalStatOptions, value *byte) {
		assertStatOptionsPointer(t, cOpts, opts)
		overrideContentType = BytePtrToString(value)
	}
	ffi.cStatOptionsSetOverrideCacheControl = noopStatOptionsSetString
	ffi.cStatOptionsSetOverrideContentDisposition = noopStatOptionsSetString
	ffi.cStatOptionsSetChecksum = func(opts *opendalStatOptions, checksum bool) {
		assertStatOptionsPointer(t, cOpts, opts)
		if checksum {
			t.Fatal("PresignStat requested a checksum by default")
		}
	}
	ffi.cOperatorPresignStat = func(op *opendalOperator, path *byte, expire uint64, opts *opendalStatOptions, _ *opendalCancelToken, req **opendalPresignedRequest) *opendalError {
		assertPresignCall(t, opInner, op, "file.txt", BytePtrToString(path), uint64(60), expire)
		assertStatOptionsPointer(t, cOpts, opts)
		if version != "v1" {
			t.Fatalf("stat version = %q, want v1", version)
		}
		if overrideContentType != "text/plain" {
			t.Fatalf("stat override content type = %q, want text/plain", overrideContentType)
		}
		*req = reqInner
		return nil
	}

	op := &Operator{ffi: ffi, inner: opInner}
	_, err := op.PresignStat(context.Background(), "file.txt", time.Minute,
		StatWithVersion("v1"),
		StatWithOverrideContentType("text/plain"),
	)
	if err != nil {
		t.Fatalf("PresignStat with options failed: %v", err)
	}
}

func TestPresignDeleteWithOptions(t *testing.T) {
	ffi, reqInner, _ := presignTestBindings(t, "DELETE", "https://example.com/delete")
	opInner := &opendalOperator{}
	cOpts := &opendalDeleteOptions{}
	var version string
	var recursive bool

	ffi.cDeleteOptionsNew = func() *opendalDeleteOptions { return cOpts }
	ffi.cDeleteOptionsFree = func(opts *opendalDeleteOptions) {
		assertDeleteOptionsPointer(t, cOpts, opts)
	}
	ffi.cDeleteOptionsSetRecursive = func(opts *opendalDeleteOptions, value bool) {
		assertDeleteOptionsPointer(t, cOpts, opts)
		recursive = value
	}
	ffi.cDeleteOptionsSetVersion = func(opts *opendalDeleteOptions, value *byte) {
		assertDeleteOptionsPointer(t, cOpts, opts)
		version = BytePtrToString(value)
	}
	ffi.cOperatorPresignDelete = func(op *opendalOperator, path *byte, expire uint64, opts *opendalDeleteOptions, _ *opendalCancelToken, req **opendalPresignedRequest) *opendalError {
		assertPresignCall(t, opInner, op, "file.txt", BytePtrToString(path), uint64(60), expire)
		assertDeleteOptionsPointer(t, cOpts, opts)
		if !recursive {
			t.Fatal("delete recursive = false, want true")
		}
		if version != "v1" {
			t.Fatalf("delete version = %q, want v1", version)
		}
		*req = reqInner
		return nil
	}

	op := &Operator{ffi: ffi, inner: opInner}
	_, err := op.PresignDelete(context.Background(), "file.txt", time.Minute,
		DeleteWithVersion("v1"),
		DeleteWithRecursive(true),
	)
	if err != nil {
		t.Fatalf("PresignDelete with options failed: %v", err)
	}
}

func presignTestBindings(t *testing.T, method, uri string) (*bindings, *opendalPresignedRequest, *int) {
	t.Helper()

	methodData, err := byteSliceFromString(method)
	if err != nil {
		t.Fatalf("byteSliceFromString(%q) failed: %v", method, err)
	}
	uriData, err := byteSliceFromString(uri)
	if err != nil {
		t.Fatalf("byteSliceFromString(%q) failed: %v", uri, err)
	}
	reqInner := &opendalPresignedRequest{}
	freeCount := 0

	ffi := &bindings{}
	ffi.cPresignedRequestMethod = func(req *opendalPresignedRequest) *byte {
		assertPresignedRequestPointer(t, reqInner, req)
		return &methodData[0]
	}
	ffi.cPresignedRequestUri = func(req *opendalPresignedRequest) *byte {
		assertPresignedRequestPointer(t, reqInner, req)
		return &uriData[0]
	}
	ffi.cPresignedRequestHeaders = func(req *opendalPresignedRequest) *opendalHttpHeaderPair {
		assertPresignedRequestPointer(t, reqInner, req)
		return nil
	}
	ffi.cPresignedRequestHeadersLen = func(req *opendalPresignedRequest) uintptr {
		assertPresignedRequestPointer(t, reqInner, req)
		return 0
	}
	ffi.cPresignedRequestFree = func(req *opendalPresignedRequest) {
		assertPresignedRequestPointer(t, reqInner, req)
		freeCount++
	}
	return ffi, reqInner, &freeCount
}

func assertPresignCall(t *testing.T, wantOp *opendalOperator, gotOp *opendalOperator, wantPath, gotPath string, wantExpire, gotExpire uint64) {
	t.Helper()
	if gotOp != wantOp {
		t.Fatalf("presign op = %p, want %p", gotOp, wantOp)
	}
	if gotPath != wantPath {
		t.Fatalf("presign path = %q, want %q", gotPath, wantPath)
	}
	if gotExpire != wantExpire {
		t.Fatalf("presign expire = %d, want %d", gotExpire, wantExpire)
	}
}

func assertPresignedRequestPointer(t *testing.T, want *opendalPresignedRequest, got *opendalPresignedRequest) {
	t.Helper()
	if got != want {
		t.Fatalf("presigned request = %p, want %p", got, want)
	}
}

func assertReadOptionsPointer(t *testing.T, want *opendalReadOptions, got *opendalReadOptions) {
	t.Helper()
	if got != want {
		t.Fatalf("read options = %p, want %p", got, want)
	}
}

func noopReadOptionsSetString(*opendalReadOptions, *byte) {}

func assertWriteOptionsPointer(t *testing.T, want *opendalWriteOptions, got *opendalWriteOptions) {
	t.Helper()
	if got != want {
		t.Fatalf("write options = %p, want %p", got, want)
	}
}

func noopWriteOptionsSetString(*opendalWriteOptions, *byte) {}

func assertStatOptionsPointer(t *testing.T, want *opendalStatOptions, got *opendalStatOptions) {
	t.Helper()
	if got != want {
		t.Fatalf("stat options = %p, want %p", got, want)
	}
}

func noopStatOptionsSetString(*opendalStatOptions, *byte) {}

func assertDeleteOptionsPointer(t *testing.T, want *opendalDeleteOptions, got *opendalDeleteOptions) {
	t.Helper()
	if got != want {
		t.Fatalf("delete options = %p, want %p", got, want)
	}
}
