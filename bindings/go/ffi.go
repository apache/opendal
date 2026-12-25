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
	"fmt"
	"sync"
	"unsafe"

	"github.com/apache/opendal/bindings/go/internal/loader"
	"github.com/ebitengine/purego"
)

const expectedABIVersion = 2

// bindings holds the native call targets shared by operators and their handles.
type bindings struct {
	metadataBindings
	optionsBindings

	cABIVersion                 func() uint32
	cCapabilitySize             func() uintptr
	cVersion                    func() *byte
	cBytesFree                  func(b *opendalBytes)
	cCancelTokenCancel          func(token *opendalCancelToken)
	cCancelTokenFree            func(token *opendalCancelToken)
	cCancelTokenIsCancelled     func(token *opendalCancelToken) bool
	cCancelTokenNew             func() *opendalCancelToken
	cCopierAbort                func(c *opendalCopier, cancel *opendalCancelToken) *opendalError
	cCopierFree                 func(c *opendalCopier)
	cCopierNext                 func(c *opendalCopier, cancel *opendalCancelToken, size *uint, hasNext *bool) *opendalError
	cDeleterDelete              func(d *opendalDeleter, path *byte, opts *opendalDeleteOptions, cancel *opendalCancelToken) *opendalError
	cDeleterDeleteMany          func(d *opendalDeleter, paths **byte, pathsLen uint, cancel *opendalCancelToken) *opendalError
	cDeleterFlush               func(d *opendalDeleter, cancel *opendalCancelToken) *opendalError
	cDeleterFree                func(d *opendalDeleter)
	cEntryFree                  func(e *opendalEntry)
	cEntryMetadata              func(e *opendalEntry) *opendalMetadata
	cEntryName                  func(e *opendalEntry) *byte
	cEntryPath                  func(e *opendalEntry) *byte
	cErrorFree                  func(e *opendalError)
	cListerFree                 func(l *opendalLister)
	cListerNext                 func(l *opendalLister, cancel *opendalCancelToken, entry **opendalEntry) *opendalError
	cOperatorCheck              func(op *opendalOperator, cancel *opendalCancelToken) *opendalError
	cOperatorCopier             func(op *opendalOperator, src, dest *byte, opts *opendalCopyOptions, cancel *opendalCancelToken, copier **opendalCopier) *opendalError
	cOperatorCopy               func(op *opendalOperator, src, dest *byte, opts *opendalCopyOptions, cancel *opendalCancelToken) *opendalError
	cOperatorCreateDir          func(op *opendalOperator, path *byte, cancel *opendalCancelToken) *opendalError
	cOperatorDelete             func(op *opendalOperator, path *byte, opts *opendalDeleteOptions, cancel *opendalCancelToken) *opendalError
	cOperatorDeleter            func(op *opendalOperator, opts *opendalDeleterOptions, cancel *opendalCancelToken, deleter **opendalDeleter) *opendalError
	cOperatorFree               func(op *opendalOperator)
	cOperatorInfoFree           func(info *opendalOperatorInfo)
	cOperatorInfoGetCapability  func(info *opendalOperatorInfo, cap *opendalCapability, capacity uintptr) uintptr
	cOperatorInfoGetHints       func(info *opendalOperatorInfo) uint64
	cOperatorInfoGetName        func(info *opendalOperatorInfo) *byte
	cOperatorInfoGetRoot        func(info *opendalOperatorInfo) *byte
	cOperatorInfoGetScheme      func(info *opendalOperatorInfo) *byte
	cOperatorInfoNew            func(op *opendalOperator) *opendalOperatorInfo
	cOperatorIsExist            func(op *opendalOperator, path *byte, cancel *opendalCancelToken, isExist *bool) *opendalError
	cOperatorLayersAddRetry     func(layers *operatorLayers, jitter bool, factor float32, minDelayNS, maxDelayNS, maxTimes uint64)
	cOperatorLayersAddTimeout   func(layers *operatorLayers, timeoutNS, ioTimeoutNS uint64)
	cOperatorLayersFree         func(layers *operatorLayers)
	cOperatorLayersNew          func() *operatorLayers
	cOperatorListWith           func(op *opendalOperator, path *byte, opts *opendalListOptions, cancel *opendalCancelToken, lister **opendalLister) *opendalError
	cOperatorNewWithLayers      func(scheme *byte, opts *operatorOptions, layers *operatorLayers, op **opendalOperator) *opendalError
	cOperatorOptionsFree        func(opts *operatorOptions)
	cOperatorOptionsNew         func() *operatorOptions
	cOperatorOptionsSet         func(opts *operatorOptions, key, value *byte)
	cOperatorPresignDelete      func(op *opendalOperator, path *byte, expire uint64, opts *opendalDeleteOptions, cancel *opendalCancelToken, req **opendalPresignedRequest) *opendalError
	cOperatorPresignRead        func(op *opendalOperator, path *byte, expire uint64, opts *opendalReadOptions, cancel *opendalCancelToken, req **opendalPresignedRequest) *opendalError
	cOperatorPresignStat        func(op *opendalOperator, path *byte, expire uint64, opts *opendalStatOptions, cancel *opendalCancelToken, req **opendalPresignedRequest) *opendalError
	cOperatorPresignWrite       func(op *opendalOperator, path *byte, expire uint64, opts *opendalWriteOptions, cancel *opendalCancelToken, req **opendalPresignedRequest) *opendalError
	cOperatorRead               func(op *opendalOperator, path *byte, opts *opendalReadOptions, cancel *opendalCancelToken, data *opendalBytes) *opendalError
	cOperatorReader             func(op *opendalOperator, path *byte, opts *opendalReaderOptions, cancel *opendalCancelToken, reader **opendalReader) *opendalError
	cOperatorRename             func(op *opendalOperator, src, dest *byte, opts *opendalRenameOptions, cancel *opendalCancelToken) *opendalError
	cOperatorRestore            func(op *opendalOperator, path *byte, opts *opendalRestoreOptions, cancel *opendalCancelToken) *opendalError
	cOperatorStat               func(op *opendalOperator, path *byte, opts *opendalStatOptions, cancel *opendalCancelToken, meta **opendalMetadata) *opendalError
	cOperatorWriteWithMetadata  func(op *opendalOperator, path *byte, bytes *opendalBytes, opts *opendalWriteOptions, cancel *opendalCancelToken, meta **opendalMetadata) *opendalError
	cOperatorWriter             func(op *opendalOperator, path *byte, opts *opendalWriteOptions, cancel *opendalCancelToken, writer **opendalWriter) *opendalError
	cPresignedRequestFree       func(req *opendalPresignedRequest)
	cPresignedRequestHeaders    func(req *opendalPresignedRequest) *opendalHttpHeaderPair
	cPresignedRequestHeadersLen func(req *opendalPresignedRequest) uintptr
	cPresignedRequestMethod     func(req *opendalPresignedRequest) *byte
	cPresignedRequestUri        func(req *opendalPresignedRequest) *byte
	cReaderFree                 func(r *opendalReader)
	cReaderRead                 func(r *opendalReader, buf *byte, length uint, cancel *opendalCancelToken, size *uint) *opendalError
	cReaderSeek                 func(r *opendalReader, offset int64, whence int32, cancel *opendalCancelToken, pos *uint64) *opendalError
	cStringFree                 func(ptr *byte)
	cWriterAbort                func(w *opendalWriter, cancel *opendalCancelToken) *opendalError
	cWriterCloseWithMetadata    func(w *opendalWriter, cancel *opendalCancelToken, meta **opendalMetadata) *opendalError
	cWriterFree                 func(w *opendalWriter)
	cWriterWrite                func(w *opendalWriter, bytes *opendalBytes, cancel *opendalCancelToken, size *uint) *opendalError
}

// Cache both success and failure for the process lifetime. The loader keeps
// the native handle open so that bound functions and child handles stay live.
var processBindings = sync.OnceValues(loadBindings)

func loadBindings() (*bindings, error) {
	library, err := loader.Open()
	if err != nil {
		return nil, err
	}

	ffi := new(bindings)
	if err := registerSymbols(library, ffi.abiSymbols()); err != nil {
		return nil, err
	}
	if version := ffi.cABIVersion(); version != expectedABIVersion {
		return nil, fmt.Errorf("OpenDAL C library %q ABI version %d, want %d", library.Path(), version, expectedABIVersion)
	}
	if size, want := ffi.cCapabilitySize(), unsafe.Sizeof(opendalCapability{}); size < want {
		return nil, fmt.Errorf("OpenDAL C library %q capability size %d, want at least %d", library.Path(), size, want)
	}
	if err := registerSymbols(library, ffi.operationSymbols()); err != nil {
		return nil, err
	}
	return ffi, nil
}

type ffiSymbol struct {
	name   string
	target any
}

func registerSymbols(library loader.Library, symbols []ffiSymbol) error {
	for _, symbol := range symbols {
		address, err := library.Lookup(symbol.name)
		if err != nil {
			return err
		}
		purego.RegisterFunc(symbol.target, address)
	}
	return nil
}

func (ffi *bindings) abiSymbols() []ffiSymbol {
	return []ffiSymbol{
		{"opendal_c_abi_version", &ffi.cABIVersion},
		{"opendal_c_capability_size", &ffi.cCapabilitySize},
		{"opendal_c_version", &ffi.cVersion},
	}
}

func (ffi *bindings) operationSymbols() []ffiSymbol {
	symbols := []ffiSymbol{
		{"opendal_bytes_free", &ffi.cBytesFree},
		{"opendal_cancel_token_cancel", &ffi.cCancelTokenCancel},
		{"opendal_cancel_token_free", &ffi.cCancelTokenFree},
		{"opendal_cancel_token_is_cancelled", &ffi.cCancelTokenIsCancelled},
		{"opendal_cancel_token_new", &ffi.cCancelTokenNew},
		{"opendal_copier_abort_with_cancel", &ffi.cCopierAbort},
		{"opendal_copier_free", &ffi.cCopierFree},
		{"opendal_copier_next_with_cancel", &ffi.cCopierNext},
		{"opendal_deleter_delete_with_cancel", &ffi.cDeleterDelete},
		{"opendal_deleter_delete_many_with_cancel", &ffi.cDeleterDeleteMany},
		{"opendal_deleter_flush_with_cancel", &ffi.cDeleterFlush},
		{"opendal_deleter_free", &ffi.cDeleterFree},
		{"opendal_entry_free", &ffi.cEntryFree},
		{"opendal_entry_metadata", &ffi.cEntryMetadata},
		{"opendal_entry_name", &ffi.cEntryName},
		{"opendal_entry_path", &ffi.cEntryPath},
		{"opendal_error_free", &ffi.cErrorFree},
		{"opendal_lister_free", &ffi.cListerFree},
		{"opendal_lister_next_with_cancel", &ffi.cListerNext},
		{"opendal_operator_check_with_cancel", &ffi.cOperatorCheck},
		{"opendal_operator_copier_with_cancel", &ffi.cOperatorCopier},
		{"opendal_operator_copy_with_cancel", &ffi.cOperatorCopy},
		{"opendal_operator_create_dir_with_cancel", &ffi.cOperatorCreateDir},
		{"opendal_operator_delete_with_cancel", &ffi.cOperatorDelete},
		{"opendal_operator_deleter_with_options", &ffi.cOperatorDeleter},
		{"opendal_operator_free", &ffi.cOperatorFree},
		{"opendal_operator_info_free", &ffi.cOperatorInfoFree},
		{"opendal_operator_info_get_capability", &ffi.cOperatorInfoGetCapability},
		{"opendal_operator_info_get_hints", &ffi.cOperatorInfoGetHints},
		{"opendal_operator_info_get_name", &ffi.cOperatorInfoGetName},
		{"opendal_operator_info_get_root", &ffi.cOperatorInfoGetRoot},
		{"opendal_operator_info_get_scheme", &ffi.cOperatorInfoGetScheme},
		{"opendal_operator_info_new", &ffi.cOperatorInfoNew},
		{"opendal_operator_exists_with_cancel", &ffi.cOperatorIsExist},
		{"opendal_operator_layers_add_retry", &ffi.cOperatorLayersAddRetry},
		{"opendal_operator_layers_add_timeout", &ffi.cOperatorLayersAddTimeout},
		{"opendal_operator_layers_free", &ffi.cOperatorLayersFree},
		{"opendal_operator_layers_new", &ffi.cOperatorLayersNew},
		{"opendal_operator_list_with_cancel", &ffi.cOperatorListWith},
		{"opendal_operator_new_with_layers", &ffi.cOperatorNewWithLayers},
		{"opendal_operator_options_free", &ffi.cOperatorOptionsFree},
		{"opendal_operator_options_new", &ffi.cOperatorOptionsNew},
		{"opendal_operator_options_set", &ffi.cOperatorOptionsSet},
		{"opendal_operator_presign_delete_with_cancel", &ffi.cOperatorPresignDelete},
		{"opendal_operator_presign_read_with_cancel", &ffi.cOperatorPresignRead},
		{"opendal_operator_presign_stat_with_cancel", &ffi.cOperatorPresignStat},
		{"opendal_operator_presign_write_with_cancel", &ffi.cOperatorPresignWrite},
		{"opendal_operator_read_with_cancel", &ffi.cOperatorRead},
		{"opendal_operator_reader_with_cancel", &ffi.cOperatorReader},
		{"opendal_operator_rename_with_options_and_cancel", &ffi.cOperatorRename},
		{"opendal_operator_restore_with_cancel", &ffi.cOperatorRestore},
		{"opendal_operator_stat_with_cancel", &ffi.cOperatorStat},
		{"opendal_operator_write_with_cancel", &ffi.cOperatorWriteWithMetadata},
		{"opendal_operator_writer_with_cancel", &ffi.cOperatorWriter},
		{"opendal_presigned_request_free", &ffi.cPresignedRequestFree},
		{"opendal_presigned_request_headers", &ffi.cPresignedRequestHeaders},
		{"opendal_presigned_request_headers_len", &ffi.cPresignedRequestHeadersLen},
		{"opendal_presigned_request_method", &ffi.cPresignedRequestMethod},
		{"opendal_presigned_request_uri", &ffi.cPresignedRequestUri},
		{"opendal_reader_free", &ffi.cReaderFree},
		{"opendal_reader_read_with_cancel", &ffi.cReaderRead},
		{"opendal_reader_seek_with_cancel", &ffi.cReaderSeek},
		{"opendal_string_free", &ffi.cStringFree},
		{"opendal_writer_abort_with_cancel", &ffi.cWriterAbort},
		{"opendal_writer_close_with_cancel", &ffi.cWriterCloseWithMetadata},
		{"opendal_writer_free", &ffi.cWriterFree},
		{"opendal_writer_write_with_cancel", &ffi.cWriterWrite},
	}
	symbols = append(symbols, ffi.metadataBindings.symbols()...)
	return append(symbols, ffi.optionsBindings.symbols()...)
}
