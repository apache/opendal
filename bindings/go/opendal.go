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

// Package opendal reads and writes S3 objects in Go with seekable readers,
// streaming writers, and context cancellation.
//
// The Go binding loads the Apache OpenDAL C library at runtime using purego.
//
// # Native library
//
// The first constructor selects one library for the process. Set
// OPENDAL_C_LIB_PATH to use a compatible library at an absolute or relative
// path. Otherwise the binding uses a bundled library when available, or
// searches for the system library by name. The opendal_external_lib build
// tag disables bundled libraries. Restart the process to retry a failed load
// or choose a different library.
//
// # Example
//
//	import (
//		"context"
//		"log"
//
//		opendal "github.com/apache/opendal/bindings/go"
//	)
//
//	func main() {
//		op, err := opendal.NewOperator("memory", opendal.OperatorOptions{
//			"root": "/path/to/root",
//		})
//		if err != nil {
//			log.Fatal(err)
//		}
//		defer op.Close()
//
//		ctx := context.Background()
//		// Perform operations using the operator
//		_, err = op.Write(ctx, "example.txt", []byte("Hello, OpenDAL!"))
//		if err != nil {
//			log.Fatal(err)
//		}
//	}
package opendal

import (
	"errors"
	"strings"
	"sync"
)

// ErrOperatorClosed reports that an Operator method ran after Close released
// the operator.
var ErrOperatorClosed = errors.New("opendal: operator is closed")

// OperatorOptions contains configuration parameters for creating an Operator.
//
// This struct allows users to specify various settings and credentials
// required for connecting to and interacting with different storage backends.
//
// Fields in this struct vary depending on the storage scheme being used.
// Refer to the documentation of specific storage backends for details on
// required and optional fields.
//
// Example usage:
//
//	options := opendal.OperatorOptions{
//		"root": "/path/to/root",
//		"endpoint": "https://example.com",
//		"access_key_id": "your_access_key",
//		"secret_access_key": "your_secret_key",
//	}
type OperatorOptions map[string]string

// Operator is the entry point for all public APIs in OpenDAL.
//
// Operator provides a unified interface for interacting with various storage services.
// It encapsulates the underlying storage operations and presents a consistent API
// regardless of the storage backend.
//
// # Usage
//
// Create an Operator using NewOperator, perform operations, and always remember
// to Close the operator when finished to release resources.
//
// # Example
//
//	func main() {
//		// Create a new operator for the memory backend
//		op, err := opendal.NewOperator("memory", nil)
//		if err != nil {
//			log.Fatal(err)
//		}
//		defer op.Close() // Ensure the operator is closed when done
//
//		ctx := context.Background()
//		// Perform operations using the operator
//		_, err = op.Write(ctx, "example.txt", []byte("Hello, OpenDAL!"))
//		if err != nil {
//			log.Fatal(err)
//		}
//
//		data, err := op.Read(ctx, "example.txt")
//		if err != nil {
//			log.Fatal(err)
//		}
//		fmt.Println(string(data))
//	}
//
// Note: Always use defer op.Close() to ensure proper resource cleanup.
//
// # Available Operations
//
// Operator provides methods for common storage operations including:
//   - Read: Read data from a path
//   - Write: Write data to a path
//   - Stat: Get metadata for a path
//   - Delete: Remove a file or directory
//   - List: Enumerate entries in a directory
//   - and more...
//
// Refer to the individual method documentation for detailed usage information.
type Operator struct {
	ffi *bindings

	// mu guards inner. Operations hold a read lock while they cross into the
	// native library, so Close cannot free the operator underneath them.
	mu    sync.RWMutex
	inner *opendalOperator
}

// NewOperator creates an operator for a storage scheme such as "memory" or "fs".
// It converts underscores in the scheme to hyphens. Call Close on the operator
// when it is no longer needed.
func NewOperator(scheme string, opts OperatorOptions, operatorOptions ...OperatorOption) (*Operator, error) {
	return newOperator(strings.ReplaceAll(scheme, "_", "-"), opts, operatorOptions)
}

// NewOperatorFromURI creates an operator from a URI such as "memory:///data/".
// It passes the URI to OpenDAL unchanged. Explicit options override URI options.
// Call Close on the operator when it is no longer needed.
func NewOperatorFromURI(uri string, opts OperatorOptions, operatorOptions ...OperatorOption) (*Operator, error) {
	return newOperator(uri, opts, operatorOptions)
}

func newOperator(source string, opts OperatorOptions, operatorOptions []OperatorOption) (*Operator, error) {
	ffi, err := processBindings()
	if err != nil {
		return nil, err
	}

	options := ffi.cOperatorOptionsNew()
	defer ffi.cOperatorOptionsFree(options)
	for key, value := range opts {
		if err := ffi.operatorOptionsSet(options, key, value); err != nil {
			return nil, err
		}
	}

	config := &operatorConfig{}
	for _, operatorOption := range operatorOptions {
		if operatorOption == nil {
			continue
		}
		if err := operatorOption.apply(config); err != nil {
			return nil, err
		}
	}

	layers := ffi.cOperatorLayersNew()
	defer ffi.cOperatorLayersFree(layers)
	for _, layer := range config.layers {
		if err := layer.apply(ffi, layers); err != nil {
			return nil, err
		}
	}
	inner, err := ffi.operatorNewWithLayers(source, options, layers)
	if err != nil {
		return nil, err
	}
	return &Operator{inner: inner, ffi: ffi}, nil
}

// acquire takes the operator read lock and returns the native handle, or an
// error when the Operator is closed. The caller must invoke the returned
// release function once the native call that uses the handle has returned.
func (op *Operator) acquire() (*opendalOperator, func(), error) {
	if op == nil {
		return nil, nil, ErrOperatorClosed
	}
	op.mu.RLock()
	if op.inner == nil {
		op.mu.RUnlock()
		return nil, nil, ErrOperatorClosed
	}
	return op.inner, op.mu.RUnlock, nil
}

// Close releases all resources associated with the Operator.
//
// It's important to call this method when the Operator is no longer needed
// to ensure proper cleanup of underlying resources.
//
// Note: It's recommended to use defer op.Close() immediately after creating an Operator.
//
// Close is safe to call more than once and on a nil or zero-value Operator;
// further calls are no-ops. Close waits for in-flight operations and blocks
// later ones, which return ErrOperatorClosed.
func (op *Operator) Close() {
	if op == nil {
		return
	}
	op.mu.Lock()
	defer op.mu.Unlock()
	if op.inner == nil {
		return
	}
	op.ffi.cOperatorFree(op.inner)
	op.inner = nil
}
