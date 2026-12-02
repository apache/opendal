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

package loader

import (
	"fmt"
	"os"
	"path/filepath"
	"runtime"
)

// Library is an open native library. Its functions remain valid for the life of
// the process, including when initialization fails after opening it.
type Library struct {
	handle uintptr
	path   string
}

func (lib Library) Path() string {
	return lib.path
}

func (lib Library) Lookup(name string) (uintptr, error) {
	address, err := lookup(lib.handle, name)
	if err != nil {
		return 0, fmt.Errorf("OpenDAL C library %q: resolve %s: %w", lib.path, name, err)
	}
	if address == 0 {
		return 0, fmt.Errorf("OpenDAL C library %q: %s has a null address", lib.path, name)
	}
	return address, nil
}

// Open selects one library. An explicit path or bundled payload is authoritative.
func Open() (Library, error) {
	if override := os.Getenv("OPENDAL_C_LIB_PATH"); override != "" {
		path, err := filepath.Abs(override)
		if err != nil {
			return Library{}, fmt.Errorf("resolve OPENDAL_C_LIB_PATH %q: %w", override, err)
		}
		if _, err := os.Stat(path); err != nil {
			return Library{}, fmt.Errorf("OPENDAL_C_LIB_PATH: %w", err)
		}
		lib, err := open(path)
		if err != nil {
			return Library{}, fmt.Errorf("OPENDAL_C_LIB_PATH: %w", err)
		}
		return lib, nil
	}

	path, err := bundledLibrary()
	if err != nil {
		return Library{}, fmt.Errorf("prepare bundled OpenDAL C library: %w", err)
	}
	if path != "" {
		lib, err := open(path)
		if err != nil {
			return Library{}, fmt.Errorf("%w (set OPENDAL_CACHE_DIR to a filesystem that allows loading shared libraries if the cache is mounted noexec, or set OPENDAL_C_LIB_PATH)", err)
		}
		return lib, nil
	}

	lib, err := open(libraryName())
	if err != nil {
		return Library{}, fmt.Errorf("%w (set OPENDAL_C_LIB_PATH to a compatible OpenDAL C library)", err)
	}
	return lib, nil
}

func libraryName() string {
	switch runtime.GOOS {
	case "darwin", "ios":
		return "libopendal_c.dylib"
	case "windows":
		return "opendal_c.dll"
	default:
		return "libopendal_c.so"
	}
}

func open(path string) (Library, error) {
	handle, err := loadLibrary(path)
	if err != nil {
		return Library{}, fmt.Errorf("load OpenDAL C library %q: %w", path, err)
	}
	return Library{handle: handle, path: path}, nil
}
