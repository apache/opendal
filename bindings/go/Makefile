# Licensed to the Apache Software Foundation (ASF) under one
# or more contributor license agreements.  See the NOTICE file
# distributed with this work for additional information
# regarding copyright ownership.  The ASF licenses this file
# to you under the Apache License, Version 2.0 (the
# "License"); you may not use this file except in compliance
# with the License.  You may obtain a copy of the License at
#
#   http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing,
# software distributed under the License is distributed on an
# "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
# KIND, either express or implied.  See the License for the
# specific language governing permissions and limitations
# under the License.

.PHONY: tests bench check-env build-native check-abi-symbols

# Behavior CI copies this Makefile to the parent of its OpenDAL checkout.
ifneq ($(wildcard opendal/bindings/c/Cargo.toml),)
    BINDINGS_DIR := $(abspath opendal/bindings)
else
    BINDINGS_DIR := $(abspath $(dir $(lastword $(MAKEFILE_LIST)))/..)
endif

SERVICE := $(OPENDAL_TEST)
NATIVE_FEATURES := opendal/services-$(subst _,-,$(SERVICE))
ifeq ($(SERVICE),b2)
    NATIVE_FEATURES += b2-behavior-diagnostics
endif

GOOS := $(shell go env GOOS)
ifeq ($(GOOS),windows)
    LIB_NAME := opendal_c.dll
else ifeq ($(GOOS),darwin)
    LIB_NAME := libopendal_c.dylib
else
    LIB_NAME := libopendal_c.so
endif
LIB_PATH := $(BINDINGS_DIR)/c/target/debug/$(LIB_NAME)

check-env:
	@test -n "$(SERVICE)" || { echo "Set OPENDAL_TEST to the service to test (e.g., fs or s3)." >&2; exit 1; }

build-native: check-env
	cd "$(BINDINGS_DIR)/c" && cargo build --locked --features "$(NATIVE_FEATURES)"

tests: build-native
ifeq ($(SERVICE),fs)
	cd "$(BINDINGS_DIR)/go" && OPENDAL_C_LIB_PATH="$(LIB_PATH)" go test -tags opendal_external_lib -v .
endif
	cd "$(BINDINGS_DIR)/go/tests/behavior_tests" && OPENDAL_C_LIB_PATH="$(LIB_PATH)" go test -tags opendal_external_lib -v -run TestBehavior

bench: build-native
	cd "$(BINDINGS_DIR)/go/tests/behavior_tests" && OPENDAL_C_LIB_PATH="$(LIB_PATH)" go test -tags opendal_external_lib -v -bench=. -run=^$$ -count=6 -benchmem

check-abi-symbols:
	@test -f "$(BINDINGS_DIR)/c/include/opendal.h"
	cd "$(BINDINGS_DIR)/go" && go test -tags opendal_external_lib -run '^TestABISymbolsAgainstHeader$$' .
