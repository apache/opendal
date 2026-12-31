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

# Generate code for c, cpp, docs, dotnet (cs), gcs-grpc, go, java, nodejs (node), ocaml, python (py), or ruby (rb).
generate language:
    cargo run --quiet --manifest-path=dev/Cargo.toml -- generate -l {{language}}

# Format Rust packages, or check formatting with just fmt --check.
fmt mode='':
    ./dev/scripts/workspace.py cargo fmt -- {{ if mode == '--check' { '--check' } else if mode == '' { '' } else { error('expected --check') } }}

# Check repository policies, or select behavior or services.
lint policy='':
    #!/usr/bin/env bash
    set -eu
    case {{quote(policy)}} in
        '') just lint behavior; just lint services ;;
        behavior) python3 .github/scripts/test_behavior/lint.py ;;
        services) cargo run --quiet --locked --manifest-path dev/Cargo.toml -- lint-services ;;
        *) echo 'expected behavior or services' >&2; exit 1 ;;
    esac

# Check licenses or regenerate package dependency lists.
dependencies action='check':
    python3 dev/scripts/dependencies.py {{quote(action)}}

# Verify source archives in the download directory.
[no-cd]
verify downloads='.':
    cd {{quote(downloads)}} && python3 {{quote(justfile_directory() / 'dev/scripts/verify.py')}}

# Update package versions.
update-version:
    cargo run --quiet --manifest-path=dev/Cargo.toml -- update-version

# Build and sign source archives.
release:
    cargo run --quiet --manifest-path=dev/Cargo.toml -- release
