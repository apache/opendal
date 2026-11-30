#!/usr/bin/env python3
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

"""Sign a storage token for the armadietto test server.

armadietto's modular server only grants tokens through a passkey login, but
it accepts any HS512 JWT signed with its JWT_SECRET. The `aud` claim is the
origin of the application the token was granted to; armadietto rejects the
token unless requests send that origin in the `Origin` header.

Usage: mint_armadietto_token.py <secret> <host_identity> <username> <scopes> <origin>
"""

import base64
import hashlib
import hmac
import json
import sys
import time


def b64(data: bytes) -> str:
    return base64.urlsafe_b64encode(data).rstrip(b"=").decode()


def main() -> None:
    secret, issuer, username, scopes, origin = sys.argv[1:6]
    now = int(time.time())
    claims = {
        "scopes": scopes,
        "iss": issuer,
        "sub": username,
        "aud": origin,
        "iat": now,
        "exp": now + 24 * 60 * 60,
    }
    header = {"alg": "HS512", "typ": "JWT"}
    signing_input = f"{b64(json.dumps(header).encode())}.{b64(json.dumps(claims).encode())}"
    signature = hmac.new(secret.encode(), signing_input.encode(), hashlib.sha512).digest()
    print(f"{signing_input}.{b64(signature)}")


if __name__ == "__main__":
    main()
