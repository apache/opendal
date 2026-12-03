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

import asyncio
import multiprocessing
import os
import sys
import time
from collections.abc import Awaitable, Callable
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

import pytest

import opendal

TEST_TIMEOUT_SECONDS = 6


class _MarkerHandler(BaseHTTPRequestHandler):
    def do_HEAD(self) -> None:
        self.server.request_received.set()
        self.send_response(200)
        self.send_header("Content-Length", "0")
        self.end_headers()

    def log_message(self, format_, *args: object) -> None:
        pass


def _serve_marker_http(port_sender, request_received) -> None:
    server = ThreadingHTTPServer(("127.0.0.1", 0), _MarkerHandler)
    server.request_received = request_received
    port_sender.send(server.server_address[1])
    port_sender.close()
    server.serve_forever(poll_interval=0.01)


async def _operation_starters(
    op, operation, count
) -> list[Callable[[], Awaitable[object]]]:
    if operation == "read":
        return [lambda: op.read("dir/file")] * count
    if operation == "list":
        return [lambda: op.list("dir/")] * count
    if operation == "lister_next":
        return [(await op.list("dir/")).__anext__ for _ in range(count)]
    files = [await op.open("dir/file", "rb") for _ in range(count)]
    if operation == "file_read":
        return [file.read for file in files]
    return [lambda file=file: file.read_buffered(4) for file in files]


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "operation", ["read", "list", "lister_next", "file_read", "file_read_buffered"]
)
async def test_async_results_leave_tokio_workers_free(service_name, operation):
    if service_name != "memory":
        pytest.skip("run the standalone GIL regression test once")
    if not getattr(sys, "_is_gil_enabled", lambda: True)():
        pytest.skip("requires the GIL")

    context = multiprocessing.get_context("spawn")
    request_received = context.Event()
    port_receiver, port_sender = context.Pipe(duplex=False)
    server = context.Process(
        target=_serve_marker_http, args=(port_sender, request_received)
    )
    server.start()
    port_sender.close()
    switch_interval = sys.getswitchinterval()
    try:
        assert port_receiver.poll(TEST_TIMEOUT_SECONDS), (
            "HTTP test server did not start"
        )
        marker_op = opendal.AsyncOperator(
            "http", endpoint=f"http://127.0.0.1:{port_receiver.recv()}"
        )
        op = opendal.AsyncOperator("memory")
        await op.write("dir/file", b"content")
        # Start more operations than tokio has workers, so every worker can block.
        starters = await _operation_starters(op, operation, 2 * (os.cpu_count() or 1))

        # Hold the GIL until the marker request arrives. Event.is_set() and the
        # busy loop do not release it.
        sys.setswitchinterval(10 * TEST_TIMEOUT_SECONDS)
        pending = [start() for start in starters]
        marker = marker_op.stat("marker")
        deadline = time.monotonic() + TEST_TIMEOUT_SECONDS
        while not request_received.is_set() and time.monotonic() < deadline:
            pass
        received = request_received.is_set()
        sys.setswitchinterval(switch_interval)

        await asyncio.gather(marker, *pending)
        assert received, "tokio workers waited for the GIL"
    finally:
        sys.setswitchinterval(switch_interval)
        server.terminate()
        server.join(TEST_TIMEOUT_SECONDS)
        port_receiver.close()
