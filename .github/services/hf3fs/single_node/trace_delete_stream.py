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

import os
import re
import signal
import subprocess
import sys
import tempfile
from collections import defaultdict
from pathlib import Path

SYSCALLS = "statx,newfstatat,stat,lstat,unlink,unlinkat"
UUID_V4 = r"[0-9a-f]{8}-[0-9a-f]{4}-4[0-9a-f]{3}-[89ab][0-9a-f]{3}-[0-9a-f]{12}"


def write_key_trace(raw_trace: Path, root: str, output: Path) -> None:
    # With the status filter, strace prints whole calls in completion order.
    record = re.compile(
        rf"([0-9]+)\s+([0-9]+\.[0-9]+) ({SYSCALLS.replace(',', '|')})\("
        rf'(?:AT_FDCWD, |[0-9]+, )?"{re.escape(root)}/({UUID_V4})/(0|[1-9][0-9]?)"'
        r"(, .*)?\)\s+= (-?[0-9]+)(?: ([A-Z][A-Z0-9_]+) \(.*\))?"
    )
    rows = defaultdict(list)
    lookups = defaultdict(set)
    with raw_trace.open(encoding="ascii", errors="replace") as trace:
        for line in trace:
            match = record.fullmatch(line.rstrip())
            if match is None:
                continue
            thread, timestamp, syscall, directory, key, arguments, result, errno = match.groups()
            if syscall in ("unlink", "unlinkat"):
                operation = "unlink"
            elif syscall == "lstat" or "AT_SYMLINK_NOFOLLOW" in (arguments or ""):
                operation = "lookup"
                lookups[directory].add(key)
            else:
                operation = "stat"
            rows[directory].append(
                "\t".join((timestamp, thread, key, operation, syscall, result, errno or ""))
                + "\n"
            )

    # test_delete_stream looks up all 11 numeric keys in one UUID directory,
    # even when a missing lookup skips unlink or the verification stops early.
    expected = {str(i) for i in range(11)}
    candidates = [directory for directory, keys in lookups.items() if keys == expected]
    if len(candidates) != 1:
        print("::warning::No unique HF3FS delete-stream trace", file=sys.stderr)
        return

    header = "unix_time\tthread\tkey\toperation\tsyscall\tresult\terrno\n"
    filtered = raw_trace.with_suffix(".tsv")
    filtered.write_text(header + "".join(rows[candidates[0]]), encoding="ascii")
    output.parent.mkdir(parents=True, exist_ok=True)
    filtered.replace(output)


def main(command: list[str]) -> int:
    if not Path(command[0]).name.startswith("behavior-"):
        os.execv(command[0], command)

    status = None
    try:
        runner_temp = Path(os.environ["RUNNER_TEMP"])
        root = os.environ["OPENDAL_HF3FS_ROOT"].rstrip("/")
        # The upload step selects this attempt even when fixture setup fails.
        attempt = f"{os.environ['GITHUB_RUN_ID']}-{os.environ['GITHUB_RUN_ATTEMPT']}"
        output = runner_temp / "hf3fs-delete-stream" / attempt / "delete-stream.tsv"
        output.unlink(missing_ok=True)

        # Two separators, the UUID and the largest key add 40 bytes to the root.
        path_length = len(os.fsencode(root)) + 40
        with tempfile.TemporaryDirectory(dir=runner_temp, ignore_cleanup_errors=True) as scratch:
            raw_trace = Path(scratch) / "syscalls"
            started = Path(scratch) / "started"
            # A tracer can fail before starting its tracee with the same exit
            # code as a failing test. Mark the launch and exec in the same PID.
            traced = subprocess.run(
                [
                    "strace", "-f", "-qq", "-ttt", "-s", str(path_length),
                    "-e", f"trace={SYSCALLS}", "-e", "status=successful,failed", "-e", "signal=none",
                    "-o", raw_trace, "--",
                    "/bin/sh", "-c", ': > "$1" || exit; shift; exec "$@"',
                    "hf3fs-trace", started, *command,
                ],
                check=False,
            )
            if started.exists():
                status = traced.returncode
                write_key_trace(raw_trace, root, output)
    except (KeyError, OSError):
        if status is not None:
            print("::warning::Could not write HF3FS delete-stream diagnostics", file=sys.stderr)
    if status is None:
        print("::warning::Could not start HF3FS tracing; running behavior directly", file=sys.stderr)
        os.execv(command[0], command)
    if status < 0:
        signum = -status
        if signum != signal.SIGKILL:
            signal.signal(signum, signal.SIG_DFL)
        os.kill(os.getpid(), signum)
    return status


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
