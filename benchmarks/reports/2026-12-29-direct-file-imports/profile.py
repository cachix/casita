"""Count Linux syscalls and heap requests during one group of Criterion smoke cases."""

import json
import math
import os
from pathlib import Path
import re
import subprocess
import sys
import tempfile


def allocations(lines, count):
    results = []
    sizes = None
    request = re.compile(r"(malloc|realloc|calloc|posix_memalign)\(([^()]*)\)")
    for line in lines:
        if "FILES_BEGIN " in line:
            assert sizes is None
            sizes = []
        elif "FILES_END" in line:
            assert sizes
            results.append(dict(allocations=len(sizes), allocatedBytes=sum(sizes),
                                requests64KiB=sizes.count(65536)))
            sizes = None
        elif sizes is not None:
            # Threads can interleave the call and result on stderr. Count
            # requests and sizes, including the full new size of realloc.
            for name, arguments in request.findall(line):
                args = arguments.split(",")
                sizes.append(math.prod(map(int, args)) if name == "calloc" else int(args[-1]))
    assert len(results) == count and sizes is None
    return results


READ = ("read", "pread64", "readv", "preadv")
WRITE = ("write", "pwrite64", "writev", "pwritev")
SYNC = ("fsync", "fdatasync", "msync", "sync_file_range")


def syscalls(lines, cases, count):
    results = {}
    row = None
    pending = {}
    for line in lines:
        tid, call = line.split(maxsplit=1)
        if "<unfinished ...>" in call:
            pending[tid] = call.split("<unfinished ...>")[0]
            continue
        if call.startswith("<... "):
            call = pending.pop(tid) + call.split("resumed>", 1)[1]
        if call.startswith('write(2, "FILES_BEGIN '):
            assert row is None
            row = dict(readBytes=0, writeBytes=0, syncs=0, opens=0)
        elif call.startswith('write(2, "FILES_END'):
            assert row
            results[next(cases)] = row
            row = None
        if row is None or call.startswith("write(2,"):
            continue
        match = re.match(r"(\w+)\(.*\)\s+= (\d+)", call)
        if not match:
            continue
        name, amount = match.groups()
        if name in READ:
            row["readBytes"] += int(amount)
        elif name in WRITE:
            row["writeBytes"] += int(amount)
        elif name in SYNC:
            row["syncs"] += 1
        elif name == "openat":
            row["opens"] += 1
    assert len(results) == count and row is None
    return results


def run(binary):
    group = "nar_filesystem_files"
    count = 9
    env = dict(os.environ, CASITA_TRACE_FILES="1")
    # Valgrind substitutes its own address space. Avoid probing the system
    # vDSO for the optional rustix process clock in these diagnostic runs.
    env.pop("CASITA_PROFILE_FILES", None)
    bench = [str(Path(binary).resolve()), "--test", group]
    with tempfile.TemporaryDirectory() as work:
        env.update(TMPDIR=work, CRITERION_HOME=work)
        args = ["valgrind", "--tool=memcheck", "--trace-malloc=yes",
                "--leak-check=no", "--undef-value-errors=no", "--error-exitcode=1"]
        with subprocess.Popen(args + bench, stderr=subprocess.PIPE, stdout=subprocess.DEVNULL,
                              env=env, text=True) as proc:
            heap = allocations(proc.stderr, count)
            assert proc.wait() == 0
        path = Path(work) / "trace"
        calls = ",".join((*READ, *WRITE, *SYNC, "openat"))
        args = ["strace", "-qq", "-f", "-s", "64", "-o", str(path), "-e", "trace=" + calls]
        traced = subprocess.run(args + bench, env=env, text=True, capture_output=True, check=True)
        cases = (line.split(" ", 1)[1] for line in traced.stderr.splitlines()
                 if line.startswith("FILES_BEGIN "))
        # Valgrind writes to the same stderr as the markers, so even the
        # case name can be split by allocation reports. Both test-mode runs
        # walk the same fixed array. Read labels from the clean trace run.
        with path.open() as lines:
            io = syscalls(lines, cases, count)
        return {case: memory | counts
                for (case, counts), memory in zip(io.items(), heap, strict=True)}


if __name__ == "__main__":
    print(json.dumps(run(sys.argv[1]), indent=2))
