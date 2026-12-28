"""Measure checked local cache batches in fresh processes, with optional alternating controls."""

import argparse
import contextlib
import hashlib
import json
import os
import pathlib
import re
import subprocess
import tempfile
import threading
import time

from benchmarks.suites import repository as common


POPULATION_MODES = {"planned", "planned-all", "lazy"}
CACHE_MODES = {"cache", "held", "layout", "sorted", *POPULATION_MODES}


def cases(profile):
    # A size of zero selects the deterministic mixed payload distribution.
    yield "cache", 2150, 0, 1536
    yield "refresh", 2150, 0, 22
    yield "controls", 1536, 0, 1536
    yield "transition", 65, 256, 65
    for mode in ("threads", "processes"):
        yield mode, 32 if profile == "smoke" else 256, 256, 1
    yield "sql", 2048, 768, 1
    yield "lookup", 2048, 768, 1
    for mode in ("cache", "planned", "planned-all", "lazy"):
        yield mode, 2150, 256, 1536
    yield "held", 2150 if profile == "smoke" else 10000, 0, 256
    if profile == "standard":
        for mode in ("threads", "processes"):
            yield mode, 22, 256, 1
        for width in (1, 2, 3, 7, 8, 15, 16, 17, 31, 32, 33):
            yield "refresh", 100 if width < 7 else 2150, 0, width
        yield "refresh", 2150, 4096, 22
        yield "layout", 100000, 256, 1536
        for mode in ("planned", "planned-all", "lazy"):
            yield mode, 2150, 0, 1536
            for n in (10000, 100000):
                yield mode, n, 256, 1536
            # 4096 changes allow 2048 paired records. The 4 MiB budget
            # permits 1016 records with a 32-byte key and a 4096-byte value.
            for n in (2047, 2048, 2049):
                yield mode, n, 256, 2048
            for n in (1015, 1016, 1017):
                yield mode, n, 4096, 1536
        # Compare whole-population and on-demand values at higher payload sizes.
        for mode in ("planned-all", "lazy"):
            yield mode, 100000, 1024, 1536
            yield mode, 10000, 4096, 1536
        yield "sorted", 10000, 256, 1536
        yield "sorted", 100000, 256, 1536
        yield "sorted", 2150, 0, 1536
        for n in (100, 1000, 2000, 10000, 100000):
            for size in (0, 256, 1024, 4096, 16384):
                yield "cache", n, size, 1536
        for width in (15, 16, 17, 31, 32, 33, 63, 64, 65, 66, 256, 512, 1024, 2048):
            yield "cache", 2150, 0, width


def check_checkpoints(result):
    # The pinned native engine spills an extra 1,024 frames on adding page
    # 1,902. Isolate that from the 2,000-frame limit with a larger page cache.
    expected = [
        (1000, 999, 0, False), (1000, 1000, 0, False), (1000, 1001, 0, False),
        (1001, 1001, 0, False), (1001, 1002, 0, False),
        (2000, 1900, 0, False), (2000, 1901, 0, False),
        (2000, 1902, 1024, False), (2000, 1903, 1024, False), (2000, 1999, 1024, False),
        (2000, 1999, 0, True), (2000, 2000, 0, True), (2000, 2001, 0, True),
    ]
    rows = result["boundaries"]
    actual = [(s["limit"], s["pages"], s["spilled"], s["reserve"]) for s in rows]
    if result["wal_autocheckpoint"] != 1000 or actual != expected:
        raise common.BenchmarkError("unexpected Turso spill boundary")
    for row in rows:
        frames = row["pages"] + row["spilled"]
        if row["frames"] != frames or row["automatic"] != (frames > row["limit"]):
            raise common.BenchmarkError("unexpected Turso checkpoint boundary")


def check(mode, n, result):
    if result.get("correctness") != "passed" or not result.get("samples"):
        raise common.BenchmarkError("local cache probe did not complete its checks")
    samples = result["samples"]
    if mode == "refresh":
        batches = [s["records"] for s in samples if s["operation"] == "unchanged"]
        if sum(batches) != n or min(batches) < 1:
            raise common.BenchmarkError("incomplete unchanged refresh")
        if sum(s["records"] for s in samples if s["operation"] == "insert") != n:
            raise common.BenchmarkError("incomplete refresh population")
        if [s["records"] for s in samples if s["operation"] == "changed"] != batches:
            raise common.BenchmarkError("changed refresh batches differ from unchanged pass")
        for op in ("unchanged", "changed"):
            if [s["records"] for s in samples if s["operation"] == f"read-{op}"] != [n]:
                raise common.BenchmarkError(f"incomplete {op} readback")
        if [(s["operation"], s["wal_bytes"]) for s in samples if s["operation"].startswith("flush-")] != [
                ("flush-insert", 0), ("flush-unchanged", 0), ("flush-changed", 0)]:
            raise common.BenchmarkError("missing refresh checkpoint or WAL truncation")
    if mode in CACHE_MODES:
        for op in ("insert", "unchanged", "changed", "edit", "verify", "trim"):
            expected = {"edit": (n + 99) // 100, "trim": min(n, 256)}.get(op, n)
            if sum(s["records"] for s in samples if s["operation"] == op) != expected:
                raise common.BenchmarkError(f"incomplete {op} workload")
        for op in ("hit", "miss", "mixed", "snapshot"):
            if {s["width"] for s in samples if s["operation"] == op} != {15, 16, 17, 31, 32, 33, 64, 256, 1024}:
                raise common.BenchmarkError(f"incomplete {op} widths")
        if not any(s["operation"] == "flush" and s["wal_bytes"] == 0 for s in samples):
            raise common.BenchmarkError("checkpoint did not truncate the WAL")
    if mode in POPULATION_MODES:
        expected = 1 if mode == "planned" else 3
        if [s["records"] for s in samples if s["operation"] == "plan"] != [n] * expected:
            raise common.BenchmarkError("missing population planning")
        # Eager binaries built before the on-demand planner lack inclusive timers.
        if mode == "lazy" or "population" in result:
            phases = ["insert", "unchanged", "changed"][:expected]
            if [(s["operation"], s["records"]) for s in result.get("population", [])] != [
                    (phase, n) for phase in phases]:
                raise common.BenchmarkError("missing inclusive population measurements")
    if mode == "sorted" and sum(s["records"] for s in samples if s["operation"] == "sort-input") != n:
        raise common.BenchmarkError("missing sort timing")
    if mode == "lookup":
        expected = {
            (f"{shape}-{workload}", width, n // width, hits, n if shape == "left" else hits)
            for shape in ("left", "cross", "union")
            for workload, hits in (("hit", n), ("miss", 0), ("mixed", n // 2))
            for width in (16, 32, 64)
        }
        actual = {(s["operation"], s["width"], s["statements"], s["hits"], s["returned"]) for s in samples}
        if len(samples) != len(expected) or actual != expected:
            raise common.BenchmarkError("incomplete indexed lookup comparison")
        controls = sorted((s["cached"], s["transactions"]) for s in result.get("transactions", []))
        if controls != [(False, n), (True, n)]:
            raise common.BenchmarkError("incomplete read transaction comparison")
    if mode == "sql":
        expected = {(op, width, n // width)
                    for width in (1, 4, 8, 16, 32, 64, 128, 256)
                    for op in ("read-miss", "delete-miss", "insert", "replace", "same", "changed",
                               "read-hit", "delete-hit")}
        if {(s["operation"], s["width"], s["statements"]) for s in samples} != expected:
            raise common.BenchmarkError("incomplete Turso comparison")
        check_checkpoints(result)
    if mode in ("threads", "processes"):
        wins = [s["won"] for s in samples if s["operation"] == "race"]
        if sorted(wins) != [False, True] or len(samples) != 18:
            raise common.BenchmarkError("expected one winner and 16 disjoint commits")
    if mode == "transition" and [s["operation"] for s in samples] != ["inline-to-blob", "unrelated-roots", "blob-to-inline"]:
        raise common.BenchmarkError("missing root transition")


def trace_calls(trace):
    # Keep raw times and file types for attribution to individual commit windows.
    calls = []
    pending = {}
    for line in trace.splitlines():
        # Concurrent processes can begin another sync before the first returns.
        if "<unfinished ...>" in line and "sync(" in line:
            pending[line.split()[0]] = line.split("<unfinished ...>")[0].rstrip()
            continue
        if "sync resumed>" in line:
            start = pending.pop(line.split()[0], None)
            if start is None:
                raise common.BenchmarkError("sync trace missing start")
            line = start + line.split("sync resumed>", 1)[1]
        match = re.search(r"(\d+\.\d+) (f?datasync|fsync)\(.*?\)\s+= 0\s+<([\d.]+)>", line)
        if match:
            name = "other"
            for suffix in ("casita.sqlite-wal", "casita.sqlite"):
                if suffix + ">" in line:
                    name = suffix
            calls.append([int(float(match[1]) * 1e9), match[2], name, int(float(match[3]) * 1e9)])
    if pending or not calls or len(calls) != sum("= 0" in s and "sync" in s for s in trace.splitlines()):
        raise common.BenchmarkError("incomplete sync trace")
    return calls


@contextlib.contextmanager
def recent_trim(work, enabled):
    """Model the existing trim cooldown in an isolated fixture on a full disk."""
    if not enabled:
        yield
        return
    repo = work / "repo"
    repo.mkdir()
    stamp = repo / ".casita-cache-trim"
    stamp.touch()
    stop = threading.Event()
    errors = []

    def refresh():
        while not stop.wait(30):
            try:
                stamp.touch()
            except OSError as exc:
                errors.append(exc)
                return

    thread = threading.Thread(target=refresh)
    thread.start()
    try:
        yield
    finally:
        stop.set()
        thread.join()
    if errors:
        raise errors[0]


@contextlib.contextmanager
def pressure(work, enabled):
    if not enabled:
        yield
        return
    # Bound both footprint and rate. Only touch this run's private scratch file.
    stop = threading.Event()
    started = threading.Event()
    errors = []

    def stress():
        try:
            with (work / "pressure").open("wb", buffering=0) as f:
                block = os.urandom(1024 * 1024)
                while not stop.is_set():
                    f.seek(0)
                    f.write(block)
                    os.fsync(f.fileno())
                    started.set()
                    stop.wait(.005)
        except OSError as exc:
            errors.append(exc)
            started.set()

    thread = threading.Thread(target=stress)
    thread.start()
    try:
        started.wait()
        yield
    finally:
        stop.set()
        thread.join()
    if errors:
        raise errors[0]


def layout(work, n):
    """Model a schema rebuild with stock SQLite on an offline fixture only."""
    import sqlite3
    source = work / "repo" / "casita.sqlite"
    if (source.parent / "casita.sqlite-wal").exists() and (source.parent / "casita.sqlite-wal").stat().st_size:
        raise common.BenchmarkError("layout requires a checkpointed database")
    query = """
        SELECT a.namespace, a.key, a.value, p.value
        FROM fixture.metadata_records AS a JOIN fixture.metadata_records AS p
        ON p.namespace='casita.record-retention.v1'
        AND p.key=cast(a.namespace || x'00' || a.key AS blob)
        WHERE a.namespace='example.eval.v1'
    """
    layouts = {}
    for kind in ("combined", "integer", "without-rowid"):
        path = work / f"{kind}.sqlite"
        with contextlib.closing(sqlite3.connect(path, uri=True)) as db:
            db.execute("ATTACH ? AS fixture", (source.resolve().as_uri() + "?immutable=1",))
            db.execute("PRAGMA synchronous=FULL")
            has_stats = db.execute("SELECT sqlite_compileoption_used('ENABLE_DBSTAT_VTAB')").fetchone()[0]
            if not layouts:
                target = work / "vacuum.sqlite"
                start = time.perf_counter_ns()
                db.execute("VACUUM fixture INTO ?", (str(target),))
                layouts["vacuum"] = {"copy_ns": time.perf_counter_ns() - start,
                                     "bytes": target.stat().st_size, "initial_bytes": source.stat().st_size}
                with contextlib.closing(sqlite3.connect(target)) as compacted:
                    if compacted.execute("PRAGMA integrity_check").fetchone() != ("ok",):
                        raise common.BenchmarkError("compacted copy failed integrity verification")
                    if compacted.execute("SELECT count(*) FROM metadata_records WHERE namespace=?",
                                         ("example.eval.v1",)).fetchone() != (n,):
                        raise common.BenchmarkError("compacted copy lost cache entries")
            if has_stats and "existing" not in layouts:
                layouts["existing"] = db.execute(
                    "SELECT name,count(*),sum(pgsize),sum(unused) FROM dbstat('fixture') "
                    "WHERE name LIKE '%metadata_records%' GROUP BY name").fetchall()
            start = time.perf_counter_ns()
            db.execute("BEGIN IMMEDIATE")
            db.execute("CREATE TABLE cache(ns " + ("INTEGER" if kind == "integer" else "TEXT") +
                       ",key BLOB,value BLOB,stamp BLOB,PRIMARY KEY(ns,key))" +
                       (" WITHOUT ROWID" if kind == "without-rowid" else ""))
            select = query.replace("SELECT a.namespace", "SELECT 1") if kind == "integer" else query
            db.execute("INSERT INTO cache " + select)
            db.commit()
            elapsed = time.perf_counter_ns() - start
            if db.execute("SELECT count(*) FROM cache").fetchone()[0] != n or db.execute(
                    select + " EXCEPT SELECT * FROM cache LIMIT 1").fetchone():
                raise common.BenchmarkError(f"incorrect migration of {kind}")
            layouts[kind] = {"copy_ns": elapsed, "bytes": path.stat().st_size}
            if has_stats:
                layouts[kind]["pages"] = db.execute(
                    "SELECT name,count(*),sum(pgsize),sum(unused) FROM dbstat GROUP BY name").fetchall()
    return {"sqlite": sqlite3.sqlite_version, "layouts": layouts}


def heap_usage(log):
    log = re.sub(r"\x1b\[[0-9;]*m", "", log)
    sizes = re.search(r"heap total: (\d+), heap peak: (\d+)", log)
    calls = re.findall(r"^\s*(malloc|calloc|realloc|free)\|\s*(\d+)", log, re.MULTILINE)
    if not sizes or len(calls) != 4:
        raise common.BenchmarkError("missing glibc libmemusage heap statistics")
    return {"bytes": int(sizes[1]), "peak_bytes": int(sizes[2]),
            **{name: int(count) for name, count in calls}}


def run_one(binary, case, repetition, args):
    mode, n, size, width = case
    with tempfile.TemporaryDirectory(dir=args.work_dir, prefix="local-cache-") as directory:
        work = pathlib.Path(directory)
        command = [binary, work / "repo", mode, str(n), str(size), str(width)]
        if mode == "layout":
            command[2] = "cache"
        if mode in ("sql", "lookup"):
            command[3] = str(repetition)
        if args.trace_sync:
            # Avoid a ptrace stop on every unrelated read.
            command = ["strace", "-qq", "-f", "--seccomp-bpf", "-ttt", "-T", "-y",
                       "-e", "trace=fsync,fdatasync",
                       "-o", work / "trace", *command]
        if args.allocations and mode == "processes":
            raise common.BenchmarkError("measure allocations in a single process")
        # Multiple passes over the largest disk-backed fixtures can exceed
        # fifteen minutes on a busy volume even when every commit succeeds.
        timeout = 3600 if n >= 100000 else 900
        cooldown = args.recent_trim and mode in {*CACHE_MODES, "threads", "processes", "refresh"}
        with recent_trim(work, cooldown), pressure(work, args.pressure):
            start = time.monotonic()
            if args.allocations:
                proc = subprocess.run(command, env={**os.environ, "LD_PRELOAD": "libmemusage.so"},
                                      capture_output=True, timeout=timeout)
                if proc.returncode:
                    raise common.BenchmarkError(proc.stderr.decode(errors="replace")[-2000:])
                result = json.loads(proc.stdout)
                result["heap"] = heap_usage(proc.stderr.decode())
            else:
                result = json.loads(subprocess.check_output(command, timeout=timeout))
            result["process_wall_seconds"] = time.monotonic() - start
        result["recent_trim"] = cooldown
        check(mode, n, result)
        # Up to 256 records, every supported payload fits the byte budget.
        # Wider custom cases can split earlier, but both passes must agree.
        if mode == "refresh" and width <= 256:
            expected = [min(width, n - i) for i in range(0, n, width)]
            if [r["records"] for r in result["samples"] if r["operation"] == "unchanged"] != expected:
                raise common.BenchmarkError("unexpected refresh boundaries")
        if mode in POPULATION_MODES and size:
            capacity = min(width, 2048, (4 * 1024 * 1024) // (32 + size))
            expected = [min(capacity, n - i) for i in range(0, n, capacity)]
            phases = ("insert",) if mode == "planned" else ("insert", "unchanged", "changed")
            for phase in phases:
                if [r["records"] for r in result["samples"] if r["operation"] == phase] != expected:
                    raise common.BenchmarkError("unexpected population boundaries")
        if mode in ("controls", "layout"):
            # The cache fixture ends with one bounded trim.
            result["layout"] = layout(work, n if mode == "controls" else max(n - 256, 0))
        if args.trace_sync:
            result["syncs"] = trace_calls((work / "trace").read_text())
        return result


def summarize(rows):
    groups = {}
    for sample in rows:
        key = sample["operation"], sample.get("width")
        groups.setdefault(key, []).append(sample)
    for (op, width), group in groups.items():
        durations = [ns for s in group for ns in s.get("calls_ns", [s.get("wall_ns", s.get("execute_ns"))])]
        total = sum(durations)
        records = sum(s.get("records", 2048) for s in group)
        yield {"operation": op, "width": width, "records": records, "calls": len(durations),
               "wall_seconds": total / 1e9, "records_per_second": records * 1e9 / total,
               **{f"p{p}_ns": common.percentile(durations, p / 100) for p in (50, 95, 99)
                  if len(durations) >= {50: 2, 95: 20, 99: 100}[p]}}


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--probe-binary", type=pathlib.Path, required=True)
    parser.add_argument("--baseline-binary", type=pathlib.Path)
    parser.add_argument("--repetitions", type=int, default=3)
    parser.add_argument("--profile", choices=["smoke", "standard"], default="standard")
    parser.add_argument("--case", action="append", help="mode,records,size,write-width (repeatable)")
    instrumentation = parser.add_mutually_exclusive_group()
    instrumentation.add_argument("--allocations", action="store_true", help="separate glibc libmemusage run")
    instrumentation.add_argument("--trace-sync", action="store_true", help="separate Linux strace run")
    parser.add_argument("--recent-trim", action="store_true",
                        default=os.environ.get("CASITA_BENCH_LOCAL_CACHE_RECENT_TRIM") == "1",
                        help="simulate recent cache maintenance on the private repository fixture")
    parser.add_argument("--pressure", action="store_true", help="concurrent writes and syncs")
    parser.add_argument("--work-dir", type=pathlib.Path, default=pathlib.Path(tempfile.gettempdir()))
    parser.add_argument("--output", type=pathlib.Path, required=True)
    args = parser.parse_args(argv)
    if args.allocations and not args.case:
        parser.error("use --allocations with explicit single-process cases")
    if args.repetitions < 1:
        parser.error("repetitions must be positive")
    plans = list(cases(args.profile))
    if args.case:
        plans = []
        for raw in args.case:
            mode, n, size, width = raw.split(",")
            n, size, width = int(n), int(size), int(width)
            if mode not in {*CACHE_MODES, "controls", "threads", "processes", "transition", "sql", "lookup", "refresh"}:
                parser.error("unknown workload mode")
            if n < 1 or not 1 <= width <= 2048 or not 0 <= size <= 16384:
                parser.error("expected a positive count, 0 to 16384 bytes and a width of 1 to 2048")
            if mode in ("sql", "lookup") and (n, size, width) != (2048, 768, 1):
                parser.error(f"the SQL sweep requires {mode},2048,768,1")
            if mode not in {*CACHE_MODES, "sql", "lookup", "refresh"} and n > 2048:
                parser.error("a single commit can contain at most 2048 pairs")
            plans.append((mode, n, size, width))
    binaries = [("candidate", args.probe_binary.resolve())]
    if args.baseline_binary:
        binaries.insert(0, ("baseline", args.baseline_binary.resolve()))
    artifacts = {}
    for label, path in binaries:
        with path.open("rb") as f:
            artifacts[label] = hashlib.file_digest(f, "sha256").hexdigest()
    result = {"schema_version": 1, "result_schema": "casita.local-cache.v1",
              "suite_id": "state-and-publication", "profile": args.profile,
              "environment": common.environment_metadata(args.work_dir), "artifacts": artifacts,
              "pressure": args.pressure, "trace_sync": args.trace_sync, "recent_trim": args.recent_trim,
              "allocations": args.allocations, "samples": []}
    for case in plans:
        for i in range(1, args.repetitions + 1):
            for label, binary in binaries if i % 2 else reversed(binaries):
                print(*case, label, i, flush=True)
                load = os.getloadavg() if hasattr(os, "getloadavg") else None
                run = run_one(binary, case, i, args)
                result["samples"].append({"status": "ok", "implementation": "casita", "variant": label,
                                          "workload": case, "repetition": i, "load": load,
                                          "operations": list(summarize(run["samples"])), "raw": run})
        common.write_atomic(args.output, json.dumps(result) + "\n")
    return 0
