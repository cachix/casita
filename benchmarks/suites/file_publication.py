"""Measure one archive publication or workspace attachment in a warm repository."""
from __future__ import annotations

import argparse
import hashlib
import json
from pathlib import Path
import tempfile
import tomllib
import uuid

from benchmarks.suites import repository as common
from benchmarks.suites.casitar_scaling import ArchiveAdapter


def prepare(binary, work):
    adapter = ArchiveAdapter(str(binary.resolve()))
    work.mkdir()
    env = {**adapter.env(), "HOME": str(work), "XDG_DATA_HOME": str(work / "data")}
    # Initialize the global repository outside timing, in a disposable home.
    common.run_checked(adapter.cli_command("init"), cwd=work, env=env)
    source = work / "tree"
    source.mkdir()
    (source / "file").write_bytes(b"publication fixture")
    repository = work / "source"
    adapter.init(repository)
    adapter.import_tree(repository, source)
    create = adapter.command(repository, "archive", "create", "--root", "bench/current",
                             "--output", "result.casitar")
    common.run_checked(create, cwd=work, env=env)
    common.run_checked(adapter.cli_command("archive", "verify", "result.casitar"), cwd=work, env=env)
    expected = (work / "result.casitar").read_bytes()
    return adapter, env, create, expected


def measure(fixture, directory, variant, repetition):
    adapter, env, create, expected = fixture
    directory.mkdir()
    marker = directory / ".casita"
    archive = directory / "result.casitar"
    identity = None
    for operation, command in [
        ("archive-create", create), ("archive-replace", [*create, "--force"]),
        ("init-create", adapter.cli_command("init")), ("init-reuse", adapter.cli_command("init")),
    ]:
        if operation == "archive-replace":
            archive.write_bytes(b"previous")
        result = common.measured_command(common.CommandSpec([command], directory, env),
                                         directory / "stdout", directory / "stderr")
        if operation.startswith("archive"):
            if archive.read_bytes() != expected or list(directory.glob(".*.casitar-tmp-*")):
                raise common.BenchmarkError("published archive differs or left a staged file")
            gate = "verified archive bytes and temporary cleanup"
        else:
            contents = marker.read_text()
            header, _, body = contents.partition("\n")
            value = tomllib.loads(body)["workspace"]
            if header != "casita-workspace-v1" or str(uuid.UUID(value)) != value:
                raise common.BenchmarkError("invalid workspace marker")
            if operation == "init-create":
                identity = contents
            if contents != identity or value not in (directory / "stdout").read_text():
                raise common.BenchmarkError("workspace identity changed")
            if list(directory.glob(".casita-tmp-*")):
                raise common.BenchmarkError("workspace initialization left a staged marker")
            gate = "valid marker, matching workspace UUID and temporary cleanup"
        yield {"operation": operation, "variant": variant, "repetition": repetition,
               "status": "ok", "correctness": gate, **result}


def build_parser():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--casita-bin", type=Path, default=Path("target/release/casita"))
    parser.add_argument("--baseline-bin", type=Path)
    parser.add_argument("--repetitions", type=int, default=10)
    parser.add_argument("--output", type=Path, required=True)
    return parser


def main(argv=None):
    parser = build_parser()
    args = parser.parse_args(argv)
    if args.repetitions < 1:
        parser.error("repetitions must be positive")
    binaries = {"candidate": args.casita_bin}
    if args.baseline_bin:
        binaries["baseline"] = args.baseline_bin
    samples = []
    with tempfile.TemporaryDirectory(prefix="casita-publication-") as temporary:
        work = Path(temporary)
        environment = common.environment_metadata(work)
        fixtures = {name: prepare(binary, work / name) for name, binary in binaries.items()}
        for repetition in range(1, args.repetitions + 1):
            for name in (fixtures if repetition % 2 else reversed(fixtures)):
                samples.extend(measure(fixtures[name], work / name / str(repetition), name, repetition))
    digests = {}
    for name, binary in binaries.items():
        with binary.open("rb") as handle:
            digests[name] = hashlib.file_digest(handle, "sha256").hexdigest()
    common.write_atomic(args.output, json.dumps({
        "schema_version": 1, "result_schema": "casita.file-publication.v1", "suite_id": "casitar",
        "environment": environment, "configuration": {"binary_sha256": digests,
            "repetitions": args.repetitions, "variant_order": "alternating" if args.baseline_bin else "single"},
        "samples": samples,
    }, indent=2) + "\n")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
