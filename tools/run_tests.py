"""Run PSIMpy unit tests or prepare and run the offline integration suite."""

import argparse
import hashlib
import json
import os
from pathlib import Path
import re
import subprocess
import sys
import tempfile
import unittest


ROOT = Path(__file__).resolve().parents[1]
LOCK = Path(__file__).with_name("test-revisions.json")
PARALLEL_RECOVERY_BASELINE = "216d982e0ad325ec185ebca1a7ef8f5bd578049b"
ARTIFACT_VARIABLES = ("BIM_BRIDGE_TEST_HARNESS", "BIM_BRIDGE_INTEROP_ARTIFACT")
REQUIRED_TESTS = {
    "test_parallel_roundtrip.ParallelRoundTripTests.test_cancellation_recovers_across_processes_at_durable_boundaries",
    "test_parallel.ParallelTests.test_stale_cancel_is_fenced_after_older_client_finishes",
    "test_binary_spatial.BinarySpatialTests.test_real_csharp_writer_binary_arrays_dedup_and_placements",
    "test_parallel_roundtrip.ParallelRoundTripTests.test_control_revision_crash_windows_resume_without_new_identity",
    "test_parallel_roundtrip.ParallelRoundTripTests.test_real_manager_worker_pipeline_and_python_scheduler",
    "test_parallel_roundtrip.ParallelRoundTripTests.test_python_process_crash_and_restart_resume_same_remote_tasks_and_ready_files",
    "test_protocol_roundtrip.ProtocolRoundTripTests.test_real_manager_and_worker_roundtrip_with_upload_and_download_faults",
}


def run(*args, cwd=ROOT, env=None):
    print("+", subprocess.list2cmdline([str(arg) for arg in args]), flush=True)
    subprocess.run(args, cwd=cwd, env=env, check=True)


def capture(*args, cwd=ROOT):
    return subprocess.check_output(args, cwd=cwd, text=True).strip()


def checkout(spec, local, destination):
    revision = spec["revision"]
    if local:
        local = local.resolve(strict=True)
        actual = capture("git", "rev-parse", "HEAD", cwd=local)
        if actual != revision:
            raise ValueError(f"{local} has HEAD {actual}; expected {revision}")
        run("git", "clone", "--no-local", "--no-checkout", str(local), destination)
    else:
        destination.mkdir()
        run("git", "init", "--quiet", destination)
        run("git", "fetch", "--no-tags", "--depth=1", spec["url"], revision, cwd=destination)
    run("git", "checkout", "--quiet", "--detach", revision, cwd=destination)
    actual = capture("git", "rev-parse", "HEAD", cwd=destination)
    if actual != revision:
        raise ValueError(f"{destination} checked out {actual}; expected {revision}")


def verify_artifact(path):
    expected = path.with_suffix(".sha256").read_text(encoding="ascii").strip()
    if not re.fullmatch(r"[0-9a-fA-F]{64}", expected):
        raise ValueError(f"Invalid SHA-256 in {path.with_suffix('.sha256')}")
    with path.open("rb") as stream:
        if stream.read(8) != b"BBSPAT2\n":
            raise ValueError(f"Unexpected binary format in {path}")
        stream.seek(0)
        digest = hashlib.sha256()
        for block in iter(lambda: stream.read(1024 * 1024), b""):
            digest.update(block)
    if digest.hexdigest() != expected.lower():
        raise ValueError(f"SHA-256 mismatch for {path}")
    print(f"Verified spatial.bbsp SHA-256 {digest.hexdigest()}", flush=True)


def prepare(work, args, env):
    exists = subprocess.run(
        ["git", "cat-file", "-e", f"{PARALLEL_RECOVERY_BASELINE}^{{commit}}"],
        cwd=ROOT, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL,
    )
    if exists.returncode:
        raise ValueError(
            f"Missing PSIMpy recovery baseline {PARALLEL_RECOVERY_BASELINE}. "
            "Fetch the full history from a clone containing this revision "
            "(see docs/testing.md), then rerun full."
        )
    sdk = capture("dotnet", "--version", cwd=work)
    if sdk.split(".")[0] != "9":
        raise ValueError(f".NET SDK 9 is required; dotnet selected {sdk}")
    print(f"Using .NET SDK {sdk}", flush=True)
    lock = json.loads(LOCK.read_text(encoding="utf-8"))
    manager = work / "PSIM_BIM_Workers_Manager"
    worker = work / "AdvancedTools-PSIM_ADMIN-"
    checkout(lock["manager"], args.manager, manager)
    checkout(lock["worker"], args.worker, worker)
    run(sys.executable, ROOT / "tools" / "sync_contracts.py", "--check",
        "--manager", manager, "--worker", worker, "--python", ROOT)

    projects = manager / "BIM Workerks Manager" / "tests"
    name = "Pilot.BimBridge.TestHarness"
    integration = "Pilot.BimBridge.IntegrationTests"
    output = work / "bin"
    build_options = ["--artifacts-path", work / "artifacts", "-c", "Release",
                     f"-p:BimBridgeBuildRoot={output}", "--disable-build-servers"]
    run("dotnet", "build", projects / name / f"{name}.csproj", *build_options, env=env)
    fixture = work / "interop"
    fixture.mkdir()
    run("dotnet", "test", projects / integration / f"{integration}.csproj",
        *build_options, "--no-build",
        "--filter", "FullyQualifiedName~BinaryWriterDeduplicatesMeshesAndProducesExactHash",
        env=dict(env, BIM_BRIDGE_INTEROP_OUTPUT=str(fixture)))
    dll = output / name / "release" / f"{name}.dll"
    artifact = fixture / "spatial.bbsp"
    if not dll.is_file():
        raise FileNotFoundError(f"Missing harness DLL: {dll}")
    verify_artifact(artifact)
    env.update(zip(ARTIFACT_VARIABLES, map(str, (dll, artifact))))


def test_ids(suite):
    for test in suite:
        if isinstance(test, unittest.TestSuite):
            yield from test_ids(test)
        else:
            yield test.id()


def execute_tests(full):
    if full:
        for variable in ARTIFACT_VARIABLES:
            path = os.environ.get(variable)
            if not path or not Path(path).is_file():
                raise ValueError(f"Missing required integration component: {variable}")
    tests = unittest.defaultTestLoader.discover(str(ROOT / "tests"))
    if full:
        missing = REQUIRED_TESTS.difference(test_ids(tests))
        if missing:
            raise ValueError(f"Required integration tests were not discovered: {sorted(missing)}")
    result = unittest.TextTestRunner(verbosity=2).run(tests)
    if full and result.skipped:
        print("The full test suite must run without skips.", file=sys.stderr)
        return 1
    return 0 if result.wasSuccessful() else 1


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("mode", choices=("unit", "full"))
    parser.add_argument("--manager", type=Path, help="local Manager checkout at the locked revision")
    parser.add_argument("--worker", type=Path, help="local Worker checkout at the locked revision")
    parser.add_argument("--execute-tests", action="store_true", help=argparse.SUPPRESS)
    args = parser.parse_args()
    if sys.version_info < (3, 10):
        parser.error("Python 3.10 or newer is required.")
    full = args.mode == "full"
    try:
        if args.execute_tests:
            return execute_tests(full)
        env = os.environ.copy()
        for variable in (*ARTIFACT_VARIABLES, "BIM_BRIDGE_INTEROP_OUTPUT", "BIM_BRIDGE_HARNESS_ROOT"):
            env.pop(variable, None)
        env["PYTHONPATH"] = os.pathsep.join(map(str, (ROOT / "src", ROOT / "tests")))
        env["PYTHONIOENCODING"] = "utf-8"
        with tempfile.TemporaryDirectory(prefix="psimpy-tests-") as directory:
            work = Path(directory)
            scratch = work / "tmp"
            scratch.mkdir()
            env.update(TEMP=str(scratch), TMP=str(scratch), TMPDIR=str(scratch))
            if full:
                prepare(work, args, env)
            run(sys.executable, Path(__file__).resolve(), args.mode, "--execute-tests", env=env)
    except (OSError, ValueError, subprocess.CalledProcessError) as error:
        print(f"PSIMpy test run failed: {error}", file=sys.stderr)
        return 1
    except KeyboardInterrupt:
        return 130
    return 0


if __name__ == "__main__":
    sys.exit(main())
