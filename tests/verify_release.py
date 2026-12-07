#!/usr/bin/env python3
"""Fail-closed release checks against an explicitly supplied disposable PostgreSQL.

Logs/binaries and measured reports go outside the repository. No connection string
or subprocess command arguments are printed. No database is created/dropped by
this coordinator; each existing integration harness owns its temporary schemas.
"""
import argparse
from datetime import datetime, timezone
import hashlib
import json
import os
from pathlib import Path
import platform
import shutil
import subprocess
import sys
import time
from urllib.parse import urlsplit

ROOT = Path(__file__).resolve().parent.parent
REQUIRED_PACKAGES = {"durable-job-queue/internal/" + name for name in ("api", "bench", "demo", "queue", "worker")}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--output", required=True, type=Path, help="new evidence directory outside this repository")
    parser.add_argument("--docker", action="store_true", help="also require a successful production image build")
    args = parser.parse_args()
    dsn = os.environ.get("QUEUE_TEST_DSN", "")
    try:
        scheme = urlsplit(dsn).scheme
    except ValueError:
        scheme = ""
    if scheme not in ("postgres", "postgresql"):
        parser.error("set QUEUE_TEST_DSN to an explicit disposable PostgreSQL URL with schema privileges")
    output = args.output.resolve()
    if output == ROOT or ROOT in output.parents:
        parser.error("--output must be outside the repository; logs and binaries must not enter Git")
    for tool in ("go", "gofmt", "psql", "bash", "git") + (("docker",) if args.docker else ()):
        if not shutil.which(tool):
            parser.error(f"required executable unavailable: {tool}")
    try:
        output.mkdir(parents=True, exist_ok=False)
    except OSError:
        parser.error("--output must be a new writable directory; existing evidence is never replaced")
    (output / "bin").mkdir()
    report = {
        "format_version": 1,
        "checked_at_utc": datetime.now(timezone.utc).isoformat(),
        "status": "in_progress",
        "environment": {"platform": platform.platform(), "python": platform.python_version()},
        "steps": [],
        "container": "pending" if args.docker else "not_requested",
        "scope": "local disposable-database release verification; not a cloud deployment or production capacity claim",
    }

    def save():
        (output / "release_acceptance.json").write_text(json.dumps(report, indent=2) + "\n")

    def run(name, command, timeout=180):
        started = time.monotonic()
        step = {"name": name, "status": "running"}
        report["steps"].append(step)
        save()
        try:
            result = subprocess.run(command, cwd=ROOT, capture_output=True, text=True, timeout=timeout)
        except (OSError, subprocess.TimeoutExpired):
            step.update(status="failed", reason="executable failed to start or timed out")
            raise RuntimeError(name) from None
        (output / (name + ".log")).write_text(result.stdout + result.stderr)
        step.update(status="passed" if result.returncode == 0 else "failed",
                    exit_code=result.returncode, seconds=round(time.monotonic() - started, 3))
        save()
        if result.returncode:
            raise RuntimeError(name)
        print(f"PASS: {name}", flush=True)
        return result.stdout

    def go_suite(name, flags):
        text = run(name, ["go", "test", "-count=1", "-json", *flags, "./..."])
        events = [json.loads(line) for line in text.splitlines() if line.strip()]
        passed = [event for event in events if event.get("Action") == "pass" and event.get("Test")]
        skipped = [event for event in events if event.get("Action") == "skip" and event.get("Test")]
        tested_packages = {event["Package"] for event in passed}
        summary = {"top_level_passed": sum("/" not in event["Test"] for event in passed),
                   "subtests_passed": sum("/" in event["Test"] for event in passed),
                   "skipped_tests": len(skipped)}
        report[name] = summary
        if skipped or not REQUIRED_PACKAGES.issubset(tested_packages):
            report["steps"][-1].update(status="failed", reason="skipped tests or missing required integration packages")
            raise RuntimeError(name + "-coverage")
        save()

    try:
        report["source_commit"] = run("source-revision", ["git", "rev-parse", "HEAD"]).strip()
        report["working_tree_dirty"] = bool(run("source-status", ["git", "status", "--porcelain"]).strip())
        report["verifier_sha256"] = hashlib.sha256(Path(__file__).read_bytes()).hexdigest()
        report["environment"]["go"] = run("go-version", ["go", "version"]).strip()
        report["environment"]["postgres_client"] = run("psql-version", ["psql", "--version"]).strip()
        report["environment"]["postgres_server"] = run("database-probe", ["psql", dsn, "-X", "-At", "-v", "ON_ERROR_STOP=1", "-c", "SHOW server_version"]).strip()
        if run("format", ["gofmt", "-l", "."]).strip():
            report["steps"][-1].update(status="failed", reason="unformatted Go source")
            raise RuntimeError("format-coverage")
        run("vet", ["go", "vet", "./..."])
        run("build", ["go", "build", "-o", str(output / "bin") + os.sep, "./cmd/..."])
        go_suite("go-tests", [])
        go_suite("race-tests", ["-race"])
        run("sql-claims", ["bash", "tests/claim_integration.sh"])
        run("worker-sigterm", ["bash", "tests/worker_smoke.sh"])
        run("sigkill-recovery", [sys.executable, "-B", "tests/crash_recovery.py", "--report", str(output / "crash_recovery.json")])
        run("recovery-demo", ["go", "run", "./cmd/queue-demo", "--json", "--report", str(output / "failure_recovery_demo.json")])
        run("load-benchmark", ["go", "run", "./cmd/queue-bench", "--jobs", "80", "--duplicates", "16", "--producers", "4", "--workers", "2", "--report", str(output / "load_benchmark.json")])
        report["artifacts"] = {name: {"sha256": hashlib.sha256((output / name).read_bytes()).hexdigest()}
                               for name in ("crash_recovery.json", "failure_recovery_demo.json", "load_benchmark.json")}
        if args.docker:
            run("container-build", ["docker", "build", "-t", "durable-job-queue:release-verification", "."], timeout=600)
            report["container"] = "passed"
        report["status"] = "passed"
        save()
        print("PASS: release acceptance; evidence written outside the repository", flush=True)
        return 0
    except (RuntimeError, ValueError, KeyError, OSError):
        report["status"] = "failed"
        save()
        print("FAIL: release acceptance; inspect private evidence logs (connection details are not printed)", file=sys.stderr)
        return 1


if __name__ == "__main__":
    raise SystemExit(main())
