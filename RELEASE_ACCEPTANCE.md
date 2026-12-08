# Durable Job Queue — local release acceptance

Verified December 6, 2026 against runtime source at `7901ba1dd6639129a1525ab9c262fc90764634ad`
plus the release verifier/CI/docs in this change. This is a local demonstration
release, not an authenticated public service or managed cloud deployment.

| Original criterion | Executable evidence |
| --- | --- |
| Equivalent idempotent submissions return the original job; mismatched requests conflict | PostgreSQL HTTP integration tests; concurrent replay/load benchmark |
| Competing claims are transactional; leases expire; only current owners/tokens can write | PostgreSQL lifecycle/failure tests and `tests/claim_integration.sh` |
| Bounded retries, visible terminal failure and retained attempts | Retry policy tests, exhausted-lease integration regressions, `tests/crash_recovery.py` |
| A killed worker is recovered by another worker | Actual SIGKILL test and `cmd/queue-demo`; no database clock rewriting in the process-level tests |
| Shutdown stops new claims and drains bounded active work | `tests/worker_smoke.sh` with live SIGTERM |
| Diagnostics and reproducible throughput/latency workload | Diagnostics integration tests and `cmd/queue-bench` with explicit workload/environment |
| Fresh database/build/test reproduction | `tests/verify_release.py`, failing on missing DSN, skipped tests, missing integration package coverage, or any failed command |

Fresh disposable PostgreSQL **16.2**, Go **1.23.12**, Linux x86_64: normal and race
runs each passed **24 top-level tests + 15 subtests**, with **zero skipped tests**.
Formatting, vet, all CLI builds, SQL claims, SIGTERM, actual SIGKILL/recovery,
two-worker demo and benchmark passed. The temporary server was stopped and its
data directory removed. Evidence was generated outside the repository, including
checksummed crash/demo/benchmark reports. Historical reports under `reports/`
retain their original Mac/PostgreSQL provenance and were not overwritten.

The fixed acceptance smoke workload submits **80 unique jobs + 16 idempotent
replays**, four producers/two workers, with every tenth job failing its first
attempt. These small local measurements exercise invariants and record latency;
they do not estimate production capacity or external side-effect latency. Exact
fresh timing is retained in the separately dated acceptance report rather than
substituted for the earlier benchmark.

Docker was unavailable in the local environment. Local acceptance reports say
`container: not_requested`; the PR CI gate separately requires and verifies the
production Dockerfile build. Cloud deployment remains optional and was not run.

Operational limits remain: execution is **at least once**; external effects need
idempotency even though queue result writes are token-fenced. A lost completion
response requires inspecting job status. API authentication/authorization and
Internet exposure hardening are not implemented. PostgreSQL availability,
backups, monitoring, load-specific capacity and external effects need independent
operational validation. Self-review and automated checks are not independent
review; publication of this acceptance change does not authorize merging it.
