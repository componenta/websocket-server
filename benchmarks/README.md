# Runtime benchmarks

PHPBench has its own Composer project under `tools/phpbench`. Its dependency on the abandoned `doctrine/annotations` package stays out of the server and test installations. Run `composer install` at the repository root first. With Composer 2.8 or later, `composer bench` installs the tool and runs the benchmarks.

```bash
composer bench
# To install just the tool and run a single subject
composer install --working-dir=tools/phpbench
vendor/phpbench-tools/bin/phpbench run --filter=benchSmallEcho --report=aggregate
```

The comparative group measures frame encoding and decoding (64-byte and 1-MiB payloads), HTTP upgrade acceptance and rejection, message assembly, small-message echo, queued bursts, partial writes and connection creation/cleanup. The current-only runtime group measures deferred callbacks, timer registration and cancellation, pending handshakes, matched Ping/Pong and the completed closing handshake. The baseline does not implement the same runtime contracts for the latter group. Each subject uses explicit revolutions, warmup and seven isolated iterations. Correctness checks remain enabled. No fixed timing threshold is enforced on a shared CI runner. PHPBench reports time per revolution, peak process memory and statistical dispersion.

The comparative workflow runs the same subjects against pre-refactor commit `2e547491d07bd0840dd0bff674b35c145fd0acc6` and the checked-out revision. Both load the same Composer dependencies and use the same PHP binary on each runner. The bootstrap verifies which source tree is loaded. The environment variable `WEBSOCKET_BENCH_SOURCE` selects the source directory. For a local comparison:

```bash
git worktree add --detach /tmp/ws-baseline 2e547491d07bd0840dd0bff674b35c145fd0acc6
WEBSOCKET_BENCH_SOURCE=/tmp/ws-baseline/src vendor/phpbench-tools/bin/phpbench run --group=comparative --tag=baseline --report=aggregate
vendor/phpbench-tools/bin/phpbench run --group=comparative --tag=head --ref=baseline --report=aggregate
vendor/phpbench-tools/bin/phpbench run --group=runtime --report=aggregate
```

Current connection benchmarks include shared buffer budgets (one pair per fixture, reused across connections) and the restricted application handle. Frame benchmarks use independently specified wire data. Small-message subjects do not allocate unrelated large payload fixtures. The baseline uses its original public transport API. The socket double excludes kernel/network costs; these are not end-to-end throughput or total RSS measurements. The network group uses a real PHP server on an ephemeral loopback port: 512 echo messages in batches across 32 established TCP connections, and a batch of 32 sequential HTTP upgrades and complete closing handshakes. Server startup and fixture connection setup are excluded where appropriate. The network group requires loopback sockets and subprocess execution and is verified on Linux CI. These are bounded network workloads, not a sustained load or production RSS test. Run them with `vendor/phpbench-tools/bin/phpbench run --group=network --report=aggregate`. Results are saved as CI artifacts and are not committed.

The workflow also compares the frame codec, connection lifecycle, small-message and handshake hot paths against the recent pre-optimization checkpoint `66b4dec0b93c5420a52aa72c098aad57e6e4b899` on the same runner. The manual workflow input `checkpoint` accepts a different full commit SHA. These additional PHPBench reports distinguish recent optimization effects from changes accumulated since the original baseline.

The `checkpoint-runtime` group compares the cost of dispatching 1,000 readable events with 1,000 future timers against the recent runtime-compatible checkpoint. It uses a fixed clock and a synthetic ready selector to measure timer bookkeeping. PHPBench uses each revision's fixtures for the runtime and network subjects, with shared dependencies and result storage.

The network subjects use equivalent echo fixtures from both revisions with the shared dependencies. The child server verifies that its source belongs to the requested revision. `WEBSOCKET_BENCH_SOURCE` must be unset when running a stress test intended to validate the working tree. Network timings can vary with runner scheduling; use the isolated dispatch subject to distinguish event-loop bookkeeping from kernel and client costs.

The `StreamSocketBench` subjects use a real Unix stream pair to measure a 64-byte write/read and an empty nonblocking read, excluding connection setup, frame processing and event-loop dispatch. They run in the runtime-compatible checkpoint comparison and verify typed outcomes and exact bytes.

The `network-backends` job runs the same warmed TCP workload twice on one Linux runner with Select, Revolt StreamSelect and Revolt uv. The second trial reverses the order. The artifact records PHP, the driver, descriptor limits, and the tested revision. The stress JSON includes sampled RSS, CPU time, echo throughput with the workload's pacing, barrier round-trip p50/p95/p99, timer lag, shutdown time and callback counts. These measurements describe the loopback workload. The TCP stress jobs also run the longer acceptance suite independently against each backend.
