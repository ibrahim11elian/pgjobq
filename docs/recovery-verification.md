# Reproducing worker-crash recovery

## Short demo

Needs Docker, Bash, and Node.js 22.11+; run from the repository root:

```bash
npm ci
npm run demo:recovery
```

The demo creates a fresh `postgres:18.6-alpine` container, publishes a random port on
`127.0.0.1`, overrides `DATABASE_URL` with its synthetic database, applies migrations, and
runs `npm run verify` (build, smoke, SIGKILL, then durability). Its exit trap removes only
the container it created and that container's volumes, including on test failure. No seed
or existing development database is needed. Downloading the image/dependencies requires
network access. An uncatchable termination of the demo shell can leave its container behind;
it is labeled `pgjobq.test=recovery-demo` for identification.

For an already provisioned **disposable test database**, the individual entry points are:

```bash
npm run build
npm run migrate:up
npm run smoke
npm run chaos
npm run chaos:durability
```

These commands use `DATABASE_URL` (or `.env`). They write and delete synthetic jobs and
create/drop shared `chaos_execution` and `chaos_effect` tables. Never point them at a
production or shared development database. Run them serially, with no API, worker, reaper,
scheduler, or retention process using the same database.

## Recorded verification — 2026-12-11–12 (Africa/Cairo)

Starting revision: `33cea11`. Dependencies installed with `npm ci` from the lockfile.
Only disposable databases and synthetic fixtures were used.

- Host: macOS 26.5.2, arm64; Node.js 22.23.4, npm 10.9.9.
- Database: PostgreSQL 18.6 Alpine, aarch64, Docker Desktop Linux VM. Also ran the
  unchanged baseline against PostgreSQL 17.11 Alpine.
- Docker engine: 10 CPUs, 8,319,504,384 bytes memory available to the Linux VM.
- Linux reproduction: Node.js 22.23.4 Alpine in the same Docker Desktop VM, using a
  separate database in the PostgreSQL 18.6 container. This is local Linux-container
  verification, not an observed GitHub Actions run or a native Linux performance result.

The unchanged baseline passed build, lint, smoke (54/54), SIGKILL (32/32), and durability
(10/10) on the first macOS runs against both database versions. API smoke separately
passed 55/55 against the built API on a random localhost port and a fresh PostgreSQL 18.6
database; readiness was checked at `/ready` before smoke ran.

A later `npm run demo:recovery` and the first Linux `npm run verify` exposed a timing
failure in durability: polling allowed fast workers to consume almost all fixtures in the
first two rounds. The third worker made no progress, so the check failed (9/10), even
though all 150 jobs eventually succeeded. This was a harness failure, with no observed
queue data loss.

The harness now completes 30 jobs per child, commits the next job's effect, and pauses
before recording completion. The parent observes that committed effect, kills the child,
and asserts `SIGKILL` for each of three rounds. It also requires three recovered jobs,
rather than merely any redelivery. No production queue code or migrations changed.

The corrected `npm run verify` passed in the Linux Node container: build, smoke 54/54,
SIGKILL 32/32, and durability 13/13. The fixed demo also passed locally, including with an inherited invalid `DATABASE_URL`
that it correctly overrode. These results
confirm the commands under Linux; the GitHub runner and remaining matrix combinations
were not executed locally.

## What the checks establish

`npm run chaos` kills each child after its effect is committed and before job completion,
waits for the real three-second lease to expire, then uses the reaper and claim/completion
SQL for the second delivery:

```text
deliveries=2  effects=1  final=succeeded   # idempotent handler
deliveries=2  effects=2  final=succeeded   # naive control
32/32 checks passed
```

The naive control demonstrates the duplicate-effect window. The queue supplies
at-least-once delivery; the handler supplies effect deduplication.

The fixed durability scenario uses 150 jobs, three kills, two-second leases, and an
in-process finisher after lease expiry. Both corrected runs recorded:

```text
round 1: killed worker after 30 completions (30/150 terminal)
round 2: killed worker after 30 completions (60/150 terminal)
round 3: killed worker after 30 completions (90/150 terminal)
after kills: {"available":57,"running":3,"succeeded":90}
final states: {"succeeded":150}
3 job(s) were re-delivered after a worker died
13/13 checks passed
```

## Named limits

- **Worker death only:** PostgreSQL remains running. Database connection loss/restart,
  primary failover, disk failure, host power loss, and replication durability are untested.
- **Sequential redelivery:** the old child has exited before reaping. The fixture's
  `INSERT ... WHERE NOT EXISTS` effect helper is sufficient for these sequential attempts;
  it is not safe against overlapping attempts. Production handlers need downstream
  idempotency or a unique marker committed in the same transaction as the effect, as shown
  in [delivery guarantees](delivery-guarantees.md#holding-up-your-end-writing-an-idempotent-handler).
- **Low-level recovery path:** victims directly call claim/effect/completion SQL. The
  smoke test exercises `WorkerPool`, but these kills do not establish its heartbeat,
  cooperative timeout, graceful shutdown, or standalone worker behavior under failure.
- **Bounded fixture:** 150 acknowledgments and three kills demonstrate this scenario,
  not a universal zero-loss or exactly-once guarantee. Durability compares aggregate
  terminal/effect counts and redeliveries, not an independent per-ID audit trail.
- **CI execution:** `.github/workflows/ci.yml` runs both harnesses serially before API
  background loops, with three-minute step timeouts, on its existing PostgreSQL 14/18 and
  Node 22/24 matrix. Hosted execution and the other version combinations still need CI
  confirmation; no push or remote workflow run was performed here.
- **Performance:** no new throughput/bloat benchmarks were run. The historical Windows
  measurements in [the benchmark report](../bench/REPORT.md) retain their original environment.
