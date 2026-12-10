# AGENTS.md

This repository is `gang-admission-atomicity-validator`: a zero-dependency
Node.js ESM deterministic validator and reference state machine for atomic
gang admission during scheduler rolling upgrades. It uses an injectable virtual
clock, in-process resource ledger, idempotent external-effect gateway, seeded
chaos campaigns and JSON SLA reports. It never touches real GPUs, volumes,
containers or cloud APIs.

## Commands

- `npm test` — runs `node --test --test-timeout=120000 test/*.test.js`; 15
  cases including the fast acceptance gate.
- `npm run acceptance:fast` — two seeded campaigns plus scripted chaos,
  recovery, bounds and P99 gates; writes
  `artifacts/gang-admission-report.json`.
- `npm run acceptance` — eight seeded campaigns and full benchmark samples;
  exits non-zero if any correctness or SLA gate fails.
- `npm run demo` — prints the deterministic rolling-upgrade scenario and stale
  command outcomes.
- `npm run check` — runs `node --check` over every `src/`, `test/` and
  `scripts/` JavaScript file.
- `npm run stress` — runs 64 high-fault seeded campaigns; optional
  `STRESS_SEEDS` and `STRESS_BASE` environment variables.

Keep `npm test`, `npm run check` and `npm run acceptance` green. Prefer
deterministic virtual clocks and synchronous gates over real sleeps. New
behavior needs a `node:test` case or an acceptance scenario/gate.

## Architecture invariants

- Gang admission is all-or-nothing: `findPlacement` and
  `ResourceRegistry.reservePlan` must validate/reserve every member before any
  external startup effect. A failed placement creates no partial hold.
- Every exclusive volume has at most one live owner in `ResourceRegistry`;
  numeric GPU/memory/CPU usage must never exceed node capacity after accepted
  transitions.
- Scheduler commands carry monotonic `term` fencing. Old terms must be rejected
  for new preparation/commit; expired or closed reservations must never return
  to `PREPARED`/`ACTIVE` through a late command.
- Reservation fence tokens are CAS credentials. Duplicate commits must be
  idempotent and must not invoke external starts twice.
- External effects use stable idempotency keys. A failed member start triggers
  compensation for every started member; release failures are retried by the
  reconciliation loop until ledger and gateway owners are clean.
- Expired uncommitted reservations release resources and requeue the gang until
  its admission deadline; terminal failures must not leave holds or external
  owners after drained scenarios.
- Recovery must replay the journal and reconstruct the registry/expiry heap;
  unconfirmed valid reservations and in-flight cleanup must be resumable.
- Keep hard memory bounds enforced: queue, gang, member, reservation, effect,
  normal-job and audit-ring counts/bytes. Do not turn audit/event history into
  an unbounded array.
- The protocol must not rely on preemption or hold-while-wait to resolve
  contention; that would reintroduce cyclic wait and preemption loops.
- Ordinary CPU/memory jobs share the same resource ledger but must continue
  during gang/rollout chaos; random fault injection is filtered to gang effect
  keys unless a test explicitly targets normal cleanup.
- Preserve the naive negative control: it must keep demonstrating partial side
  effects, double ownership, expired reactivation, preemption loops and
  permanent waits so the validator can detect the unsafe design.

## Code conventions

- Use ESM `.js` files and no runtime npm dependencies.
- Keep modules deterministic where possible; seeded RNG belongs in scenario
  generation, not in core state transitions except random IDs/tokens.
- Put protocol state in `src/authority.js` and low-level resource accounting in
  `src/resources.js`; keep `src/simulator.js` as workload/chaos orchestration.
- Do not add copyright/license headers. Do not commit or push unless the user or
  harness explicitly requests it.
- If changing SLA thresholds or workload profiles, regenerate
  `artifacts/gang-admission-report.json` with `npm run acceptance` and update
  `README.md`/`docs/design.md` with the measured result.
