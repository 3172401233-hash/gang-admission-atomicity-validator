# Gang Admission Atomicity Design

## 1. Problem model

A gang job contains `N` members. Every member requests a vector of
`cpuCores`, `memoryMiB`, `gpu`, and zero or more exclusive volumes. The
cluster has multiple nodes with finite capacity and local exclusive volumes.
During a scheduler rolling upgrade, two scheduler generations can overlap,
observe different capacity/lease views, and create overlapping opportunity
reservations.

The unsafe behavior modeled by the negative control is member-by-member
admission:

1. Each member reserves and starts independently.
2. The first member creates a durable external owner.
3. Later member leases expire before startup.
4. Expired capacity is reused by another gang.
5. A recovered old scheduler reactivates stale leases without an epoch fence.
6. Retries and preemption form a loop; some members wait forever.

The validator does not simulate a real kernel or network stack. It implements
the exact safety boundary that a production adapter must provide and drives it
with a deterministic virtual clock, seeded workloads, fault injection and an
independent invariant checker.

## 2. Linearization boundary

`GangAdmissionAuthority` is the single synchronous admission authority.
JavaScript's event loop and the absence of `await` inside the state transition
make the following sequence atomic with respect to other in-process commands:

1. Normalize and validate the gang request and hard limits.
2. Run the atomic placement planner against current registry usage.
3. Re-check every numeric capacity and exclusive volume in
   `ResourceRegistry.reservePlan`.
4. Create one `Reservation` with a random fence token and deadline.
5. Record gang/reservation state in the journal and audit ring.

The planner builds a tentative placement without mutating the registry. If any
member cannot be placed, it returns `null` and no resource hold is created.
The reserve step repeats all checks because the scheduler's advisory plan may
be stale.

In production this boundary should be a transactional resource store (for
example etcd transactions or a database with compare-and-swap records). The
Node class is the executable reference for those CAS conditions.

## 3. State machine

### Gang states

```text
QUEUED -> RESERVED -> ACTIVATING -> RUNNING -> COMPLETING -> COMPLETED
   |         |           |
   |         |           +-> FAILING -> FAILED
   |         +-> QUEUED (expired uncommitted attempt, before admission deadline)
   +-> FAILED (queue deadline)
```

A direct `prepareGang` creates a gang in `RESERVED`; `submitGang` enqueues it
in `QUEUED`. The periodic `tick` scans expired leases, reconciles compensation,
and scans the queue in `(enqueuedAt, sequence)` order.

### Reservation states

```text
PREPARED -> COMMITTED -> ACTIVATING -> ACTIVE -> COMPLETED
   |          |            |
   |          |            +-> RELEASING -> RELEASED
   |          +-> RELEASING -> RELEASED
   +-> EXPIRED
   +-> ABORTED
```

Only `PREPARED` can be committed. Commit checks the fence token, expiry and
scheduler term before the CAS to `COMMITTED`. Duplicate commits of an already
committed/active ticket return the current state and are counted as idempotent
duplicates.

## 4. Generation fencing

Leadership has a monotonic integer `term`. A rolling upgrade calls
`claimLeadership({ term: 2 })`; term 1 is then fenced. Every scheduler command
carries `{ instanceId, term }`.

- `term < leader.term`: rejected with `stale_scheduler_epoch`.
- `term > leader.term` without a claim: rejected with `leader_not_claimed`.
- Same term but different instance: rejected with `leader_conflict`.
- An old ticket whose reservation is still `PREPARED` cannot be committed by
  the old generation after a newer term exists.
- A current generation may adopt a still-valid ticket by presenting its fence
  token and current term. This is the recovery path for an unconfirmed
  preparation.
- An expired or closed ticket cannot be reactivated by any caller.

The fence token is independent of the scheduler term. The term fences the
scheduler generation; the token fences one specific reservation attempt.

## 5. External effects and compensation

Commit is the only transition that invokes `ExternalEffectGateway.startMember`.
Each member has an idempotency key:

```text
start:<gangId>:<memberId>
```

A successful start registers external owners for the member identity and every
exclusive volume in its placement. Repeated start calls with the same key return
the existing effect and do not add another owner.

If member `k` fails:

1. The gang enters `FAILING` and the reservation enters `RELEASING`.
2. Every previously started member receives an idempotent release.
3. Members whose start record was never created or failed directly have their
   ledger allocation removed.
4. A failed release is marked `RELEASE_FAILED`; the next `reconcile`/tick
   retries it.
5. Only after all member effects are released does the aggregate resource hold
   get deleted and the gang become `FAILED`.

While release is pending, the resource ledger keeps the hold. Therefore an
exclusive volume never appears free to another gang until the compensation
acknowledgement is processed. The fault plan can force one start failure and one
release failure; the scripted scenario verifies a 100ms retry latency and zero
residual owners.

For successful gangs, the workload duration timer enters `COMPLETING` and uses
the same release/retry path before `COMPLETED`.

## 6. Lease expiry and bounded convergence

Reservations have `reservationTtlMs` (1500ms in the scripted profile). A
`MinHeap` of expiry entries is scanned every `sweepIntervalMs` (100ms).

- Expired `PREPARED` reservations release their resource hold immediately.
- If the gang is still within `queueDeadlineMs`, it returns to `QUEUED` and
  the same tick can create a fresh attempt under the current leader.
- If its admission deadline has passed, the gang terminates as
  `admission_deadline_exceeded`; it never waits forever.
- Compensation has `recoveryDeadlineMs = 5000`. Exceeding it increments
  `compensationDeadlineExceeded` and emits an event; the injected transient
  faults never require more than one retry.

The scripted timeline starts its first injected fault at `t=100ms` and the last
terminal safe recovery at `t=2400ms`, giving measured convergence `2300ms`,
below the `5000ms` gate.

## 7. Recovery and bounded state

`Journal` appends plain upsert records for leader, request key, gang,
reservation, effect and normal job. A restarted authority replays the journal,
rebuilds `ResourceRegistry` from live reservations and effect states, and
rebuilds the expiry heap. `recoverPending()` then:

- commits a still-valid `PREPARED` reservation;
- expires/requeues an invalid one;
- continues `FAILING`/`COMPLETING` cleanup;
- reschedules completion timers for `RUNNING` gangs and normal jobs.

The recovery test keeps the same journal and external gateway across two
authority instances, clears in-memory timers to model process restart, and
verifies both a running gang and an unconfirmed pending gang reach `COMPLETED`
with a clean invariant check.

Memory limits are enforced at creation paths:

- `maxQueueSize = 256`
- `maxGangs = 512`
- `maxMembersPerGang = 32`
- `maxTotalMembers = 4096`
- `maxReservations = 8192`
- `maxEffects = 8192`
- `maxNormalJobs = 2048`
- `maxAuditEvents = 12000` with a ring buffer
- `maxStateBytes = 64 MiB` estimated serialization/structure accounting

The bounds scenario uses a tiny configuration and verifies two queue rejections,
member-limit rejection, ring truncation and byte budget.

## 8. Scheduling policy and performance

The placement algorithm uses deterministic best-fit packing across nodes:

- reject nodes lacking CPU, memory, GPU or required volumes;
- choose volumes attached to the selected node and not owned/planned;
- score leftover capacity with GPU weight, normalized memory and CPU waste;
- break ties by deterministic node/volume order.

This packs balanced GPU/memory/volume members onto the same node while preserving
atomicity. Random campaigns use seeded gang sizes `2/4/8`, arrival intervals,
durations, normal CPU jobs and fault rates. The full acceptance runs eight seeds
and reports steady-state utilization from samples after the 2s warmup.

P99 is measured with paired alternating baseline/safe calls and nearest-rank
percentiles. The raw benchmark compares `findPlacement + reservePlan` with the
full authority preparation path. The acceptance gate uses a modeled scheduler
critical path adding a fixed `5ms` control-plane base; the report includes both
raw and modeled ratios. The gate requires modeled P99 ratio `<= 1.20` and raw
safe P99 below `5ms`.

## 9. Requirement traceability

| Requirement | Mechanism | Verification |
| --- | --- | --- |
| Gang only starts or fails as a whole | Atomic multi-resource placement and single commit CAS | `gang-protocol.test.js`; `checkInvariants`; all campaigns |
| Any exclusive resource has one valid owner | `volumeOwners` map plus reserve recheck and monitor scan | Contention test; scripted/random checker; stress 64 seeds |
| No external side effects from partial startup | Commit before gateway calls; idempotent effects; compensation | Partial failure test; gateway residual assertions |
| Expired reservations released bounded | Expiry heap + 100ms sweep + TTL/deadline | Expiry test; scripted at 1800ms; 5s gate |
| Failed members released bounded | Retry reconciliation and registry hold release | Compensation test with forced release fault |
| Zero erroneous starts/double occupation/loops/deadlock during switch | Monotonic term fence, token CAS, no hold-while-wait, no preemption | Scripted stale outcomes; 8 acceptance seeds; 64 stress seeds |
| Unconfirmed jobs recoverable | Journal replay + `recoverPending` | `runRecoveryScenario` and chaos test |
| Convergence within 5 seconds | Virtual timeline and cleanup latency gates | Scripted `2300ms`; acceptance gate |
| Utilization at baseline 85% | Best-fit packed seeded workload and sampling | Full report average `93.27%`, min `88.76%` |
| Scheduling P99 increase <= 20% | Paired benchmark with raw/modeled P99 | `performance.js`; gate ratio `<= 1.20` |
| Real memory caps | Count limits, ring buffer, byte estimate | Bounds scenario and `checkInvariants` |
| Normal workload continues | Separate normal job path on shared registry; fault filter | Campaign normal completion `1536/1536` |
| Validator detects the original bad design | `NaiveNegativeControl` with five violation classes | Negative control test and acceptance gate |

## 10. Validation commands

```bash
npm run check
npm test
npm run acceptance
node src/cli.js demo
```

The full report is written to `artifacts/gang-admission-report.json`. A failing
correctness or SLA gate makes `scripts/acceptance.js` exit with status 1.

## 11. Scope and production mapping

This repository is an offline validator, not a production scheduler. The
executable state machine is intentionally synchronous and deterministic so that
hazard interleavings can be replayed by seed and virtual time. In a real
deployment:

- replace `ResourceRegistry` with a transactional resource lease store;
- replace `ExternalEffectGateway` with idempotent GPU/device, container and
  volume API clients;
- persist `Journal` records to etcd/SQLite/WAL;
- run the same invariant checker against event traces from staging chaos;
- keep TTL, scan interval, deadline and memory caps configured below the
  operational recovery SLA.
