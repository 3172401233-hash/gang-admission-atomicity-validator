import assert from "node:assert/strict";
import { test } from "node:test";
import { GangAdmissionAuthority } from "../src/authority.js";
import { VirtualClock } from "../src/clock.js";
import { ExternalEffectGateway, FaultPlan } from "../src/gateway.js";
import { GangState } from "../src/model.js";
import { createCluster } from "../src/resources.js";
import { gangMembers } from "../src/simulator.js";
import { checkInvariants } from "../src/monitor.js";

const caller = { instanceId: "scheduler-test", term: 1 };

function createHarness(options = {}) {
  const clock = new VirtualClock(0);
  const cluster = options.cluster ?? createCluster({
    nodeCount: 1,
    gpuPerNode: 4,
    cpuCoresPerNode: 32,
    memoryMiBPerNode: 65536,
    volumesPerNode: 4,
  });
  const gateway = options.gateway ?? new ExternalEffectGateway({ faults: options.faults });
  const authority = new GangAdmissionAuthority({
    clock,
    cluster,
    gateway,
    config: options.config,
  });
  return { clock, cluster, gateway, authority };
}

test("gang is atomically started with every member and released after completion", () => {
  const { clock, authority, gateway } = createHarness();
  const prepared = authority.prepareGang(
    { jobId: "gang-ok", idempotencyKey: "gang-ok-key", durationMs: 50, members: gangMembers(4) },
    caller,
  );
  const committed = authority.commitGang(prepared.reservation, caller);

  assert.equal(committed.gang.state, GangState.RUNNING);
  assert.equal(authority.registry.volumeOwners.size, 4);
  assert.equal(gateway.owners.size, 8);

  clock.advance(100);
  const checker = checkInvariants(authority, { expectDrained: true });
  assert.equal(checker.ok, true, JSON.stringify(checker.violations));
  assert.equal(authority.getGang("gang-ok").state, GangState.COMPLETED);
  assert.equal(gateway.residualOwners().length, 0);
  assert.equal(authority.registry.holds.size, 0);
});

test("contending gang waits while exclusive resources have one owner and then recovers", () => {
  const { clock, authority } = createHarness();
  authority.submitGang(
    { jobId: "gang-a", idempotencyKey: "a-key", durationMs: 500, members: gangMembers(4) },
    caller,
  );
  authority.tick();
  assert.equal(authority.getGang("gang-a").state, GangState.RUNNING);

  authority.submitGang(
    { jobId: "gang-b", idempotencyKey: "b-key", durationMs: 500, members: gangMembers(4) },
    caller,
  );
  authority.tick();
  assert.equal(authority.getGang("gang-b").state, GangState.QUEUED);
  assert.equal(authority.registry.volumeOwners.size, 4);
  assert.ok([...authority.registry.volumeOwners.values()].every((owner) => owner.ownerId === "gang-a"));

  clock.advance(600);
  assert.equal(authority.getGang("gang-a").state, GangState.COMPLETED);
  authority.tick();
  assert.equal(authority.getGang("gang-b").state, GangState.RUNNING);

  clock.advance(600);
  const checker = checkInvariants(authority, { expectDrained: true });
  assert.equal(checker.ok, true, JSON.stringify(checker.violations));
  assert.equal(authority.getGang("gang-b").state, GangState.COMPLETED);
});

test("expired prepared lease releases, requeues the job, and stale commit is fenced", () => {
  const { clock, authority } = createHarness({ config: { reservationTtlMs: 300, sweepIntervalMs: 100 } });
  const prepared = authority.prepareGang(
    { jobId: "gang-expiry", idempotencyKey: "expiry-key", members: gangMembers(4) },
    caller,
  );

  clock.advance(301);
  authority.sweepExpired();
  assert.equal(authority.getGang("gang-expiry").state, GangState.QUEUED);
  assert.equal(authority.registry.holds.size, 0);

  authority.processQueue();
  assert.equal(authority.getGang("gang-expiry").state, GangState.RUNNING);
  assert.equal(authority.registry.volumeOwners.size, 4);

  assert.throws(
    () => authority.commitGang(prepared.reservation, caller),
    (error) => error.code === "reservation_expired",
  );

  authority.completeGang("gang-expiry");
  const checker = checkInvariants(authority, { expectDrained: true });
  assert.equal(checker.ok, true, JSON.stringify(checker.violations));
});

test("new scheduler epoch fences old preparation and commit but can adopt a valid ticket", () => {
  const { authority } = createHarness();
  const oldCaller = { instanceId: "old", term: 1 };
  const newCaller = { instanceId: "new", term: 2 };
  const prepared = authority.prepareGang(
    { jobId: "gang-epoch", idempotencyKey: "epoch-key", members: gangMembers(2) },
    oldCaller,
  );

  authority.claimLeadership(newCaller);
  assert.throws(
    () => authority.prepareGang(
      { jobId: "gang-late", idempotencyKey: "late-key", members: gangMembers(1) },
      oldCaller,
    ),
    (error) => error.code === "stale_scheduler_epoch",
  );
  assert.throws(
    () => authority.commitGang(prepared.reservation, oldCaller),
    (error) => error.code === "stale_scheduler_epoch",
  );

  const adopted = authority.commitGang(prepared.reservation, newCaller);
  assert.equal(adopted.gang.state, GangState.RUNNING);
  assert.equal(authority.counters.staleEpochRejected, 2);

  authority.completeGang("gang-epoch");
  const checker = checkInvariants(authority, { expectDrained: true });
  assert.equal(checker.ok, true, JSON.stringify(checker.violations));
});

test("partial external start failure compensates started members and retries release", () => {
  const faults = new FaultPlan({
    forceStartFailures: new Map([["start:gang-partial:m1", 1]]),
    forceReleaseFailures: new Map([["start:gang-partial:m0", 1]]),
  });
  const { clock, authority, gateway } = createHarness({ faults });

  const prepared = authority.prepareGang(
    { jobId: "gang-partial", idempotencyKey: "partial-key", members: gangMembers(4) },
    caller,
  );
  authority.commitGang(prepared.reservation, caller);

  assert.equal(authority.getGang("gang-partial").state, GangState.FAILING);
  assert.equal(gateway.owners.has("volume:vol-node-01-01"), true);

  clock.advance(100);
  authority.reconcile();

  assert.equal(authority.getGang("gang-partial").state, GangState.FAILED);
  assert.equal(gateway.residualOwners().length, 0);
  assert.equal(authority.registry.holds.size, 0);
  assert.ok(authority.cleanupLatencyMs.includes(100));
  assert.ok(authority.counters.compensationRetries >= 1);
  assert.equal(authority.counters.compensationDeadlineExceeded, 0);

  const checker = checkInvariants(authority, { expectDrained: true });
  assert.equal(checker.ok, true, JSON.stringify(checker.violations));
});

test("idempotent reservation and duplicate commit do not create second startup", () => {
  const { authority, gateway } = createHarness();
  const request = { jobId: "gang-idem", idempotencyKey: "same-key", members: gangMembers(1) };
  const first = authority.prepareGang(request, caller);
  const second = authority.prepareGang({ ...request, jobId: "different-job" }, caller);
  assert.equal(second.reservation.id, first.reservation.id);

  authority.commitGang(first.reservation, caller);
  const duplicate = authority.commitGang(first.reservation, caller);
  assert.equal(duplicate.duplicate, true);
  assert.equal(authority.counters.duplicateCommits, 1);
  assert.equal(gateway.duplicateStarts, 0);

  authority.completeGang("gang-idem");
  const checker = checkInvariants(authority, { expectDrained: true });
  assert.equal(checker.ok, true, JSON.stringify(checker.violations));
});

test("queue and member caps reject rather than growing without bound", () => {
  const { authority } = createHarness({
    config: { maxQueueSize: 2, maxGangs: 10, maxMembersPerGang: 2, maxTotalMembers: 4 },
  });
  authority.submitGang(
    { jobId: "q0", idempotencyKey: "q0", members: gangMembers(1) },
    caller,
  );
  authority.submitGang(
    { jobId: "q1", idempotencyKey: "q1", members: gangMembers(1) },
    caller,
  );
  assert.throws(
    () => authority.submitGang(
      { jobId: "q2", idempotencyKey: "q2", members: gangMembers(1) },
      caller,
    ),
    (error) => error.code === "queue_full",
  );
  assert.throws(
    () => authority.prepareGang(
      { jobId: "too-many", idempotencyKey: "too-many", members: gangMembers(3) },
      caller,
    ),
    (error) => error.code === "member_limit",
  );
  assert.equal(authority.snapshot().counts.queuedGangs, 2);
});
