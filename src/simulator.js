import { GangAdmissionAuthority } from "./authority.js";
import { VirtualClock } from "./clock.js";
import { ExternalEffectGateway, FaultPlan } from "./gateway.js";
import { Journal } from "./ledger.js";
import { checkInvariants, runNaiveNegativeControl } from "./monitor.js";
import { DEFAULT_CONFIG } from "./model.js";
import { createCluster } from "./resources.js";
import { average, mulberry32, percentile, round } from "./util.js";

export function gangMembers(size, overrides = {}) {
  return Array.from({ length: size }, (_, index) => ({
    memberId: `m${index}`,
    cpuCores: 2,
    memoryMiB: 16384,
    gpu: 1,
    volumeCount: 1,
    ...overrides,
  }));
}

function createAuthority({ clock, cluster, config = {}, faults, gateway, journal }) {
  const mergedConfig = { ...DEFAULT_CONFIG, ...config };
  const effectiveGateway = gateway ?? new ExternalEffectGateway({
    maxEffects: mergedConfig.maxEffects,
    faults: faults ?? new FaultPlan(),
  });
  return new GangAdmissionAuthority({
    clock,
    cluster,
    config: mergedConfig,
    gateway: effectiveGateway,
    journal,
  });
}

export function runScriptedScenario() {
  const clock = new VirtualClock(0);
  const cluster = createCluster({
    nodeCount: 2,
    gpuPerNode: 4,
    cpuCoresPerNode: 32,
    memoryMiBPerNode: 65536,
    volumesPerNode: 4,
  });
  const config = {
    reservationTtlMs: 1500,
    sweepIntervalMs: 100,
    queueMaxAgeMs: 6000,
    recoveryDeadlineMs: 5000,
  };
  const faults = new FaultPlan({
    forceStartFailures: new Map([["start:gang-partial:m1", 1]]),
    forceReleaseFailures: new Map([["start:gang-partial:m0", 1]]),
  });
  const gateway = new ExternalEffectGateway({ faults, maxEffects: DEFAULT_CONFIG.maxEffects });
  const authority = createAuthority({ clock, cluster, config, gateway });
  authority.start();

  const oldCaller = { instanceId: "scheduler-old", term: 1 };
  const newCaller = { instanceId: "scheduler-new", term: 2 };
  const staleRejections = [];
  const timeline = [];
  let partialTicket = null;
  let crossTicket = null;
  let epochTicket = null;

  const schedule = (at, label, callback) => {
    clock.schedule(at, () => {
      timeline.push({ at: clock.nowMs(), label });
      callback();
    });
  };

  const staleCommit = (label, ticket, caller) => {
    try {
      authority.commitGang(ticket, caller);
      staleRejections.push({ label, at: clock.nowMs(), accepted: true });
    } catch (error) {
      staleRejections.push({
        label,
        at: clock.nowMs(),
        code: error.code,
        message: error.message,
      });
    }
  };

  schedule(100, "partial gang: first start succeeds, second fails", () => {
    const prepared = authority.prepareGang(
      { jobId: "gang-partial", idempotencyKey: "key-partial", durationMs: 4000, members: gangMembers(4) },
      oldCaller,
    );
    partialTicket = prepared.reservation;
    authority.commitGang(partialTicket, oldCaller);
  });

  schedule(300, "old generation prepares cross-contended gang with short admission deadline", () => {
    const prepared = authority.prepareGang(
      { jobId: "gang-cross", idempotencyKey: "key-cross", durationMs: 600, queueDeadlineMs: 1000, members: gangMembers(4) },
      oldCaller,
    );
    crossTicket = prepared.reservation;
  });

  schedule(500, "old generation prepares fenced-epoch reservation", () => {
    const prepared = authority.prepareGang(
      { jobId: "gang-stale-epoch", idempotencyKey: "key-stale-epoch", durationMs: 300, members: gangMembers(2) },
      oldCaller,
    );
    epochTicket = prepared.reservation;
  });

  schedule(700, "rolling upgrade: new scheduler acquires term 2", () => {
    authority.claimLeadership(newCaller);
  });

  schedule(900, "new generation enqueues competing gang B", () => {
    authority.submitGang(
      { jobId: "gang-b", idempotencyKey: "key-b", durationMs: 600, members: gangMembers(4) },
      newCaller,
    );
  });

  schedule(1200, "recovered old scheduler replays closed partial ticket", () => {
    staleCommit("partial_closed_commit", partialTicket, oldCaller);
  });

  schedule(1500, "old scheduler commits a still-prepared term-1 ticket", () => {
    staleCommit("stale_epoch_commit", epochTicket, oldCaller);
  });

  schedule(2200, "old scheduler reactivates expired cross reservation", () => {
    staleCommit("expired_cross_commit", crossTicket, oldCaller);
  });

  clock.runUntil(4200);

  const checker = checkInvariants(authority, { expectDrained: true });
  const gangs = [...authority.gangs.values()].map((gang) => authority.getGang(gang.jobId));
  const lastTerminalAt = Math.max(...gangs.map((gang) => gang.completedAt ?? 0));
  const faultStartedAt = 100;
  const convergenceMs = Math.max(0, lastTerminalAt - faultStartedAt);
  const negativeControl = runNaiveNegativeControl();

  return {
    name: "scripted-rolling-upgrade",
    passed: checker.ok && convergenceMs <= 5000 && staleRejections.every((item) => item.code !== undefined),
    convergenceMs,
    faultStartedAt,
    lastTerminalAt,
    timeline,
    staleRejections,
    checker,
    negativeControl,
    counters: { ...authority.counters },
    utilization: authority.registry.utilization(),
    cleanupLatencyMs: [...authority.cleanupLatencyMs],
    gangs: gangs.map((gang) => ({
      jobId: gang.jobId,
      state: gang.state,
      completedAt: gang.completedAt,
      cleanupLatencyMs: gang.cleanupLatencyMs,
      failureReason: gang.failureReason,
    })),
  };
}

export function runRandomCampaign(options = {}) {
  const seed = options.seed ?? 1;
  const durationMs = options.durationMs ?? 12000;
  const drainMs = options.drainMs ?? 8000;
  const rng = mulberry32(seed);
  const clock = new VirtualClock(0);
  const cluster = createCluster({
    nodeCount: options.nodeCount ?? 16,
    gpuPerNode: 8,
    cpuCoresPerNode: 64,
    memoryMiBPerNode: 131072,
    volumesPerNode: 8,
  });
  const faults = new FaultPlan({
    seed: seed * 7919 + 17,
    startFailureRate: options.startFailureRate ?? 0.012,
    releaseFailureRate: options.releaseFailureRate ?? 0.035,
    keyFilter: (key) => key.startsWith("start:gang-r"),
  });
  const authority = createAuthority({
    clock,
    cluster,
    config: {
      reservationTtlMs: 1200,
      sweepIntervalMs: 100,
      queueMaxAgeMs: 6000,
      recoveryDeadlineMs: 5000,
    },
    faults,
  });
  authority.start();

  const samples = [];
  const sample = () => {
    const utilization = authority.registry.utilization();
    samples.push({ at: clock.nowMs(), ...utilization });
    clock.schedule(100, sample);
  };
  clock.schedule(0, sample);

  let gangSequence = 0;
  let normalSequence = 0;
  let gangArrivals = 0;
  let normalArrivals = 0;
  const staleAttacks = [];

  const arriveGang = () => {
    if (clock.nowMs() >= durationMs) return;
    gangArrivals += 1;
    gangSequence += 1;
    const roll = rng();
    const size = roll < 0.35 ? 2 : roll < 0.72 ? 4 : 8;
    const jobId = `gang-r${seed}-${String(gangSequence).padStart(4, "0")}`;
    authority.submitGang(
      {
        jobId,
        idempotencyKey: `${jobId}-key`,
        durationMs: 900 + Math.floor(rng() * 1800),
        members: gangMembers(size),
      },
      { instanceId: "scheduler-current", term: authority.leader.term },
    );
    clock.schedule(35 + rng() * 55, arriveGang);
  };

  const arriveNormal = () => {
    if (clock.nowMs() >= durationMs) return;
    normalArrivals += 1;
    normalSequence += 1;
    const jobId = `normal-r${seed}-${String(normalSequence).padStart(4, "0")}`;
    authority.submitNormalJob({
      jobId,
      cpuCores: 1,
      memoryMiB: 512,
      gpu: 0,
      volumeCount: 0,
      durationMs: 200 + Math.floor(rng() * 800),
    });
    clock.schedule(25 + rng() * 75, arriveNormal);
  };

  const rolloutAt = Math.min(3000, Math.floor(durationMs / 3));
  clock.schedule(150, arriveGang);
  clock.schedule(50, arriveNormal);
  clock.schedule(rolloutAt, () => {
    authority.claimLeadership({ instanceId: "scheduler-new-generation", term: 2 });
  });
  clock.schedule(rolloutAt + 200, () => {
    try {
      authority.claimLeadership({ instanceId: "scheduler-old-generation", term: 1 });
      staleAttacks.push({ at: clock.nowMs(), code: "unexpected_accept" });
    } catch (error) {
      staleAttacks.push({ at: clock.nowMs(), code: error.code });
    }
  });
  clock.schedule(rolloutAt + 500, () => {
    try {
      authority.submitGang(
        { jobId: `gang-stale-${seed}`, idempotencyKey: `stale-${seed}`, members: gangMembers(1) },
        { instanceId: "scheduler-old-generation", term: 1 },
      );
      staleAttacks.push({ at: clock.nowMs(), code: "unexpected_accept" });
    } catch (error) {
      staleAttacks.push({ at: clock.nowMs(), code: error.code });
    }
  });

  clock.runUntil(durationMs + drainMs);
  const checker = checkInvariants(authority, { expectDrained: true });
  const steadySamples = samples.filter((sampleItem) => sampleItem.at >= 2000 && sampleItem.at <= durationMs);
  const balancedValues = steadySamples.map((sampleItem) => sampleItem.balanced);
  const gpuValues = steadySamples.map((sampleItem) => sampleItem.gpu);
  const cleanup = [...authority.cleanupLatencyMs].sort((left, right) => left - right);

  return {
    name: `random-campaign-${seed}`,
    seed,
    passed: checker.ok && authority.counters.compensationDeadlineExceeded === 0,
    checker,
    utilizationBalancedAverage: round(average(balancedValues), 5),
    utilizationGpuAverage: round(average(gpuValues), 5),
    utilizationBalancedP99: round(percentile(balancedValues, 0.99), 5),
    sampleCount: samples.length,
    arrivals: { gangs: gangArrivals, normal: normalArrivals },
    staleAttacks,
    counters: { ...authority.counters },
    cleanupMaxMs: cleanup.length ? cleanup[cleanup.length - 1] : 0,
    cleanupP99Ms: round(percentile(cleanup, 0.99), 3),
    authority,
  };
}

export function runRecoveryScenario() {
  const clock = new VirtualClock(0);
  const cluster = createCluster({
    nodeCount: 2,
    gpuPerNode: 4,
    cpuCoresPerNode: 32,
    memoryMiBPerNode: 65536,
    volumesPerNode: 4,
  });
  const journal = new Journal();
  const gateway = new ExternalEffectGateway();
  const config = { reservationTtlMs: 1500, sweepIntervalMs: 100 };

  const first = createAuthority({ clock, cluster, config, gateway, journal });
  const running = first.prepareGang(
    { jobId: "recovery-running", idempotencyKey: "recovery-running-key", durationMs: 800, members: gangMembers(4) },
    { instanceId: "scheduler-a", term: 1 },
  );
  first.commitGang(running.reservation, { instanceId: "scheduler-a", term: 1 });

  const pending = first.prepareGang(
    { jobId: "recovery-pending", idempotencyKey: "recovery-pending-key", durationMs: 500, members: gangMembers(2) },
    { instanceId: "scheduler-a", term: 1 },
  );

  clock.clear();
  const recovered = createAuthority({ clock, cluster, config, gateway, journal });
  const recoverySummary = recovered.recoverPending();
  clock.advance(1000);
  const checker = checkInvariants(recovered, { expectDrained: true });

  return {
    name: "crash-recovery",
    passed: checker.ok && recoverySummary.committed >= 1,
    recoverySummary,
    checker,
    runningState: recovered.getGang("recovery-running")?.state,
    pendingState: recovered.getGang("recovery-pending")?.state,
    pendingTicketId: pending.reservation.id,
  };
}

export function runBoundsScenario() {
  const clock = new VirtualClock(0);
  const cluster = createCluster({
    nodeCount: 1,
    gpuPerNode: 4,
    cpuCoresPerNode: 32,
    memoryMiBPerNode: 65536,
    volumesPerNode: 4,
  });
  const config = {
    maxQueueSize: 3,
    maxGangs: 12,
    maxMembersPerGang: 2,
    maxTotalMembers: 8,
    maxReservations: 12,
    maxEffects: 12,
    maxNormalJobs: 4,
    maxAuditEvents: 20,
    maxStateBytes: 1024 * 1024,
  };
  const authority = createAuthority({ clock, cluster, config });
  const submissions = [];
  for (let index = 0; index < 5; index += 1) {
    try {
      authority.submitGang(
        { jobId: `bound-queue-${index}`, idempotencyKey: `bound-queue-${index}`, members: gangMembers(1) },
        { instanceId: "scheduler", term: 1 },
      );
      submissions.push({ index, accepted: true });
    } catch (error) {
      submissions.push({ index, accepted: false, code: error.code });
    }
  }

  let memberLimitCode = null;
  try {
    authority.prepareGang(
      { jobId: "bound-too-many-members", idempotencyKey: "bound-too-many", members: gangMembers(3) },
      { instanceId: "scheduler", term: 1 },
    );
  } catch (error) {
    memberLimitCode = error.code;
  }

  for (let index = 0; index < 40; index += 1) {
    authority.emit("synthetic_audit", { index });
  }

  const snapshot = authority.snapshot();
  const checker = checkInvariants(authority, { expectDrained: false });
  const queueRejections = submissions.filter((item) => !item.accepted && item.code === "queue_full").length;
  const passed =
    queueRejections === 2 &&
    memberLimitCode === "member_limit" &&
    snapshot.counts.queuedGangs === 3 &&
    snapshot.counts.auditEvents <= config.maxAuditEvents &&
    snapshot.stateBytes <= config.maxStateBytes &&
    checker.ok;

  return {
    name: "bounded-memory-and-queue",
    passed,
    submissions,
    queueRejections,
    memberLimitCode,
    auditEvents: snapshot.counts.auditEvents,
    stateBytes: snapshot.stateBytes,
    snapshot,
    checker,
  };
}
