import { performance } from "node:perf_hooks";
import { GangAdmissionAuthority } from "./authority.js";
import { VirtualClock } from "./clock.js";
import { DEFAULT_CONFIG } from "./model.js";
import { ResourceRegistry, createCluster, findPlacement } from "./resources.js";
import { gangMembers } from "./simulator.js";
import { percentile, round } from "./util.js";

export function runPerformanceBenchmark(options = {}) {
  const rounds = options.rounds ?? 6;
  const samplesPerRound = options.samplesPerRound ?? 120;
  const clusterNodes = options.clusterNodes ?? 32;
  const baseControlPlaneLatencyMs = options.baseControlPlaneLatencyMs ?? DEFAULT_CONFIG.baseControlPlaneLatencyMs;

  const cluster = createCluster({
    nodeCount: clusterNodes,
    gpuPerNode: 16,
    cpuCoresPerNode: 128,
    memoryMiBPerNode: 262144,
    volumesPerNode: 16,
  });
  const clock = new VirtualClock(0);
  const authority = new GangAdmissionAuthority({
    clock,
    cluster,
    config: {
      ...DEFAULT_CONFIG,
      maxGangs: 20000,
      maxReservations: 20000,
      maxEffects: 20000,
      maxTotalMembers: 100000,
      maxAuditEvents: 200000,
      maxStateBytes: 256 * 1024 * 1024,
    },
  });
  const baselineRegistry = new ResourceRegistry(cluster);
  const safeSamples = [];
  const baselineSamples = [];

  for (let round = 0; round < rounds; round += 1) {
    for (let index = 0; index < samplesPerRound; index += 1) {
      const members = gangMembers(4);
      const safeJobId = `bench-safe-${round}-${index}`;

      let started = performance.now();
      const prepared = authority.prepareGang(
        { jobId: safeJobId, idempotencyKey: safeJobId, members },
        { instanceId: "benchmark-scheduler", term: 1 },
      );
      safeSamples.push(performance.now() - started);
      authority.abortReservation({
        reservationId: prepared.reservation.id,
        fenceToken: prepared.reservation.fenceToken,
      });

      const baselineJobId = `bench-baseline-${round}-${index}`;
      started = performance.now();
      const plan = findPlacement(cluster, baselineRegistry, members);
      const hold = baselineRegistry.reservePlan(plan, {
        holdId: `hold-${baselineJobId}`,
        kind: "gang",
        ownerId: baselineJobId,
        fenceToken: "benchmark-token",
        at: 0,
      });
      baselineSamples.push(performance.now() - started);
      baselineRegistry.releaseHold(hold.id);
    }
  }

  const safeP99RawMs = percentile(safeSamples, 0.99);
  const baselineP99RawMs = percentile(baselineSamples, 0.99);
  const safeModeledP99Ms = percentile(safeSamples.map((value) => value + baseControlPlaneLatencyMs), 0.99);
  const baselineModeledP99Ms = percentile(
    baselineSamples.map((value) => value + baseControlPlaneLatencyMs),
    0.99,
  );

  return {
    samples: rounds * samplesPerRound,
    rounds,
    samplesPerRound,
    baseControlPlaneLatencyMs,
    safeP99RawMs: round(safeP99RawMs, 6),
    baselineP99RawMs: round(baselineP99RawMs, 6),
    safeP99ModeledMs: round(safeModeledP99Ms, 6),
    baselineP99ModeledMs: round(baselineModeledP99Ms, 6),
    rawRatio: round(safeP99RawMs / Math.max(baselineP99RawMs, 1e-9), 4),
    modeledRatio: round(safeModeledP99Ms / Math.max(baselineModeledP99Ms, 1e-9), 4),
    gateLimitRatio: 1.2,
    passed:
      safeModeledP99Ms / Math.max(baselineModeledP99Ms, 1e-9) <= 1.2 &&
      safeP99RawMs <= 5,
  };
}
