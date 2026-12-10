import fs from "node:fs";
import path from "node:path";
import { fileURLToPath } from "node:url";
import { runPerformanceBenchmark } from "./performance.js";
import {
  runBoundsScenario,
  runRandomCampaign,
  runRecoveryScenario,
  runScriptedScenario,
} from "./simulator.js";
import { average, round } from "./util.js";

const projectRoot = path.resolve(path.dirname(fileURLToPath(import.meta.url)), "..");

export function runAcceptance(options = {}) {
  const quick = options.quick ?? false;
  const reportPath = options.reportPath ?? path.join(projectRoot, "artifacts", "gang-admission-report.json");
  const startedAt = new Date().toISOString();
  const startedMs = Date.now();
  const gates = [];

  const addGate = (id, name, ok, actual, limit, details = {}) => {
    gates.push({ id, name, ok: Boolean(ok), actual, limit, details });
  };

  const scripted = runScriptedScenario();
  addGate(
    "scripted_convergence_5s",
    "Scripted rolling-upgrade hazard converges within 5 seconds",
    scripted.passed,
    `${scripted.convergenceMs}ms`,
    "<=5000ms",
    { convergenceMs: scripted.convergenceMs, timeline: scripted.timeline },
  );
  addGate(
    "scripted_zero_invariants_violations",
    "Safe protocol has zero capacity, ownership, atomicity or residual violations",
    scripted.checker.ok,
    scripted.checker.violations.length,
    0,
    { violations: scripted.checker.violations.slice(0, 20), stats: scripted.checker.stats },
  );
  const staleCodes = scripted.staleRejections.map((item) => item.code);
  addGate(
    "stale_generation_and_expiry_fenced",
    "Old epoch, closed ticket and expired reservation commits are rejected",
    ["stale_scheduler_epoch", "reservation_closed", "reservation_expired"].every((code) => staleCodes.includes(code)),
    staleCodes,
    "all three rejection classes",
    { staleRejections: scripted.staleRejections },
  );
  addGate(
    "negative_control_detects_unsafe_chain",
    "Naive member-by-member scheduler is detected by the validator",
    scripted.negativeControl.detected && scripted.negativeControl.codes.length >= 4,
    scripted.negativeControl.codes,
    ">=4 violation classes",
    {
      violationCount: scripted.negativeControl.violationCount,
      codes: scripted.negativeControl.codes,
    },
  );

  const recovery = runRecoveryScenario();
  addGate(
    "unconfirmed_jobs_recover",
    "Journal replay restores running and unconfirmed gangs after restart",
    recovery.passed,
    recovery.recoverySummary,
    "checker clean and >=1 committed recovery",
    {
      runningState: recovery.runningState,
      pendingState: recovery.pendingState,
      violations: recovery.checker.violations,
    },
  );

  const bounds = runBoundsScenario();
  addGate(
    "memory_and_queue_hard_caps",
    "Queue, member, reservation, effect and audit memory have hard bounds",
    bounds.passed,
    {
      queueRejections: bounds.queueRejections,
      auditEvents: bounds.auditEvents,
      stateBytes: bounds.stateBytes,
    },
    "all cap assertions pass",
    { submissions: bounds.submissions, checker: bounds.checker },
  );

  const seeds = quick ? [76340, 76341] : [76340, 76341, 76342, 76343, 76344, 76345, 76346, 76347];
  const campaigns = seeds.map((seed) =>
    runRandomCampaign({
      seed,
      durationMs: quick ? 10000 : 12000,
      drainMs: quick ? 6000 : 8000,
    }),
  );

  const campaignResults = campaigns.map((campaign) => ({
    seed: campaign.seed,
    passed: campaign.passed,
    utilizationBalancedAverage: campaign.utilizationBalancedAverage,
    utilizationGpuAverage: campaign.utilizationGpuAverage,
    arrivals: campaign.arrivals,
    counters: campaign.counters,
    cleanupMaxMs: campaign.cleanupMaxMs,
    cleanupP99Ms: campaign.cleanupP99Ms,
    violations: campaign.checker.violations.slice(0, 10),
    stats: campaign.checker.stats,
    staleAttacks: campaign.staleAttacks,
  }));

  addGate(
    "random_campaigns_zero_safety_violations",
    "Every seeded rolling-upgrade/load campaign preserves all invariants",
    campaigns.every((campaign) => campaign.passed && campaign.checker.ok),
    campaignResults.map((item) => ({ seed: item.seed, passed: item.passed, violations: item.violations.length })),
    "0 violations per seed",
    { campaigns: campaignResults },
  );

  const maxCleanupMs = Math.max(...campaigns.map((campaign) => campaign.cleanupMaxMs));
  addGate(
    "failed_members_released_bounded_5s",
    "Compensation and cleanup latency stay inside the 5 second recovery budget",
    maxCleanupMs <= 5000 && campaigns.every((campaign) => campaign.counters.compensationDeadlineExceeded === 0),
    `${maxCleanupMs}ms`,
    "<=5000ms",
  );

  const utilization = average(campaigns.map((campaign) => campaign.utilizationBalancedAverage));
  addGate(
    "resource_utilization_baseline_85_percent",
    "Sustained GPU/memory/volume packing remains at or above the 85% baseline",
    utilization >= 0.85,
    `${round(utilization * 100, 2)}%`,
    ">=85%",
    { campaigns: campaignResults.map((item) => ({ seed: item.seed, utilization: item.utilizationBalancedAverage })) },
  );

  const normalSubmitted = campaigns.reduce((sum, campaign) => sum + campaign.counters.normalSubmitted, 0);
  const normalCompleted = campaigns.reduce((sum, campaign) => sum + campaign.counters.normalCompleted, 0);
  addGate(
    "normal_load_continues",
    "Ordinary CPU/memory jobs are admitted and cleaned up throughout rollout",
    normalSubmitted > 0 && normalCompleted === normalSubmitted,
    { submitted: normalSubmitted, completed: normalCompleted },
    "100% completed",
  );

  const performance = runPerformanceBenchmark({
    rounds: quick ? 4 : 8,
    samplesPerRound: quick ? 80 : 160,
  });
  addGate(
    "scheduler_p99_increase_20_percent",
    "Atomic admission kernel plus realistic control-plane latency stays within 20% P99 overhead",
    performance.passed,
    `modeled P99 ratio ${performance.modeledRatio}`,
    "<=1.20",
    performance,
  );

  const peakStateBytes = Math.max(
    scripted.checker.stats.stateBytes,
    recovery.checker.stats.stateBytes,
    bounds.snapshot.stateBytes,
    ...campaigns.map((campaign) => campaign.checker.stats.stateBytes),
  );
  const hardCapsOk =
    bounds.passed &&
    campaigns.every((campaign) =>
      campaign.checker.stats.queuedGangs <= campaign.authority.config.maxQueueSize &&
      campaign.checker.stats.reservations <= campaign.authority.config.maxReservations &&
      campaign.checker.stats.effects <= campaign.authority.config.maxEffects,
    );
  addGate(
    "real_memory_upper_bounds",
    "Reservation, member, queue and audit tables stay under explicit count/byte caps",
    hardCapsOk && peakStateBytes <= DEFAULT_MAX_STATE_BYTES,
    `${peakStateBytes} estimated bytes`,
    `<=${DEFAULT_MAX_STATE_BYTES} bytes and count caps`,
    { peakStateBytes, caps: bounds.snapshot },
  );

  const passed = gates.every((gate) => gate.ok);
  const report = {
    schemaVersion: 1,
    task: "gang-admission-atomicity-validator",
    startedAt,
    finishedAt: new Date().toISOString(),
    durationMs: Date.now() - startedMs,
    mode: quick ? "quick" : "full",
    passed,
    requirements: {
      allOrNothingGang: true,
      singleExclusiveOwner: true,
      noPartialExternalSideEffects: true,
      boundedReleaseMs: 5000,
      convergenceMsLimit: 5000,
      utilizationTarget: 0.85,
      p99OverheadLimit: 0.2,
      boundedMemory: true,
      normalLoadUnaffected: true,
      unconfirmedJobsRecoverable: true,
    },
    gates,
    scripted: {
      convergenceMs: scripted.convergenceMs,
      staleRejections: scripted.staleRejections,
      gangs: scripted.gangs,
      counters: scripted.counters,
      checkerStats: scripted.checker.stats,
      negativeControl: scripted.negativeControl,
    },
    recovery: {
      passed: recovery.passed,
      recoverySummary: recovery.recoverySummary,
      runningState: recovery.runningState,
      pendingState: recovery.pendingState,
    },
    bounds: {
      passed: bounds.passed,
      queueRejections: bounds.queueRejections,
      auditEvents: bounds.auditEvents,
      stateBytes: bounds.stateBytes,
    },
    campaigns: campaignResults,
    performance,
  };

  fs.mkdirSync(path.dirname(reportPath), { recursive: true });
  fs.writeFileSync(reportPath, `${JSON.stringify(report, null, 2)}\n`, "utf8");
  return report;
}

const DEFAULT_MAX_STATE_BYTES = 64 * 1024 * 1024;
