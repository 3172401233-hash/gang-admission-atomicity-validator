#!/usr/bin/env node
import { runRandomCampaign } from "../src/simulator.js";

const seedCount = Number(process.env.STRESS_SEEDS ?? 64);
const seedBase = Number(process.env.STRESS_BASE ?? 9000);
const failures = [];
let maxCleanupMs = 0;
let totalGangs = 0;
let totalNormalJobs = 0;
let staleAttacks = 0;

for (let offset = 0; offset < seedCount; offset += 1) {
  const seed = seedBase + offset;
  const campaign = runRandomCampaign({
    seed,
    durationMs: 5000,
    drainMs: 5000,
    startFailureRate: 0.04,
    releaseFailureRate: 0.08,
  });

  maxCleanupMs = Math.max(maxCleanupMs, campaign.cleanupMaxMs);
  totalGangs += campaign.counters.gangsSubmitted;
  totalNormalJobs += campaign.counters.normalSubmitted;
  staleAttacks += campaign.staleAttacks.length;

  if (
    !campaign.passed ||
    !campaign.checker.ok ||
    campaign.counters.compensationDeadlineExceeded !== 0 ||
    campaign.checker.violations.length > 0
  ) {
    failures.push({
      seed,
      passed: campaign.passed,
      violations: campaign.checker.violations.slice(0, 5),
      deadlineExceeded: campaign.counters.compensationDeadlineExceeded,
      cleanupMaxMs: campaign.cleanupMaxMs,
    });
  }
}

console.log(JSON.stringify({
  campaigns: seedCount,
  failures: failures.length,
  maxCleanupMs,
  totalGangs,
  totalNormalJobs,
  staleAttacks,
}, null, 2));

if (failures.length > 0) {
  console.error(JSON.stringify(failures, null, 2));
  process.exit(1);
}
