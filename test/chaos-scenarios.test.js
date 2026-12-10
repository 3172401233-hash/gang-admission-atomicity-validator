import assert from "node:assert/strict";
import { test } from "node:test";
import {
  runBoundsScenario,
  runRandomCampaign,
  runRecoveryScenario,
  runScriptedScenario,
} from "../src/simulator.js";

test("scripted rolling upgrade has zero violations and converges in under 5 seconds", () => {
  const scenario = runScriptedScenario();
  assert.equal(scenario.checker.ok, true, JSON.stringify(scenario.checker.violations, null, 2));
  assert.ok(scenario.convergenceMs <= 5000, `convergence ${scenario.convergenceMs}ms`);
  assert.ok(scenario.cleanupLatencyMs.some((value) => value >= 100));

  const byLabel = new Map(scenario.staleRejections.map((item) => [item.label, item.code]));
  assert.equal(byLabel.get("partial_closed_commit"), "reservation_closed");
  assert.equal(byLabel.get("stale_epoch_commit"), "stale_scheduler_epoch");
  assert.equal(byLabel.get("expired_cross_commit"), "reservation_expired");
  assert.ok(scenario.staleRejections.every((item) => item.accepted !== true));
});

test("naive member-by-member control exposes the original failure chain", () => {
  const scenario = runScriptedScenario();
  const codes = scenario.negativeControl.codes;
  for (const expected of [
    "partial_side_effect_leak",
    "double_external_ownership",
    "expired_lease_reactivated",
    "preemption_loop",
    "permanent_member_wait",
  ]) {
    assert.ok(codes.includes(expected), `missing negative control code ${expected}`);
  }
  assert.ok(scenario.negativeControl.violationCount >= 7);
});

test("random seeded campaign preserves invariants and bounded compensation", () => {
  const campaign = runRandomCampaign({ seed: 76399, durationMs: 3000, drainMs: 2500 });
  assert.equal(campaign.checker.ok, true, JSON.stringify(campaign.checker.violations, null, 2));
  assert.equal(campaign.passed, true);
  assert.equal(campaign.counters.compensationDeadlineExceeded, 0);
  assert.ok(campaign.cleanupMaxMs <= 5000);
  assert.ok(campaign.arrivals.gangs > 0);
  assert.ok(campaign.arrivals.normal > 0);
});

test("journal replay recovers running and unconfirmed gangs after process restart", () => {
  const recovery = runRecoveryScenario();
  assert.equal(recovery.passed, true, JSON.stringify(recovery.checker.violations, null, 2));
  assert.equal(recovery.checker.ok, true);
  assert.equal(recovery.runningState, "COMPLETED");
  assert.equal(recovery.pendingState, "COMPLETED");
});

test("bounds scenario enforces queue, member and ring-buffer limits", () => {
  const bounds = runBoundsScenario();
  assert.equal(bounds.passed, true, JSON.stringify(bounds.checker.violations, null, 2));
  assert.equal(bounds.queueRejections, 2);
  assert.equal(bounds.memberLimitCode, "member_limit");
  assert.ok(bounds.auditEvents <= 20);
  assert.ok(bounds.stateBytes <= 1024 * 1024);
});
