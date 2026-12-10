import assert from "node:assert/strict";
import os from "node:os";
import path from "node:path";
import { test } from "node:test";
import { runAcceptance } from "../src/acceptance.js";

test("fast acceptance report enforces every stated SLA gate", () => {
  const reportPath = path.join(os.tmpdir(), `gang-admission-acceptance-${process.pid}.json`);
  const report = runAcceptance({ quick: true, reportPath });

  assert.equal(report.passed, true, JSON.stringify(report.gates.filter((gate) => !gate.ok), null, 2));
  const byId = new Map(report.gates.map((gate) => [gate.id, gate]));
  assert.ok(byId.get("scripted_convergence_5s").ok);
  assert.ok(byId.get("scripted_zero_invariants_violations").ok);
  assert.ok(byId.get("random_campaigns_zero_safety_violations").ok);
  assert.ok(byId.get("resource_utilization_baseline_85_percent").ok);
  assert.ok(byId.get("scheduler_p99_increase_20_percent").ok);
  assert.ok(byId.get("memory_and_queue_hard_caps").ok);
  assert.ok(report.performance.modeledRatio <= 1.2);
  assert.ok(report.campaigns.every((campaign) => campaign.violations.length === 0));
});
