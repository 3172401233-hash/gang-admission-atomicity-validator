#!/usr/bin/env node
import { runAcceptance } from "../src/acceptance.js";

const args = process.argv.slice(2);
const quick = args.includes("--quick");
const reportIndex = args.indexOf("--report-path");
const reportPath = reportIndex >= 0 ? args[reportIndex + 1] : undefined;

const report = runAcceptance({ quick, reportPath });

console.log(`Gang admission acceptance: ${report.passed ? "PASSED" : "FAILED"} (${report.mode}, ${report.durationMs}ms)`);
for (const gate of report.gates) {
  console.log(`  ${gate.ok ? "PASS" : "FAIL"} ${gate.id} — ${gate.name} [actual: ${gate.actual}; limit: ${gate.limit}]`);
}
if (!report.passed) {
  for (const gate of report.gates.filter((item) => !item.ok)) {
    console.error(`\nFailure details for ${gate.id}:`, JSON.stringify(gate.details, null, 2));
  }
  process.exitCode = 1;
}
