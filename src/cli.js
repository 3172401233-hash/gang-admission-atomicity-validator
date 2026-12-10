import { runAcceptance } from "./acceptance.js";
import { runScriptedScenario } from "./simulator.js";

const command = process.argv[2] ?? "demo";

if (command === "acceptance") {
  const quick = process.argv.includes("--quick");
  const report = runAcceptance({ quick });
  console.log(JSON.stringify({ passed: report.passed, reportPath: "artifacts/gang-admission-report.json" }, null, 2));
  if (!report.passed) process.exitCode = 1;
} else if (command === "demo") {
  const scenario = runScriptedScenario();
  console.log("Gang admission atomicity demo");
  console.log(`Convergence: ${scenario.convergenceMs}ms (limit 5000ms)`);
  console.log(`Invariant violations: ${scenario.checker.violations.length}`);
  console.log(`Negative control codes: ${scenario.negativeControl.codes.join(", ")}`);
  console.log("\nTimeline:");
  for (const event of scenario.timeline) {
    console.log(`  t=${String(event.at).padStart(4)}ms ${event.label}`);
  }
  console.log("\nStale command outcomes:");
  for (const rejection of scenario.staleRejections) {
    console.log(`  t=${String(rejection.at).padStart(4)}ms ${rejection.label}: ${rejection.code ?? "ACCEPTED"}`);
  }
  console.log("\nFinal gangs:");
  for (const gang of scenario.gangs) {
    console.log(`  ${gang.jobId}: ${gang.state}${gang.failureReason ? ` (${gang.failureReason})` : ""}`);
  }
  if (!scenario.passed || !scenario.checker.ok) {
    console.error("Demo scenario failed");
    process.exitCode = 1;
  }
} else {
  console.error(`Unknown command: ${command}`);
  console.error("Usage: node src/cli.js [demo|acceptance] [--quick]");
  process.exit(2);
}
