import assert from "node:assert/strict";
import { test } from "node:test";
import { VirtualClock } from "../src/clock.js";

test("virtual clock orders events and honors cancellation", () => {
  const clock = new VirtualClock(0);
  const order = [];
  const cancelled = clock.schedule(5, () => order.push("cancelled"));
  clock.schedule(5, () => order.push("same-time"));
  clock.schedule(10, () => order.push("later"));
  clock.cancel(cancelled);

  clock.advance(20);

  assert.deepEqual(order, ["same-time", "later"]);
  assert.equal(clock.nowMs(), 20);
});

test("runUntil stops at target without processing later events", () => {
  const clock = new VirtualClock(0);
  clock.schedule(5, () => {});
  clock.schedule(20, () => {
    throw new Error("later event should not run");
  });

  clock.runUntil(10);
  assert.equal(clock.nowMs(), 10);
  assert.equal(clock.pendingCount(), 1);
});
