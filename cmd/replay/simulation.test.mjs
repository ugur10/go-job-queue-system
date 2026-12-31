import { readFileSync } from "node:fs";
import { runInNewContext } from "node:vm";
import { test } from "node:test";
import assert from "node:assert/strict";

const html = readFileSync(new URL("./viewer.html", import.meta.url), "utf8");
const simulate = runInNewContext("(" + html.slice(html.indexOf("function simulateBatch("), html.indexOf("const costs = Array.from")) + ")");

test("worker capacity, retry backoff and idle time", () => {
  const input = Object.freeze([10, 20]);
  assert.equal(simulate(input, 2, 0, 50).elapsed, 20);
  const result = simulate(input, 1, 1, 50);
  assert.equal(result.elapsed, 100);
  assert.equal(result.retries, 2);
  assert.equal(result.utilization, 0.6);
  assert.equal(simulate([0], 2, 0, 10).utilization, 0);
  assert.equal(simulate([20, 10, 30], 2, 2, 0).elapsed, 40);
});
