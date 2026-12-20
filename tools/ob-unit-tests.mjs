// G08 unit tests for pure order-book helpers (run after `tsc`: node tools/ob-unit-tests.mjs).
import assert from "node:assert/strict";
import {
  toLevels, toDeltaLevels, applyDelta, levelsFromMap, calcMetrics, calcDepthLayers, validateBook
} from "../market-engine/dist/orderbook/book.js";

let passed = 0;
const t = (name, fn) => { fn(); passed += 1; console.log("PASS", name); };

t("validateBook accepts strictly ordered uncrossed book", () => {
  const r = validateBook([[100, 1], [99, 2]], [[101, 1], [102, 2]]);
  assert.equal(r.valid, true, JSON.stringify(r.reasons));
});

t("validateBook rejects duplicate bid price (not strictly descending)", () => {
  const r = validateBook([[100, 1], [100, 2], [99, 1]], [[101, 1]]);
  assert.equal(r.valid, false);
  assert.ok(r.reasons.includes("BIDS_NOT_STRICTLY_DESC"));
});

t("validateBook rejects duplicate ask price (not strictly ascending)", () => {
  const r = validateBook([[100, 1]], [[101, 1], [101, 2], [102, 1]]);
  assert.equal(r.valid, false);
  assert.ok(r.reasons.includes("ASKS_NOT_STRICTLY_ASC"));
});

t("validateBook rejects crossed book", () => {
  const r = validateBook([[101, 1]], [[100, 1]]);
  assert.equal(r.valid, false);
  assert.ok(r.reasons.includes("CROSSED"));
});

t("validateBook rejects empty sides and non-positive values", () => {
  assert.ok(validateBook([], [[1, 1]]).reasons.includes("EMPTY_SIDE"));
  assert.ok(validateBook([[0, 1]], [[1, 1]]).reasons.includes("BAD_BID_VALUES"));
  assert.ok(validateBook([[1, 1]], [[1, -2]]).reasons.includes("BAD_ASK_VALUES"));
});

t("toDeltaLevels keeps zero size (Bybit delete) while toLevels filters it", () => {
  assert.deepEqual(toDeltaLevels([["100", "0"], ["99", "2"]]), [[100, 0], [99, 2]]);
  assert.deepEqual(toLevels([["100", "0"], ["99", "2"]], true), [[99, 2]]);
});

t("applyDelta deletes zero-size price levels", () => {
  const m = new Map([[100, 1], [99, 2]]);
  applyDelta(m, [[100, 0], [98, 3]]);
  assert.equal(m.has(100), false);
  assert.equal(m.get(99), 2);
  assert.equal(m.get(98), 3);
});

t("levelsFromMap sorts desc for bids, asc for asks and applies limit", () => {
  const m = new Map([[99, 1], [101, 2], [100, 3]]);
  assert.deepEqual(levelsFromMap(m, true, 2), [[101, 2], [100, 3]]);
  assert.deepEqual(levelsFromMap(m, false, 2), [[99, 1], [100, 3]]);
});

t("calcMetrics mid/spread/depth notional", () => {
  const m = calcMetrics([[100, 2], [99, 3]], [[102, 1], [103, 4]]);
  assert.equal(m.best_bid, 100);
  assert.equal(m.best_ask, 102);
  assert.equal(m.mid_price, 101);
  assert.equal(m.spread, 2);
  assert.equal(m.crossed, false);
  assert.equal(m.bid_depth_size, 5);
  assert.equal(m.ask_depth_size, 5);
  assert.equal(Number(m.bid_depth_notional.toFixed(4)), 497);
  assert.equal(Number(m.ask_depth_notional.toFixed(4)), 514);
});

t("calcDepthLayers marks insufficient depth instead of zero-filling", () => {
  const bids = [[100, 1], [99, 1], [98, 1], [97, 1], [96, 1]];
  const asks = [[101, 2], [102, 1], [103, 1], [104, 1], [105, 1]];
  const d = calcDepthLayers(bids, asks);
  assert.equal(d.l5.available, true);
  assert.equal(d.l5.levels_used, 5);
  assert.equal(d.l10.available, false);
  assert.equal(d.l10.reason, "INSUFFICIENT_DEPTH");
  assert.equal(d.l20.available, false);
  assert.equal(d.l1.available, true);
  assert.equal(d.l5.bid_notional, 490);
  assert.equal(d.l5.ask_notional, 616);
  assert.equal(Number(((d.l5.bid_notional - d.l5.ask_notional) / (d.l5.bid_notional + d.l5.ask_notional)).toFixed(6)), d.l5.imbalance_notional);
});

t("calcDepthLayers rejects duplicate price levels in unified layer", () => {
  const bids = [[100, 1], [100, 1], [99, 1], [98, 1], [97, 1]];
  const asks = [[101, 1], [102, 1], [103, 1], [104, 1], [105, 1]];
  const d = calcDepthLayers(bids, asks);
  assert.equal(d.l5.available, false);
  assert.equal(d.l5.reason, "INVALID_ORDER");
  assert.equal(d.l1.available, true);
});

console.log(`ALL PASS (${passed} tests)`);