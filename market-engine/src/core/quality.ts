import {
  NormalizedMarketData
} from "./normalizer.js";

export interface QualityResult {
  score: number;

  status:
    | "COMPLETE"
    | "PARTIAL"
    | "MISSING"
    | "STALE";
}

const REQUIRED_FIELDS: Array<
  keyof NormalizedMarketData["data"]
> = [
  "last_price",
  "mark_price",
  "volume_24h"
];

const OPTIONAL_FIELDS: Array<
  keyof NormalizedMarketData["data"]
> = [
  "index_price",
  "turnover_24h",
  "open_interest",
  "funding_rate",
  "next_funding_ts",
  "bid_price",
  "ask_price"
];

export function calculateQuality(
  record: NormalizedMarketData,
  staleThresholdMs = 15000
): QualityResult {
  const now = Date.now();

  const age =
    record.recv_ts > 0
      ? now - record.recv_ts
      : Infinity;

  const requiredAvailable =
    REQUIRED_FIELDS.filter(
      field => record.data[field] !== null
    ).length;

  const optionalAvailable =
    OPTIONAL_FIELDS.filter(
      field => record.data[field] !== null
    ).length;

  const requiredScore =
    (requiredAvailable /
      REQUIRED_FIELDS.length) * 25;

  const optionalScore =
    (optionalAvailable /
      OPTIONAL_FIELDS.length) * 20;

  const timestampScore =
    record.exchange_ts !== null &&
    record.exchange_ts > 0
      ? 15
      : 0;

  const freshnessScore =
    age <= 3000
      ? 30
      : age <= staleThresholdMs
        ? 15
        : 0;

  const sourceScore =
    record.source.transport === "websocket"
      ? 10
      : 5;

  let score = Math.round(
    requiredScore +
    optionalScore +
    timestampScore +
    freshnessScore +
    sourceScore
  );

  score = Math.max(
    0,
    Math.min(100, score)
  );

  let status:
    | "COMPLETE"
    | "PARTIAL"
    | "MISSING"
    | "STALE";

  if (
    record.exchange_ts === null &&
    requiredAvailable === 0
  ) {
    status = "MISSING";
  } else if (age > staleThresholdMs) {
    status = "STALE";
  } else if (
    requiredAvailable ===
      REQUIRED_FIELDS.length &&
    optionalAvailable ===
      OPTIONAL_FIELDS.length
  ) {
    status = "COMPLETE";
  } else {
    status = "PARTIAL";
  }

  return {
    score,
    status
  };
}

export function applyQuality(
  record: NormalizedMarketData,
  staleThresholdMs = 15000
): NormalizedMarketData {
  const quality = calculateQuality(
    record,
    staleThresholdMs
  );

  record.quality = quality;

  return record;
}
