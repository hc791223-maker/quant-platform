import {
  ExchangeName,
  Instrument
} from "./instrument.js";

export type DataType =
  | "ticker"
  | "mark_price"
  | "open_interest"
  | "funding_rate";

export type TransportType =
  | "websocket"
  | "rest";

export interface DataSource {
  transport: TransportType;

  channel: string;

  endpoint?: string;
}

export interface NormalizedMarketData {
  schema_version: "1.0.0";

  exchange: ExchangeName;

  instrument_id: string;

  native_symbol: string;

  data_type: DataType;

  exchange_ts: number | null;

  exchange_ts_basis: "event" | "server" | "local";

  recv_ts: number;

  node_id: string;

  source: DataSource;

  quality: {
    score: number;

    status:
      | "COMPLETE"
      | "PARTIAL"
      | "MISSING"
      | "STALE";
  };

  data: {
    last_price: number | null;

    mark_price: number | null;

    index_price: number | null;

    volume_24h: number | null;

    turnover_24h: number | null;

    open_interest: number | null;

    funding_rate: number | null;

    next_funding_ts: number | null;

    bid_price: number | null;

    ask_price: number | null;
  };
}

export interface NormalizeInput {
  instrument: Instrument;

  dataType: DataType;

  exchangeTs?: number | null;

  exchangeTsBasis?: "event" | "server" | "local";

  recvTs?: number;

  nodeId: string;

  source: DataSource;

  data: Partial<
    NormalizedMarketData["data"]
  >;
}

function validNumber(
  value: unknown
): number | null {
  if (
    value === null ||
    value === undefined ||
    value === ""
  ) {
    return null;
  }

  const number = Number(value);

  if (!Number.isFinite(number)) {
    return null;
  }

  return number;
}

export function normalizeMarketData(
  input: NormalizeInput
): NormalizedMarketData {
  const recvTs =
    input.recvTs ?? Date.now();

  const data = {
    last_price: validNumber(
      input.data.last_price
    ),

    mark_price: validNumber(
      input.data.mark_price
    ),

    index_price: validNumber(
      input.data.index_price
    ),

    volume_24h: validNumber(
      input.data.volume_24h
    ),

    turnover_24h: validNumber(
      input.data.turnover_24h
    ),

    open_interest: validNumber(
      input.data.open_interest
    ),

    funding_rate: validNumber(
      input.data.funding_rate
    ),

    next_funding_ts: validNumber(
      input.data.next_funding_ts
    ),

    bid_price: validNumber(
      input.data.bid_price
    ),

    ask_price: validNumber(
      input.data.ask_price
    )
  };

  const record: NormalizedMarketData = {
    schema_version: "1.0.0",

    exchange: input.instrument.exchange,

    instrument_id:
      input.instrument.instrumentId,

    native_symbol:
      input.instrument.nativeSymbol,

    data_type: input.dataType,

    exchange_ts:
      input.exchangeTs ?? null,

    exchange_ts_basis:
      input.exchangeTsBasis ?? (input.exchangeTs ? "event" : "local"),

    recv_ts: recvTs,

    node_id: input.nodeId,

    source: input.source,

    quality: {
      score: 0,
      status: "MISSING"
    },

    data
  };

  return record;
}
