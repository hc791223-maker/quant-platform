import {
  NormalizedMarketData
} from "./normalizer.js";

export interface MarketSnapshot {
  schema_version: "1.0.0";

  snapshot_id: string;

  node_id: string;

  created_at: number;

  exchanges: Record<
    string,
    {
      record_count: number;

      instruments: Record<
        string,
        Record<string, NormalizedMarketData>
      >;
    }
  >;
}

export class SnapshotEngine {
  private readonly records =
    new Map<
      string,
      Map<
        string,
        Map<string, NormalizedMarketData>
      >
    >();

  constructor(
    private readonly nodeId: string
  ) {}

  update(
    record: NormalizedMarketData
  ): void {
    const exchange = record.exchange;

    if (!this.records.has(exchange)) {
      this.records.set(
        exchange,
        new Map()
      );
    }

    const exchangeMap =
      this.records.get(exchange)!;

    if (
      !exchangeMap.has(
        record.instrument_id
      )
    ) {
      exchangeMap.set(
        record.instrument_id,
        new Map()
      );
    }

    const instrumentMap =
      exchangeMap.get(
        record.instrument_id
      )!;

    instrumentMap.set(
      record.data_type,
      record
    );
  }

  getLatest(): MarketSnapshot {
    const exchanges:
      MarketSnapshot["exchanges"] = {};

    for (
      const [exchange, instrumentMap]
      of this.records
    ) {
      const instruments:
        Record<
          string,
          Record<string, NormalizedMarketData>
        > = {};

      let recordCount = 0;

      for (
        const [instrumentId, dataMap]
        of instrumentMap
      ) {
        instruments[instrumentId] =
          Object.fromEntries(dataMap);

        recordCount += dataMap.size;
      }

      exchanges[exchange] = {
        record_count: recordCount,
        instruments
      };
    }

    return {
      schema_version: "1.0.0",

      snapshot_id:
        `${this.nodeId}-${Date.now()}`,

      node_id: this.nodeId,

      created_at: Date.now(),

      exchanges
    };
  }

  getRecordCount(): number {
    let count = 0;

    for (const instrumentMap of this.records.values()) {
      for (const dataMap of instrumentMap.values()) {
        count += dataMap.size;
      }
    }

    return count;
  }

  clear(): void {
    this.records.clear();
  }
}
