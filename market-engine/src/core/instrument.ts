export type ExchangeName =
  | "binance"
  | "okx"
  | "bybit"
  | "bitget"
  | "gate";

export type ProductType =
  | "USDT-PERP"
  | "USDC-PERP"
  | "COIN-PERP"
  | "SPOT";

export interface Instrument {
  exchange: ExchangeName;

  instrumentId: string;

  nativeSymbol: string;

  baseAsset: string;

  quoteAsset: string;

  settleAsset: string;

  productType: ProductType;
}

export function normalizeSymbol(
  symbol: string
): {
  baseAsset: string;
  quoteAsset: string;
} {
  const normalized = symbol
    .replace(/[_-]/g, "")
    .toUpperCase();

  const quotes = [
    "USDT",
    "USDC",
    "BUSD",
    "BTC",
    "ETH"
  ];

  for (const quote of quotes) {
    if (normalized.endsWith(quote)) {
      return {
        baseAsset: normalized.slice(
          0,
          -quote.length
        ),
        quoteAsset: quote
      };
    }
  }

  throw new Error(
    `Cannot normalize trading symbol: ${symbol}`
  );
}

export function createInstrument(
  exchange: ExchangeName,
  nativeSymbol: string,
  productType: ProductType,
  baseAsset?: string,
  quoteAsset?: string
): Instrument {
  const normalized = normalizeSymbol(
    nativeSymbol
  );

  const base = (
    baseAsset ?? normalized.baseAsset
  ).toUpperCase();

  const quote = (
    quoteAsset ?? normalized.quoteAsset
  ).toUpperCase();

  const settle = productType.includes("PERP")
    ? quote
    : "";

  const instrumentId =
    `${exchange.toUpperCase()}:` +
    `${productType}:` +
    `${base}-${quote}`;

  return {
    exchange,
    instrumentId,
    nativeSymbol,
    baseAsset: base,
    quoteAsset: quote,
    settleAsset: settle,
    productType
  };
}
