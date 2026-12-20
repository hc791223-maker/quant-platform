// Cloudflare Worker: read-only edge gateway for the QuantPlatform data published on GitHub (raw).
// Free plan compatible: no paid KV/R2/D1 required; uses Cache API (edge cache) + GitHub raw.
//
// Routes:
//   GET /health
//   GET /v1/manifest                      -> data/manifest.json
//   GET /v1/latest/:exchange              -> data/latest/<exchange>.json  (binance|okx|bybit|bitget|gate)
//   GET /v1/instrument/:instrumentId      -> the instrument record from its exchange latest snapshot
//   GET /v1/history/:path                 -> data/history/... (restricted to history/ prefix, .json.gz)
//
// Env:
//   GITHUB_RAW_BASE  e.g. https://raw.githubusercontent.com/<owner>/<repo>/<branch>/data
//   CACHE_TTL_SEC    default 15
//   ALLOW_ORIGIN     default *

const EXCHANGES = new Set(['binance', 'okx', 'bybit', 'bitget', 'gate']);

function cors(env) {
  return {
    'access-control-allow-origin': env.ALLOW_ORIGIN || '*',
    'access-control-allow-methods': 'GET,OPTIONS',
    'access-control-allow-headers': 'content-type',
  };
}

function json(obj, status, env, extra = {}) {
  return new Response(JSON.stringify(obj), {
    status,
    headers: { 'content-type': 'application/json; charset=utf-8', 'cache-control': 'no-store', ...cors(env), ...extra },
  });
}

async function fetchRaw(env, path, ctx, cacheSeconds) {
  const base = (env.GITHUB_RAW_BASE || '').replace(/\/+$/, '');
  if (!base) throw new Error('GITHUB_RAW_BASE not configured');
  const url = `${base}/${path}`;
  const cache = caches.default;
  const cacheKey = new Request(url, { method: 'GET' });
  let res = await cache.match(cacheKey);
  if (res) return { res, cache: 'HIT' };
  res = await fetch(url, { headers: { 'user-agent': 'quant-gateway/0.1' }, cf: { cacheTtl: cacheSeconds, cacheEverything: true } });
  if (res.ok) {
    const headers = new Headers(res.headers);
    headers.set('cache-control', `public, max-age=${cacheSeconds}`);
    const toCache = new Response(res.clone().body, { status: res.status, headers });
    ctx.waitUntil(cache.put(cacheKey, toCache));
  }
  return { res, cache: 'MISS' };
}

export default {
  async fetch(request, env, ctx) {
    const url = new URL(request.url);
    if (request.method === 'OPTIONS') return new Response(null, { status: 204, headers: cors(env) });
    if (request.method !== 'GET') return json({ error: 'method_not_allowed' }, 405, env);

    const parts = url.pathname.split('/').filter(Boolean);
    const ttl = Number(env.CACHE_TTL_SEC || 15);
    try {
      if (parts.length === 1 && parts[0] === 'health') {
        return json({ ok: true, service: 'quant-platform-gateway', time: Date.now(), base_configured: Boolean(env.GITHUB_RAW_BASE) }, 200, env);
      }
      if (parts[0] !== 'v1') return json({ error: 'not_found' }, 404, env);

      if (parts[1] === 'manifest' && parts.length === 2) {
        const { res, cache } = await fetchRaw(env, 'manifest.json', ctx, Math.min(ttl, 15));
        if (!res.ok) return json({ error: 'upstream_error', status: res.status }, 502, env);
        return new Response(res.body, { status: 200, headers: { 'content-type': 'application/json; charset=utf-8', 'x-cache': cache, ...cors(env) } });
      }

      if (parts[1] === 'latest' && parts.length === 3) {
        const ex = parts[2].toLowerCase();
        if (!EXCHANGES.has(ex)) return json({ error: 'unknown_exchange', allowed: [...EXCHANGES] }, 400, env);
        const { res, cache } = await fetchRaw(env, `latest/${ex}.json`, ctx, ttl);
        if (!res.ok) return json({ error: 'upstream_error', status: res.status }, 502, env);
        return new Response(res.body, { status: 200, headers: { 'content-type': 'application/json; charset=utf-8', 'x-cache': cache, ...cors(env) } });
      }

      if (parts[1] === 'instrument' && parts.length === 3) {
        const id = decodeURIComponent(parts[2]);
        const ex = id.split(':')[0]?.toLowerCase();
        if (!EXCHANGES.has(ex)) return json({ error: 'bad_instrument_id', hint: 'EXCHANGE:PRODUCT:BASE-QUOTE' }, 400, env);
        const { res, cache } = await fetchRaw(env, `latest/${ex}.json`, ctx, ttl);
        if (!res.ok) return json({ error: 'upstream_error', status: res.status }, 502, env);
        const snap = await res.json();
        const exData = snap.exchanges && snap.exchanges[ex];
        const rec = exData && exData.instruments ? exData.instruments[id] : undefined;
        if (!rec) return json({ error: 'instrument_not_found', instrument_id: id, exchange: ex, instrument_count: exData ? Object.keys(exData.instruments || {}).length : 0 }, 404, env);
        return json({ instrument_id: id, exchange: ex, snapshot_id: snap.snapshot_id, created_at: snap.created_at, node_id: snap.node_id, record: rec }, 200, env, { 'x-cache': cache });
      }

      if (parts[1] === 'history' && parts.length >= 3) {
        const rest = parts.slice(2).join('/');
        if (!/^[0-9]{4}\/[0-9]{2}\/[0-9]{2}\/snapshot-[A-Za-z0-9_-]+-[a-z]+-[0-9]+\.json\.gz$/.test(rest)) {
          return json({ error: 'bad_history_path', pattern: 'YYYY/MM/DD/snapshot-<node>-<exchange>-<ts>.json.gz' }, 400, env);
        }
        const { res, cache } = await fetchRaw(env, `history/${rest}`, ctx, 3600);
        if (!res.ok) return json({ error: 'upstream_error', status: res.status }, 502, env);
        return new Response(res.body, { status: 200, headers: { 'content-type': 'application/gzip', 'x-cache': cache, ...cors(env) } });
      }

      return json({ error: 'not_found' }, 404, env);
    } catch (e) {
      return json({ error: 'gateway_exception', message: String(e && e.message ? e.message : e) }, 500, env);
    }
  },
};