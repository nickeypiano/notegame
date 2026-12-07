// 小小音符找琴鍵 — 雲端同步（Upstash Redis，經由 Vercel Marketplace 連接）
// POST {op:'get'|'put', h:<64位hex帳號金鑰>, base:<版本>, data:<JSON字串>}
function findEnv() {
  const e = process.env;
  if (e.KV_REST_API_URL && e.KV_REST_API_TOKEN) return [e.KV_REST_API_URL, e.KV_REST_API_TOKEN];
  if (e.UPSTASH_REDIS_REST_URL && e.UPSTASH_REDIS_REST_TOKEN) return [e.UPSTASH_REDIS_REST_URL, e.UPSTASH_REDIS_REST_TOKEN];
  // any custom prefix, e.g. STORAGE_KV_REST_API_URL / STORAGE_REST_API_URL
  for (const k of Object.keys(e)) {
    const m = k.match(/^(.*)_REST_API_URL$/);
    if (m && e[m[1] + '_REST_API_TOKEN']) return [e[k], e[m[1] + '_REST_API_TOKEN']];
    const u = k.match(/^(.*)_REDIS_REST_URL$/);
    if (u && e[u[1] + '_REDIS_REST_TOKEN']) return [e[k], e[u[1] + '_REDIS_REST_TOKEN']];
  }
  return [null, null];
}
const [URL_, TOKEN] = findEnv();

async function redis(cmd) {
  const r = await fetch(URL_, {
    method: 'POST',
    headers: { Authorization: 'Bearer ' + TOKEN, 'Content-Type': 'application/json' },
    body: JSON.stringify(cmd),
  });
  const j = await r.json();
  if (j.error) throw new Error(j.error);
  return j.result;
}

// 版本相同才寫入；每 6 小時另存一份雲端備份（保留 20 份）
const PUT = `
local v = tonumber(redis.call('HGET', KEYS[1], 'ver') or '0')
if v ~= tonumber(ARGV[1]) then return {v, redis.call('HGET', KEYS[1], 'data') or ''} end
local bt = tonumber(redis.call('HGET', KEYS[1], 'bt') or '0')
local old = redis.call('HGET', KEYS[1], 'data')
if old and tonumber(ARGV[3]) - bt > 21600000 then
  redis.call('LPUSH', KEYS[2], ARGV[3] .. '|' .. old)
  redis.call('LTRIM', KEYS[2], 0, 19)
  redis.call('HSET', KEYS[1], 'bt', ARGV[3])
end
redis.call('HSET', KEYS[1], 'ver', v + 1, 'data', ARGV[2], 't', ARGV[3])
return {v + 1}
`;

module.exports = async (req, res) => {
  res.setHeader('Access-Control-Allow-Origin', '*');
  res.setHeader('Access-Control-Allow-Headers', 'Content-Type');
  res.setHeader('Cache-Control', 'no-store');
  if (req.method === 'OPTIONS') return res.status(204).end();
  if (!URL_ || !TOKEN) return res.status(503).json({ error: 'nodb' });
  if (req.method !== 'POST') return res.status(405).json({ error: 'method' });
  let b = req.body;
  if (typeof b === 'string') { try { b = JSON.parse(b); } catch (e) { b = {}; } }
  b = b || {};
  if (!/^[0-9a-f]{64}$/.test(b.h || '')) return res.status(400).json({ error: 'key' });
  const key = 'ng:' + b.h;
  try {
    if (b.op === 'get') {
      if (b.have != null) {
        const v = Number((await redis(['HGET', key, 'ver'])) || 0);
        if (v === Number(b.have)) return res.json({ ver: v, data: null, same: true });
      }
      const [ver, data, t] = await redis(['HMGET', key, 'ver', 'data', 't']);
      return res.json({ ver: Number(ver || 0), data: data || null, t: Number(t || 0) });
    }
    if (b.op === 'put') {
      const data = String(b.data || '');
      if (!data || data.length > 900000) return res.status(413).json({ error: 'size' });
      JSON.parse(data);
      const r = await redis(['EVAL', PUT, '2', key, key + ':bk', String(Number(b.base) || 0), data, String(Date.now())]);
      if (r.length === 1) return res.json({ ok: true, ver: Number(r[0]) });
      return res.status(409).json({ ver: Number(r[0]), data: r[1] || null });
    }
    if (b.op === 'backups') {
      const list = await redis(['LRANGE', key + ':bk', '0', '19']);
      return res.json({ list: (list || []).map(s => { const i = s.indexOf('|'); return { t: Number(s.slice(0, i)), data: s.slice(i + 1) }; }) });
    }
    return res.status(400).json({ error: 'op' });
  } catch (e) {
    return res.status(500).json({ error: 'server' });
  }
};
