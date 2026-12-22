const SET_IF_NEWER_LUA = `
local cur = redis.call('GET', KEYS[1])
if cur then
  local ok, decoded = pcall(cjson.decode, cur)
  if ok and type(decoded) == 'table' and tonumber(decoded['version']) then
    if tonumber(decoded['version']) >= tonumber(ARGV[2]) then
      return 0
    end
  end
end
redis.call('SET', KEYS[1], ARGV[1], 'EX', tonumber(ARGV[3]))
return 1
`;

export function stockCacheKey(storeId, productId) {
  return `catalog:stock:${storeId}:${productId}`;
}

export async function setStockCacheIfNewer(redis, key, payload, ttlSeconds) {
  const serialized = JSON.stringify(payload);
  return redis.eval(
    SET_IF_NEWER_LUA,
    1,
    key,
    serialized,
    String(payload.version),
    String(ttlSeconds)
  );
}
