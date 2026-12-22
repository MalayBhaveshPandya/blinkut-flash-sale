const RATE_LIMIT_LUA = `
local count = redis.call('INCR', KEYS[1])
if count == 1 then
  redis.call('PEXPIRE', KEYS[1], tonumber(ARGV[1]))
end
local pttl = redis.call('PTTL', KEYS[1])
if pttl < 0 then
  redis.call('PEXPIRE', KEYS[1], tonumber(ARGV[1]))
  pttl = tonumber(ARGV[1])
end
return { count, pttl }
`;

function defaultKeyGenerator(request) {
  if (request.user?.userId) {
    return request.user.userId;
  }
  const forwarded = request.headers['x-forwarded-for'];
  if (typeof forwarded === 'string' && forwarded.trim()) {
    return forwarded.split(',')[0].trim();
  }
  return request.ip || 'unknown';
}

export function createRateLimitHook({
  redis,
  limit = 1000,
  windowMs = 60_000,
  keyPrefix = 'rl',
  keyGenerator = defaultKeyGenerator,
  logger,
} = {}) {
  return async function rateLimitHook(request, reply) {
    if (!redis) return;

    const subject = keyGenerator(request);
    const key = `${keyPrefix}:${subject}`;

    try {
      const [rawCount, rawPttl] = await redis.eval(RATE_LIMIT_LUA, 1, key, String(windowMs));
      const count = Number(rawCount);
      const pttl = Math.max(0, Number(rawPttl));
      const remaining = Math.max(0, limit - count);
      const resetSeconds = Math.ceil((Date.now() + pttl) / 1000);

      reply.header('X-RateLimit-Limit', String(limit));
      reply.header('X-RateLimit-Remaining', String(remaining));
      reply.header('X-RateLimit-Reset', String(resetSeconds));

      if (count > limit) {
        const retryAfter = Math.max(1, Math.ceil(pttl / 1000));
        reply.header('Retry-After', String(retryAfter));
        return reply.code(429).send({
          error: 'Too many requests',
          retry_after: retryAfter,
        });
      }
    } catch (err) {
      const log = request.log || logger;
      if (log) {
        log.warn({ err, keyPrefix }, 'Rate limiter Redis error; failing open');
      }
    }
  };
}
