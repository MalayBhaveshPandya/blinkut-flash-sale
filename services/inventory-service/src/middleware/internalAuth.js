import { timingSafeEqual } from 'node:crypto';

export async function requireInternalAuth(request, reply) {
  const expected = process.env.INTERNAL_SERVICE_SECRET;
  if (!expected) {
    request.log.error('INTERNAL_SERVICE_SECRET is not configured');
    return reply.code(500).send({ error: 'Internal auth misconfigured' });
  }

  const provided = request.headers['x-internal-token'];
  if (typeof provided !== 'string') {
    return reply.code(401).send({ error: 'Missing internal service token' });
  }

  const expectedBuf = Buffer.from(expected);
  const providedBuf = Buffer.from(provided);
  if (expectedBuf.length !== providedBuf.length || !timingSafeEqual(expectedBuf, providedBuf)) {
    return reply.code(401).send({ error: 'Invalid internal service token' });
  }
}
