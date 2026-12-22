import { extractBearerToken, verifyToken } from '@blinkut/shared';

export async function requireAuth(request, reply) {
  const token = extractBearerToken(request.headers.authorization);
  if (!token) {
    return reply.code(401).send({ error: 'Missing or malformed Authorization header' });
  }

  try {
    request.user = verifyToken(token);
  } catch (err) {
    request.log.warn({ err }, 'JWT verification failed');
    return reply.code(401).send({ error: 'Invalid or expired token' });
  }
}
