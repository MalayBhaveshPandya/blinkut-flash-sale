export function registerIncidentLogger(app, { serviceName, pool }) {
  if (!pool) return;

  app.addHook('onResponse', (request, reply, done) => {
    const statusCode = reply.statusCode;
    const rawUrl = request.routeOptions?.url || request.url || '';
    const route = rawUrl.split('?')[0];

    if (statusCode < 400 || route === '/health' || route === '/metrics') {
      done();
      return;
    }

    const method = request.method;
    const correlationId =
      request.headers['x-request-id'] ||
      request.headers['x-correlation-id'] ||
      request.id ||
      null;
    const message = `HTTP ${statusCode} on ${method} ${route}`;

    setImmediate(() => {
      pool
        .query(
          `INSERT INTO incident_events (service, route, method, status_code, correlation_id, message)
           VALUES ($1, $2, $3, $4, $5, $6)`,
          [
            serviceName,
            route,
            method,
            statusCode,
            correlationId ? String(correlationId) : null,
            message,
          ]
        )
        .catch(() => {});
    });

    done();
  });
}
