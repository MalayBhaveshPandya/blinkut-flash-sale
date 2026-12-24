import { getCorrelationId } from '@blinkut/shared';

const BASE_URL = () => process.env.INVENTORY_SERVICE_URL || 'http://localhost:3001';

export class UpstreamHttpError extends Error {
  constructor(status, body) {
    super(`Inventory service returned HTTP ${status}`);
    this.name = 'UpstreamHttpError';
    this.status = status;
    this.body = body;
  }
}

function buildHeaders(extra = {}) {
  const headers = { ...extra };
  const correlationId = getCorrelationId();
  if (correlationId) {
    headers['x-request-id'] = correlationId;
  }
  if (process.env.INTERNAL_SERVICE_SECRET) {
    headers['x-internal-token'] = process.env.INTERNAL_SERVICE_SECRET;
  }
  return headers;
}

async function requestInventory(path, options = {}) {
  const res = await fetch(`${BASE_URL()}${path}`, {
    ...options,
    headers: buildHeaders(options.headers),
    signal: AbortSignal.timeout(3000),
  });

  const body = await res.json().catch(() => null);
  return { status: res.status, body };
}

export async function getReservation(reservationId) {
  const { status, body } = await requestInventory(`/internal/reservations/${reservationId}`, {
    method: 'GET',
  });

  if (status === 404) {
    return null;
  }
  if (status !== 200) {
    throw new UpstreamHttpError(status, body);
  }
  return body;
}

export async function confirmReservation(reservationId) {
  return requestInventory(`/internal/reservations/${reservationId}/confirm`, {
    method: 'POST',
  });
}

export async function releaseReservation(reservationId) {
  return requestInventory(`/internal/reservations/${reservationId}/release`, {
    method: 'POST',
  });
}

export async function extendReservation(reservationId, expiresAt) {
  return requestInventory(`/internal/reservations/${reservationId}/extend`, {
    method: 'POST',
    headers: { 'Content-Type': 'application/json' },
    body: JSON.stringify({ expires_at: expiresAt }),
  });
}
