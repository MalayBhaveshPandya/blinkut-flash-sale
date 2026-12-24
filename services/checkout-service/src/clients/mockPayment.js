import { createHmac, randomUUID } from 'node:crypto';
import { getCorrelationId } from '@blinkut/shared';

export function signWebhookPayload(
  rawBody,
  secret = process.env.PAYMENT_WEBHOOK_SECRET || 'whsec_aiopen_r2_test'
) {
  const t = Math.floor(Date.now() / 1000);
  const v1 = createHmac('sha256', secret)
    .update(`${t}.`)
    .update(rawBody)
    .digest('hex');
  return `t=${t},v1=${v1}`;
}

async function sleepUnref(ms) {
  await new Promise((resolve) => {
    const timer = setTimeout(resolve, ms);
    timer.unref();
  });
}

export async function dispatchMockPaymentWebhook({
  orderId,
  forceFail,
  paymentId = `pay_mock_${randomUUID().slice(0, 8)}`,
  logger,
  targetUrl,
  maxRetries = Number(process.env.MOCK_PAYMENT_MAX_RETRIES || 3),
}) {
  const failRate = Number(process.env.MOCK_PAYMENT_FAIL_RATE || 0);
  const shouldFail = typeof forceFail === 'boolean' ? forceFail : Math.random() < failRate;
  const event = shouldFail ? 'payment.failed' : 'payment.succeeded';

  const payload = JSON.stringify({
    event,
    order_id: orderId,
    payment_id: paymentId,
    ...(shouldFail ? { failure_reason: 'MOCK_PAYMENT_DECLINED' } : {}),
  });

  const signature = signWebhookPayload(payload);
  const baseUrl =
    process.env.CHECKOUT_SELF_URL || `http://127.0.0.1:${process.env.CHECKOUT_PORT || 3002}`;
  const url = targetUrl || `${baseUrl}/api/payments/webhook`;
  const headers = {
    'Content-Type': 'application/json',
    'X-Signature': signature,
  };
  const correlationId = getCorrelationId();
  if (correlationId) {
    headers['x-request-id'] = correlationId;
  }

  let lastErr = null;
  for (let attempt = 0; attempt <= maxRetries; attempt++) {
    try {
      const res = await fetch(url, {
        method: 'POST',
        headers,
        body: payload,
        signal: AbortSignal.timeout(5000),
      });

      if (res.status < 500) {
        if (!res.ok && logger) {
          logger.warn({ orderId, status: res.status }, 'Mock payment webhook returned non-2xx');
        }
        return { status: res.status, event, paymentId, attempts: attempt + 1 };
      }

      lastErr = new Error(`Webhook returned HTTP ${res.status}`);
      if (logger) {
        logger.warn(
          { orderId, status: res.status, attempt: attempt + 1 },
          'Mock payment webhook returned 5xx; retrying'
        );
      }
    } catch (err) {
      lastErr = err;
      if (logger) {
        logger.warn(
          { err, orderId, attempt: attempt + 1 },
          'Mock payment webhook network/timeout error; retrying'
        );
      }
    }

    if (attempt < maxRetries) {
      await sleepUnref(200 * 2 ** attempt);
    }
  }

  throw lastErr;
}

export function scheduleMockPayment({ orderId, delayMs, forceFail, logger }) {
  const delay =
    typeof delayMs === 'number' ? delayMs : Number(process.env.MOCK_PAYMENT_DELAY_MS || 100);

  const timer = setTimeout(async () => {
    try {
      await dispatchMockPaymentWebhook({ orderId, forceFail, logger });
    } catch (err) {
      if (logger) {
        logger.warn({ err, orderId }, 'Mock payment webhook dispatch exhausted retries');
      }
    }
  }, delay);

  timer.unref();
}
