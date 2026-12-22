import { createHmac, randomUUID } from 'node:crypto';
import { getCorrelationId } from '@blinkut/shared';

export function signWebhookPayload(rawBody, secret = process.env.PAYMENT_WEBHOOK_SECRET || 'whsec_aiopen_r2_test') {
  const t = Math.floor(Date.now() / 1000);
  const v1 = createHmac('sha256', secret)
    .update(`${t}.`)
    .update(rawBody)
    .digest('hex');
  return `t=${t},v1=${v1}`;
}

export async function dispatchMockPaymentWebhook({
  orderId,
  forceFail,
  paymentId = `pay_mock_${randomUUID().slice(0, 8)}`,
  logger,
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
  const headers = {
    'Content-Type': 'application/json',
    'X-Signature': signature,
  };
  const correlationId = getCorrelationId();
  if (correlationId) {
    headers['x-request-id'] = correlationId;
  }

  const res = await fetch(`${baseUrl}/api/payments/webhook`, {
    method: 'POST',
    headers,
    body: payload,
    signal: AbortSignal.timeout(5000),
  });

  if (!res.ok && logger) {
    logger.warn({ orderId, status: res.status }, 'Mock payment webhook returned non-2xx');
  }
  return { status: res.status, event, paymentId };
}

export function scheduleMockPayment({ orderId, delayMs, forceFail, logger }) {
  const delay =
    typeof delayMs === 'number' ? delayMs : Number(process.env.MOCK_PAYMENT_DELAY_MS || 100);

  const timer = setTimeout(async () => {
    try {
      await dispatchMockPaymentWebhook({ orderId, forceFail, logger });
    } catch (err) {
      if (logger) {
        logger.warn({ err, orderId }, 'Mock payment webhook dispatch failed');
      }
    }
  }, delay);

  timer.unref();
}
