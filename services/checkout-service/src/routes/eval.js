import { dispatchMockPaymentWebhook } from '../clients/mockPayment.js';

const mockPaymentSchema = {
  body: {
    type: 'object',
    required: ['order_id'],
    additionalProperties: false,
    properties: {
      order_id: { type: 'string', format: 'uuid' },
      outcome: { type: 'string', enum: ['succeeded', 'failed'] },
    },
  },
};

export async function evalRoutes(app) {
  if (process.env.ENABLE_EVAL_HOOK !== 'true') {
    app.log.info('Checkout eval hook disabled (ENABLE_EVAL_HOOK not set to true)');
    return;
  }

  app.post('/api/eval/mock-payment', { schema: mockPaymentSchema }, async (request, reply) => {
    const { order_id: orderId, outcome } = request.body;
    const forceFail = outcome ? outcome === 'failed' : undefined;

    const result = await dispatchMockPaymentWebhook({
      orderId,
      forceFail,
      logger: request.log,
    });

    return reply.code(200).send(result);
  });
}
