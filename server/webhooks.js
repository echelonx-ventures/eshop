import crypto from 'node:crypto';
import {loadConnectorSecret} from './secrets.js';
import {publishEvent} from './events.js';
import {HttpError} from './http.js';
import {recordWebhook} from './observability.js';
import {capabilities, query} from './db.js';

function secretValue(secret) { return typeof secret === 'string' ? secret : secret?.webhookSecret || secret?.signingSecret || secret?.apiKey || secret?.token || secret?.value; }

function verifySignature(rawBody, signature, secret, algorithm = 'sha256') {
  if (!signature || !secret) return false;
  const supplied = signature.replace(/^sha\d+=/, '');
  const expected = crypto.createHmac(algorithm, secret).update(rawBody).digest('hex');
  const left = Buffer.from(supplied, 'utf8'); const right = Buffer.from(expected, 'utf8');
  return left.length === right.length && crypto.timingSafeEqual(left, right);
}

function firstValue(payload, keys) { for (const key of keys) if (payload?.[key] !== undefined && payload?.[key] !== null) return payload[key]; return null; }

async function projectProviderState(serviceType, context, payload) {
  if (!capabilities.joins) return;
  if (serviceType === 'payment') {
    const providerIntentId = firstValue(payload, ['providerIntentId','paymentIntentId','intent_id']);
    const status = firstValue(payload, ['status','paymentStatus']);
    if (!providerIntentId || !['requires_payment_method','requires_action','processing','succeeded','failed','cancelled'].includes(status)) return;
    const reference = firstValue(payload, ['providerReference','chargeId','transactionId']);
    await query(`update payment_intents set status = $1, provider_reference = coalesce($2,provider_reference), metadata = metadata || $3::jsonb, updated_at = now() where tenant_id = $4 and (provider_intent_id = $5 or id::text = $5) and exists (select 1 from orders where orders.id = payment_intents.order_id and orders.universe_id = $6)`, [status, reference, JSON.stringify({webhook:true}), context.tenantId, providerIntentId, context.universeId]);
    if (status === 'succeeded') await query(`update orders o set status = 'paid', payment_status = 'succeeded', payment_reference = coalesce($1,o.payment_reference), updated_at = now() from payment_intents pi where pi.order_id = o.id and pi.tenant_id = $2 and o.universe_id = $3 and (pi.provider_intent_id = $4 or pi.id::text = $4) and o.status = 'pending_payment'`, [reference, context.tenantId, context.universeId, providerIntentId]);
    if (['failed','cancelled'].includes(status)) await query(`update orders o set payment_status = $1, updated_at = now() from payment_intents pi where pi.order_id = o.id and pi.tenant_id = $2 and o.universe_id = $3 and (pi.provider_intent_id = $4 or pi.id::text = $4) and o.status = 'pending_payment'`, [status, context.tenantId, context.universeId, providerIntentId]);
  }
  if (serviceType === 'fulfillment' || serviceType === 'logistics') {
    const shipmentId = firstValue(payload, ['shipmentId','shipment_id']);
    const trackingNumber = firstValue(payload, ['trackingNumber','tracking_number','tracking']);
    const status = firstValue(payload, ['status','shipmentStatus']);
    if (!shipmentId || !['pending','label_created','in_transit','out_for_delivery','delivered','exception'].includes(status)) return;
    await query(`update shipments set status = $1, tracking_number = coalesce($2,tracking_number), events = events || $3::jsonb, updated_at = now() where tenant_id = $4 and (id::text = $5 or tracking_number = $5) and exists (select 1 from orders where orders.id = shipments.order_id and orders.universe_id = $6)`, [status, trackingNumber, JSON.stringify([{type:status,at:new Date().toISOString(),source:'provider_webhook'}]), context.tenantId, shipmentId, context.universeId]);
    if (status === 'delivered') await query(`update orders o set status = 'delivered', updated_at = now() from shipments s where s.order_id = o.id and s.tenant_id = $1 and o.universe_id = $2 and (s.id::text = $3 or s.tracking_number = $3)`, [context.tenantId, context.universeId, shipmentId]);
  }
}

export async function acceptWebhook({connector, context, req}) {
  const webhook = connector.config?.webhook || {};
  const secret = secretValue(await loadConnectorSecret(connector));
  const signatureHeader = webhook.signatureHeader || 'x-signature';
  if (webhook.requireSignature !== false && !verifySignature(req.rawBody || Buffer.from(JSON.stringify(req.body || {})), req.get(signatureHeader), secret, webhook.signatureAlgorithm || 'sha256')) {
    recordWebhook(connector.service_type, 'invalid_signature');
    throw new HttpError(401, 'Webhook signature is invalid', 'invalid_webhook_signature');
  }
  const eventId = req.get(webhook.eventHeader || 'x-event-id') || req.body?.id || crypto.createHash('sha256').update(req.rawBody || JSON.stringify(req.body || {})).digest('hex');
  const eventType = req.get(webhook.typeHeader || 'x-event-type') || req.body?.type || `${connector.service_type}.webhook`;
  try {
    const published = await publishEvent({eventId, type:eventType, source:`provider:${connector.connector_key}`, subject:req.body?.subject || null, data:{connectorKey:connector.connector_key, payload:req.body}, context});
    await projectProviderState(connector.service_type, context, req.body || {});
    recordWebhook(connector.service_type, published?.envelope ? 'accepted' : 'duplicate');
    return {eventId,eventType,duplicate:false};
  } catch (error) {
    if (error.code === 'event_id_exists') { await projectProviderState(connector.service_type, context, req.body || {}); recordWebhook(connector.service_type, 'duplicate'); return {eventId,eventType,duplicate:true}; }
    recordWebhook(connector.service_type, 'failed'); throw error;
  }
}
