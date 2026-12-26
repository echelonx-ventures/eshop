import {closeDb, query, withTransaction} from '../db.js';

const verticalEvents = [
  'entitlement.granted','booking.requested','rental.reserved','regulated.review_requested',
  'travel.booking_requested','prescription.created','subscription.created','seller.payout_requested','payment.authorized'
];

async function claimEvent() {
  return withTransaction(async client => {
    const result = await client.query(`select id,tenant_id,universe_id,event_type,payload from outbox_events where ((status = 'pending' and available_at <= now()) or (status = 'processing' and claimed_at < now() - interval '5 minutes')) and event_type = any($1::text[]) order by created_at for update skip locked limit 1`, [verticalEvents]);
    if (!result.rowCount) return null;
    const event = result.rows[0];
    await client.query(`update outbox_events set status = 'processing',attempts = attempts + 1,claimed_at = now() where id = $1`, [event.id]);
    return event;
  });
}

export async function processVerticalEvent(event) {
  const id = event.payload?.entitlementId || event.payload?.bookingId || event.payload?.rentalId || event.payload?.reviewId || event.payload?.prescriptionId || event.payload?.subscriptionId || event.payload?.settlementId;
  if (!id && event.event_type !== 'payment.authorized') return;
  if (event.event_type === 'booking.requested') await query(`update service_bookings set status = 'confirmed',metadata = metadata || $1::jsonb,updated_at = now() where id = $2 and tenant_id = $3 and status = 'requested'`, [{worker:'vertical',processedAt:new Date().toISOString()},id,event.tenant_id]);
  if (event.event_type === 'travel.booking_requested') await query(`update travel_bookings set status = 'held',metadata = metadata || $1::jsonb,updated_at = now() where id = $2 and tenant_id = $3 and status = 'pending'`, [{worker:'vertical',processedAt:new Date().toISOString()},id,event.tenant_id]);
  if (event.event_type === 'prescription.created') await query(`update pharmacy_prescriptions set status = 'under_review',metadata = metadata || $1::jsonb,updated_at = now() where id = $2 and tenant_id = $3 and status = 'submitted'`, [{worker:'vertical',processedAt:new Date().toISOString()},id,event.tenant_id]);
  if (event.event_type === 'seller.payout_requested') await query(`update marketplace_settlements set status = 'processing',metadata = metadata || $1::jsonb,updated_at = now() where id = $2 and tenant_id = $3 and status = 'pending'`, [{worker:'vertical',processedAt:new Date().toISOString()},id,event.tenant_id]);
  if (event.event_type === 'entitlement.granted') await query(`update digital_entitlements set metadata = metadata || $1::jsonb,updated_at = now() where id = $2 and tenant_id = $3`, [{worker:'vertical',processedAt:new Date().toISOString()},id,event.tenant_id]);
  if (event.event_type === 'payment.authorized' && event.payload?.orderId) {
    const items = await query(`select o.user_id as "userId",oi.product_id as "productId",oi.variant_id as "variantId",oi.order_id as "orderId" from order_items oi join orders o on o.id = oi.order_id join products p on p.id = oi.product_id where oi.order_id = $1 and o.tenant_id = $2 and p.product_type_key = 'digital'`, [event.payload.orderId,event.tenant_id]);
    for (const item of items.rows) await query(`insert into digital_entitlements (tenant_id,universe_id,user_id,product_id,order_id,variant_id,status,metadata) select $1,$2,$3,$4,$5,$6,'active',$7 where not exists (select 1 from digital_entitlements where tenant_id = $1 and order_id = $5 and product_id = $4 and user_id = $3)`, [event.tenant_id,event.universe_id,item.userId,item.productId,item.orderId,item.variantId,{source:'payment.authorized',paymentIntentId:event.payload.paymentIntentId || null}]);
  }
}

async function markPublished(id) { await query(`update outbox_events set status = 'published',claimed_at = null,processed_at = now() where id = $1`, [id]); }
async function markFailed(id,error) { await query(`update outbox_events set status = case when attempts >= 10 then 'failed' else 'pending' end,claimed_at = null,available_at = now() + interval '30 seconds',last_error = $2 where id = $1`, [id,error.message.slice(0,1000)]); }

async function main() {
  console.log('Vertical worker started');
  while (true) {
    const event = await claimEvent();
    if (!event) { await new Promise(resolve => setTimeout(resolve,1000)); continue; }
    try { await processVerticalEvent(event); await markPublished(event.id); }
    catch (error) { console.error(`Vertical event ${event.id} failed:`,error.message); await markFailed(event.id,error); }
  }
}

if (import.meta.url === `file://${process.argv[1]}`) main().catch(async error => { console.error(error); await closeDb(); process.exitCode = 1; });
