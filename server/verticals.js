import crypto from 'node:crypto';
import {query, withTenant} from './db.js';
import {HttpError} from './http.js';

function iso(value, field) {
  const date = new Date(value);
  if (!value || Number.isNaN(date.getTime())) throw new HttpError(400, `${field} must be a valid timestamp`, 'invalid_timestamp');
  return date.toISOString();
}
function money(value, field = 'amount', allowZero = true) {
  const amount = Number(value);
  if (!Number.isFinite(amount) || (allowZero ? amount < 0 : amount <= 0)) throw new HttpError(400, `${field} must be ${allowZero ? 'non-negative' : 'greater than zero'}`, 'invalid_amount');
  return amount;
}
async function product(context, productId, variantId = null) {
  const result = await query(`select p.id,p.product_type_key as "typeKey",p.title,p.currency,v.id as "variantId" from products p left join product_variants v on v.id = $4::uuid and v.product_id = p.id and v.status = 'active' where p.id = $1 and p.tenant_id = $2 and p.universe_id = $3 and p.status = 'active'`, [productId,context.tenantId,context.universeId,variantId]);
  if (!result.rowCount) throw new HttpError(404, 'Product was not found', 'product_not_found');
  if (variantId && !result.rows[0].variantId) throw new HttpError(422, 'Product variant was not found', 'variant_not_found');
  return result.rows[0];
}
async function emit(context, type, aggregateType, aggregateId, payload, client = null) {
  const runner = client || {query};
  await runner.query(`insert into outbox_events (tenant_id,universe_id,event_type,aggregate_type,aggregate_id,payload) values ($1,$2,$3,$4,$5,$6)`, [context.tenantId,context.universeId,type,aggregateType,aggregateId,payload]);
}

export async function createEntitlement(context, userId, input) {
  const item = await product(context,input.productId,input.variantId);
  if (item.typeKey !== 'digital') throw new HttpError(422, 'Digital entitlements require a digital product', 'invalid_product_type');
  const result = await query(`insert into digital_entitlements (tenant_id,universe_id,user_id,product_id,order_id,variant_id,status,license,expires_at,download_limit,metadata) values ($1,$2,$3,$4,$5,$6,'active',$7,$8,$9,$10) returning id,product_id as "productId",variant_id as "variantId",status,license,expires_at as "expiresAt",download_limit as "downloadLimit",download_count as "downloadCount",created_at as "createdAt"`, [context.tenantId,context.universeId,userId,item.id,input.orderId || null,item.variantId || null,input.license || {},input.expiresAt || null,input.downloadLimit ?? null,input.metadata || {}]);
  await emit(context,'entitlement.granted','digital_entitlement',result.rows[0].id,{entitlementId:result.rows[0].id,productId:item.id,userId});
  return result.rows[0];
}
export async function listEntitlements(context, userId) {
  const result = await query(`select id,product_id as "productId",variant_id as "variantId",order_id as "orderId",status,license,expires_at as "expiresAt",download_limit as "downloadLimit",download_count as "downloadCount",created_at as "createdAt" from digital_entitlements where tenant_id = $1 and universe_id = $2 and user_id = $3 order by created_at desc`, [context.tenantId,context.universeId,userId]);
  return result.rows;
}
export async function downloadEntitlement(context, userId, id) {
  const result = await withTenant(context.tenantId, async client => {
    const entitlement = await client.query(`select id,status,download_limit as "downloadLimit",download_count as "downloadCount",expires_at as "expiresAt",license from digital_entitlements where id = $1 and tenant_id = $2 and universe_id = $3 and user_id = $4 for update`, [id,context.tenantId,context.universeId,userId]);
    if (!entitlement.rowCount) throw new HttpError(404, 'Digital entitlement was not found', 'entitlement_not_found');
    const row = entitlement.rows[0];
    if (row.status !== 'active' || (row.expiresAt && new Date(row.expiresAt) <= new Date())) throw new HttpError(409, 'Digital entitlement is not active', 'entitlement_inactive');
    if (row.downloadLimit !== null && Number(row.downloadCount) >= Number(row.downloadLimit)) throw new HttpError(409, 'Digital download limit has been reached', 'download_limit_reached');
    const changed = await client.query(`update digital_entitlements set download_count = download_count + 1 where id = $1 returning id,download_count as "downloadCount",license`, [id]);
    return changed.rows[0];
  });
  return result;
}

export async function createServiceBooking(context, userId, input) {
  const item = await product(context,input.productId,input.variantId);
  if (!['service','bookable'].includes(item.typeKey)) throw new HttpError(422, 'Product is not bookable as a service', 'invalid_product_type');
  const startsAt = iso(input.startsAt,'startsAt'); const endsAt = iso(input.endsAt,'endsAt');
  if (new Date(endsAt) <= new Date(startsAt)) throw new HttpError(400, 'endsAt must be after startsAt', 'invalid_booking_window');
  const result = await withTenant(context.tenantId, async client => {
    if (input.slotId) {
      const slot = await client.query(`select id,capacity,reserved,status from service_slots where id = $1 and tenant_id = $2 and product_id = $3 for update`, [input.slotId,context.tenantId,item.id]);
      if (!slot.rowCount || slot.rows[0].status !== 'open' || Number(slot.rows[0].reserved) >= Number(slot.rows[0].capacity)) throw new HttpError(409, 'The requested service slot is unavailable', 'slot_unavailable');
      await client.query(`update service_slots set reserved = reserved + 1 where id = $1`, [input.slotId]);
    }
    const inserted = await client.query(`insert into service_bookings (tenant_id,universe_id,user_id,product_id,variant_id,slot_id,provider_id,status,starts_at,ends_at,location,metadata) values ($1,$2,$3,$4,$5,$6,$7,'requested',$8,$9,$10,$11) returning id,product_id as "productId",variant_id as "variantId",slot_id as "slotId",provider_id as "providerId",status,starts_at as "startsAt",ends_at as "endsAt",location,metadata,created_at as "createdAt"`, [context.tenantId,context.universeId,userId,item.id,item.variantId || null,input.slotId || null,input.providerId || null,startsAt,endsAt,input.location || {},input.metadata || {}]);
    await emit(context,'booking.requested','service_booking',inserted.rows[0].id,{bookingId:inserted.rows[0].id,productId:item.id},client);
    return inserted.rows[0];
  });
  return result;
}
export async function listServiceBookings(context,userId) { const result = await query(`select id,product_id as "productId",variant_id as "variantId",slot_id as "slotId",provider_id as "providerId",status,starts_at as "startsAt",ends_at as "endsAt",location,metadata from service_bookings where tenant_id = $1 and universe_id = $2 and user_id = $3 order by starts_at desc`, [context.tenantId,context.universeId,userId]); return result.rows; }
export async function transitionServiceBooking(context,userId,id,input) { return transitionVertical(context,'service_bookings',id,userId,input,'requested',['requested','confirmed','in_progress','completed','cancelled','no_show'],'booking.transitioned','service_booking'); }

export async function createRental(context,userId,input) {
  const item = await product(context,input.productId,input.variantId);
  if (item.typeKey !== 'rental') throw new HttpError(422, 'Product is not configured as a rental', 'invalid_product_type');
  const startsAt=iso(input.startsAt,'startsAt'); const endsAt=iso(input.endsAt,'endsAt');
  if (new Date(endsAt) <= new Date(startsAt)) throw new HttpError(400, 'endsAt must be after startsAt', 'invalid_rental_window');
  const conflict = await query(`select id from rental_contracts where tenant_id = $1 and universe_id = $2 and asset_id = $3 and status not in ('closed','disputed') and starts_at < $5 and ends_at > $4 limit 1`, [context.tenantId,context.universeId,input.assetId,startsAt,endsAt]);
  if (conflict.rowCount) throw new HttpError(409, 'The rental asset is unavailable for the requested period', 'rental_asset_unavailable');
  const result = await query(`insert into rental_contracts (tenant_id,universe_id,user_id,product_id,variant_id,asset_id,starts_at,ends_at,deposit,currency,condition_snapshot,metadata) values ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12) returning id,product_id as "productId",variant_id as "variantId",asset_id as "assetId",status,starts_at as "startsAt",ends_at as "endsAt",deposit,currency,condition_snapshot as "conditionSnapshot",metadata`, [context.tenantId,context.universeId,userId,item.id,item.variantId || null,input.assetId,startsAt,endsAt,money(input.deposit || 0,'deposit'),input.currency || context.currency,input.conditionSnapshot || {},input.metadata || {}]);
  await emit(context,'rental.reserved','rental_contract',result.rows[0].id,{rentalId:result.rows[0].id,assetId:input.assetId});
  return result.rows[0];
}
export async function listRentals(context,userId) { const result=await query(`select id,product_id as "productId",variant_id as "variantId",asset_id as "assetId",status,starts_at as "startsAt",ends_at as "endsAt",deposit,currency,condition_snapshot as "conditionSnapshot",metadata from rental_contracts where tenant_id = $1 and universe_id = $2 and user_id = $3 order by starts_at desc`,[context.tenantId,context.universeId,userId]); return result.rows.map(row=>({...row,deposit:Number(row.deposit)})); }
export async function transitionRental(context,userId,id,input) { return transitionVertical(context,'rental_contracts',id,userId,input,'reserved',['reserved','active','returned','inspected','closed','late','disputed'],'rental.transitioned','rental_contract'); }

export async function createRegulatedReview(context,userId,input) { const item=await product(context,input.productId); const result=await query(`insert into regulated_reviews (tenant_id,universe_id,user_id,product_id,order_id,review_type,evidence) values ($1,$2,$3,$4,$5,$6,$7) returning id,product_id as "productId",order_id as "orderId",review_type as "reviewType",status,evidence,created_at as "createdAt"`,[context.tenantId,context.universeId,userId,item.id,input.orderId || null,input.reviewType || 'product',input.evidence || {}]); await emit(context,'regulated.review_requested','regulated_review',result.rows[0].id,{reviewId:result.rows[0].id,productId:item.id}); return result.rows[0]; }
export async function transitionRegulatedReview(context,reviewerId,id,input) { const result=await query(`update regulated_reviews set status = $1,reviewer_id = $2,decision = decision || $3::jsonb,updated_at = now() where id = $4 and tenant_id = $5 and universe_id = $6 returning id,product_id as "productId",status,reviewer_id as "reviewerId",decision,updated_at as "updatedAt"`,[input.status,reviewerId,JSON.stringify(input.decision || {}),id,context.tenantId,context.universeId]); if(!result.rowCount) throw new HttpError(404,'Regulated review was not found','regulated_review_not_found'); await emit(context,'regulated.review_decided','regulated_review',id,{reviewId:id,status:input.status}); return result.rows[0]; }

export async function createTravelBooking(context,userId,input) { const result=await query(`insert into travel_bookings (tenant_id,universe_id,user_id,product_id,itinerary,traveler,currency,total,metadata) values ($1,$2,$3,$4,$5,$6,$7,$8,$9) returning id,product_id as "productId",status,itinerary,traveler,supplier_reference as "supplierReference",currency,total,created_at as "createdAt"`,[context.tenantId,context.universeId,userId,input.productId || null,input.itinerary || {},input.traveler || {},input.currency || context.currency,money(input.total || 0,'total'),input.metadata || {}]); await emit(context,'travel.booking_requested','travel_booking',result.rows[0].id,{bookingId:result.rows[0].id}); return {...result.rows[0],total:Number(result.rows[0].total)}; }
export async function listTravelBookings(context,userId) { const result=await query(`select id,product_id as "productId",status,itinerary,traveler,supplier_reference as "supplierReference",currency,total,created_at as "createdAt" from travel_bookings where tenant_id = $1 and universe_id = $2 and user_id = $3 order by created_at desc`,[context.tenantId,context.universeId,userId]); return result.rows.map(row=>({...row,total:Number(row.total)})); }
export async function transitionTravelBooking(context,userId,id,input) { return transitionVertical(context,'travel_bookings',id,userId,input,'pending',['pending','held','confirmed','ticketed','cancelled','refunded'],'travel.booking_transitioned','travel_booking'); }

export async function createPrescription(context,userId,input) { if(!Array.isArray(input.medications) || !input.medications.length) throw new HttpError(400,'medications must contain at least one item','prescription_validation_error'); const result=await query(`insert into pharmacy_prescriptions (tenant_id,universe_id,user_id,provider,medications,documents,metadata) values ($1,$2,$3,$4,$5::jsonb,$6::jsonb,$7) returning id,status,provider,medications,documents,created_at as "createdAt"`,[context.tenantId,context.universeId,userId,input.provider || {},JSON.stringify(input.medications),JSON.stringify(input.documents || []),input.metadata || {}]); await emit(context,'prescription.created','prescription',result.rows[0].id,{prescriptionId:result.rows[0].id,userId}); return result.rows[0]; }
export async function listPrescriptions(context,userId) { const result=await query(`select id,status,provider,medications,documents,created_at as "createdAt",updated_at as "updatedAt" from pharmacy_prescriptions where tenant_id = $1 and universe_id = $2 and user_id = $3 order by created_at desc`,[context.tenantId,context.universeId,userId]); return result.rows; }
export async function transitionPrescription(context,reviewerId,id,input) { const result=await query(`update pharmacy_prescriptions set status = $1,metadata = metadata || $2::jsonb,updated_at = now() where id = $3 and tenant_id = $4 and universe_id = $5 returning id,status,metadata,updated_at as "updatedAt"`,[input.status,JSON.stringify({reviewedBy:reviewerId,reviewedAt:new Date().toISOString(),notes:input.notes || null}),id,context.tenantId,context.universeId]); if(!result.rowCount) throw new HttpError(404,'Prescription was not found','prescription_not_found'); await emit(context,'prescription.status_changed','prescription',id,{prescriptionId:id,status:input.status}); return result.rows[0]; }

export async function createSubscriptionContract(context,userId,input) { if(!input.plan) throw new HttpError(400,'plan is required','subscription_validation_error'); const result=await query(`insert into subscription_contracts (tenant_id,universe_id,user_id,product_id,plan,interval_unit,interval_count,next_billing_at,payment_method,metadata) values ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10) returning id,product_id as "productId",plan,interval_unit as "intervalUnit",interval_count as "intervalCount",status,next_billing_at as "nextBillingAt",payment_method as "paymentMethod",metadata,created_at as "createdAt"`,[context.tenantId,context.universeId,userId,input.productId || null,input.plan,input.intervalUnit || 'month',Number(input.intervalCount || 1),input.nextBillingAt || null,input.paymentMethod || {},input.metadata || {}]); await emit(context,'subscription.created','subscription_contract',result.rows[0].id,{subscriptionId:result.rows[0].id}); return result.rows[0]; }
export async function listSubscriptionContracts(context,userId) { const result=await query(`select id,product_id as "productId",plan,interval_unit as "intervalUnit",interval_count as "intervalCount",status,next_billing_at as "nextBillingAt",payment_method as "paymentMethod",metadata,created_at as "createdAt" from subscription_contracts where tenant_id = $1 and universe_id = $2 and user_id = $3 order by created_at desc`,[context.tenantId,context.universeId,userId]); return result.rows; }
export async function transitionSubscriptionContract(context,userId,id,input) { return transitionVertical(context,'subscription_contracts',id,userId,input,'active',['active','paused','cancelled','past_due','expired'],'subscription.transitioned','subscription_contract'); }

export async function createSettlement(context,actor,input) { const seller = await query(`select id from seller_profiles where id = $1 and tenant_id = $2 and ($3 in ('admin','owner') or user_id = $4)`,[input.sellerId,context.tenantId,actor.role,actor.sub]); if(!seller.rowCount) throw new HttpError(404,'Seller was not found','seller_not_found'); const amount=money(input.amount,'amount'); const commission=money(input.commission || 0,'commission'); const result=await query(`insert into marketplace_settlements (tenant_id,universe_id,seller_id,order_id,amount,commission,currency,metadata) values ($1,$2,$3,$4,$5,$6,$7,$8) returning id,seller_id as "sellerId",order_id as "orderId",amount,commission,currency,status,metadata,created_at as "createdAt"`,[context.tenantId,context.universeId,seller.rows[0].id,input.orderId || null,amount,commission,input.currency || context.currency,input.metadata || {}]); await emit(context,'seller.payout_requested','marketplace_settlement',result.rows[0].id,{settlementId:result.rows[0].id,sellerId:seller.rows[0].id}); return {...result.rows[0],amount:Number(result.rows[0].amount),commission:Number(result.rows[0].commission)}; }
export async function listSettlements(context,actor,sellerId = null) { const seller=await query(`select id from seller_profiles where tenant_id = $1 and (($2 in ('admin','owner') and ($3::uuid is null or id = $3::uuid)) or user_id = $4) order by case when id = $3::uuid then 0 else 1 end limit 1`,[context.tenantId,actor.role,sellerId,actor.sub]); if(!seller.rowCount) throw new HttpError(404,'Seller was not found','seller_not_found'); const result=await query(`select id,seller_id as "sellerId",order_id as "orderId",amount,commission,currency,status,provider_reference as "providerReference",metadata,created_at as "createdAt" from marketplace_settlements where tenant_id = $1 and universe_id = $2 and seller_id = $3 order by created_at desc`,[context.tenantId,context.universeId,seller.rows[0].id]); return result.rows.map(row=>({...row,amount:Number(row.amount),commission:Number(row.commission)})); }
export async function transitionSettlement(context,id,input) { const result=await query(`update marketplace_settlements set status = $1,provider_reference = coalesce($2,provider_reference),metadata = metadata || $3::jsonb,updated_at = now() where id = $4 and tenant_id = $5 and universe_id = $6 returning id,status,provider_reference as "providerReference",metadata,updated_at as "updatedAt"`,[input.status,input.providerReference || null,JSON.stringify(input.metadata || {}),id,context.tenantId,context.universeId]); if(!result.rowCount) throw new HttpError(404,'Settlement was not found','settlement_not_found'); return result.rows[0]; }

export async function listAllocations(context, userId, orderId) { const result=await query(`select fa.id,fa.order_id as "orderId",fa.order_item_id as "orderItemId",fa.node_id as "nodeId",fa.product_id as "productId",fa.variant_id as "variantId",fa.quantity,fa.status,fn.node_key as "nodeKey",fa.created_at as "createdAt" from fulfillment_allocations fa left join fulfillment_nodes fn on fn.id = fa.node_id join orders o on o.id = fa.order_id where fa.tenant_id = $1 and fa.universe_id = $2 and fa.order_id = $3 and o.user_id = $4 order by fa.created_at`,[context.tenantId,context.universeId,orderId,userId]); return result.rows.map(row=>({...row,quantity:Number(row.quantity)})); }

async function transitionVertical(context,table,id,userId,input,initialStatus,states,eventType,aggregateType) {
  if (!states.includes(input.status)) throw new HttpError(400,'Unsupported status transition','invalid_vertical_status');
  const result=await query(`update ${table} set status = $1,metadata = metadata || $2::jsonb,updated_at = now() where id = $3 and tenant_id = $4 and universe_id = $5 and user_id = $6 and status = $7 returning *`,[input.status,JSON.stringify({transitionedBy:userId,transitionedAt:new Date().toISOString()}),id,context.tenantId,context.universeId,userId,input.fromStatus || input.currentStatus || initialStatus]);
  if (!result.rowCount) throw new HttpError(409, 'The resource state does not match the requested transition', 'vertical_state_conflict');
  await emit(context,eventType,aggregateType,id,{id,status:input.status});
  return result.rows[0];
}
