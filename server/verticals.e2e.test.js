import test, {after, before} from 'node:test';
import assert from 'node:assert/strict';
import app from './app.js';
import {closeDb, query} from './db.js';
import {processVerticalEvent} from './workers/vertical-worker.js';

let server;
let base;
const context = {'content-type':'application/json','x-tenant-id':'us','x-universe-id':'consumer','x-locale':'en-US','x-currency':'USD','x-channel':'web'};

before(async () => { server = app.listen(0); await new Promise(resolve => server.once('listening', resolve)); base = `http://127.0.0.1:${server.address().port}`; });
after(async () => { await new Promise(resolve => server.close(resolve)); await closeDb(); });

async function request(path, options = {}, expected = true) {
  const response = await fetch(base + path, {...options,headers:{...context,...(options.headers || {})}});
  const body = response.status === 204 ? null : await response.json();
  if (expected) assert.equal(response.ok,true,`${path} returned ${response.status}: ${JSON.stringify(body)}`);
  return {response,body};
}

test('vertical APIs persist state, emit events, and enforce failures', async () => {
  const customer = await request('/api/auth/register',{method:'POST',body:JSON.stringify({email:`vertical-${Date.now()}@example.com`,password:'vertical-password-123'})});
  const bearer = {authorization:`Bearer ${customer.body.accessToken}`};
  const adminLogin = await request('/api/auth/login',{method:'POST',body:JSON.stringify({email:'admin.demo@marketly.local',password:'Marketly-Demo-2026!'})});
  const admin = {authorization:`Bearer ${adminLogin.body.accessToken}`};
  const stamp = Date.now();
  const create = async (typeKey, attributes) => (await request('/api/seller/catalog/products',{method:'POST',headers:admin,body:JSON.stringify({typeKey,sku:`VERT-${typeKey}-${stamp}`,slug:`vert-${typeKey}-${stamp}`,title:`Vertical ${typeKey}`,price:20,currency:'USD',attributes})})).body.data;
  const digital = await create('digital',{assetRef:`asset://${stamp}`});
  const service = await create('service',{serviceConfig:{durationMinutes:60}});
  const rental = await create('rental',{rentalPeriod:{unit:'day'}});
  const regulated = await create('regulated',{complianceProfile:{jurisdiction:'US'}});
  const identifier = await request(`/api/admin/catalog/products/${digital.id}/identifiers`,{method:'PUT',headers:admin,body:JSON.stringify({identifierType:'GTIN',identifierValue:`000${stamp}`})});
  assert.equal(identifier.body.data.identifierType,'GTIN');
  const taxonomy = await request(`/api/admin/catalog/taxonomy/attributes/material_${stamp}`,{method:'PUT',headers:admin,body:JSON.stringify({displayName:'Material',dataType:'string',searchable:true})});
  assert.equal(taxonomy.body.data.attributeKey,`material_${stamp}`);
  const quality = await request(`/api/admin/catalog/products/${digital.id}/quality-check`,{method:'POST',headers:admin,body:JSON.stringify({})});
  assert.equal(typeof quality.body.data.score,'number');
  const imported = await request('/api/admin/catalog/imports',{method:'POST',headers:admin,body:JSON.stringify({source:'vertical-test',records:[{typeKey:'physical',sku:`IMPORT-${stamp}`,slug:`import-${stamp}`,title:'Imported catalog item',description:'Imported catalog item with complete description',price:12,currency:'USD'}]})});
  assert.equal(imported.body.data.status,'completed');
  const localized = await request(`/api/seller/catalog/products/${digital.id}/localizations/es-US`,{method:'PUT',headers:admin,body:JSON.stringify({title:'Producto digital',description:'Contenido descargable'})});
  assert.equal(localized.body.data.locale,'es-US');
  const localizedRead = await request(`/api/catalog/products/${digital.id}`,{headers:{'x-locale':'es-US'}});
  assert.equal(localizedRead.body.data.title,'Producto digital');
  const converted = await request('/api/catalog/convert?amount=1&fromUnit=kg&toUnit=g');
  assert.equal(converted.body.data.value,1000);
  const priceBookKey = `vertical-book-${stamp}`;
  await request(`/api/admin/catalog/price-books/${priceBookKey}`,{method:'PUT',headers:admin,body:JSON.stringify({currency:'USD',status:'active'})});
  await request(`/api/admin/catalog/price-books/${priceBookKey}/entries`,{method:'PUT',headers:admin,body:JSON.stringify({productId:digital.id,price:9})});
  const pricedCart = await request('/api/cart/items',{method:'POST',headers:bearer,body:JSON.stringify({productId:digital.id,quantity:1})});
  assert.equal(pricedCart.body.data.items[0].unitPrice,9);
  const entitlement = await request('/api/digital/entitlements',{method:'POST',headers:bearer,body:JSON.stringify({productId:digital.id,downloadLimit:1})});
  assert.equal(entitlement.body.data.status,'active');
  await request(`/api/digital/entitlements/${entitlement.body.data.id}/download`,{method:'POST',headers:bearer});
  const exceeded = await request(`/api/digital/entitlements/${entitlement.body.data.id}/download`,{method:'POST',headers:bearer},false);
  assert.equal(exceeded.body.error.code,'download_limit_reached');
  const start = new Date(Date.now() + 86400000).toISOString(); const end = new Date(Date.now() + 90000000).toISOString();
  const booking = await request('/api/service-bookings',{method:'POST',headers:bearer,body:JSON.stringify({productId:service.id,startsAt:start,endsAt:end})});
  assert.equal(booking.body.data.status,'requested');
  await processVerticalEvent({event_type:'booking.requested',tenant_id:'us',payload:{bookingId:booking.body.data.id}});
  const bookings = await request('/api/service-bookings',{headers:bearer});
  assert.equal(bookings.body.data[0].status,'confirmed');
  const rentalResult = await request('/api/rentals',{method:'POST',headers:bearer,body:JSON.stringify({productId:rental.id,assetId:`asset-${stamp}`,startsAt:start,endsAt:end,deposit:50})});
  assert.equal(rentalResult.body.data.status,'reserved');
  const rentalConflict = await request('/api/rentals',{method:'POST',headers:bearer,body:JSON.stringify({productId:rental.id,assetId:`asset-${stamp}`,startsAt:start,endsAt:end})},false);
  assert.equal(rentalConflict.response.ok,false);
  const travel = await request('/api/travel/bookings',{method:'POST',headers:bearer,body:JSON.stringify({itinerary:{segments:[{from:'JFK',to:'LHR'}]},traveler:{name:'Test Traveler'},total:400})});
  assert.equal(travel.body.data.status,'pending');
  const prescription = await request('/api/pharmacy/prescriptions',{method:'POST',headers:bearer,body:JSON.stringify({medications:[{name:'Test medicine',dose:'10mg'}]})});
  assert.equal(prescription.body.data.status,'submitted');
  const subscription = await request('/api/subscription-contracts',{method:'POST',headers:bearer,body:JSON.stringify({plan:'pro',intervalUnit:'month'})});
  assert.equal(subscription.body.data.status,'active');
  const review = await request('/api/regulated/reviews',{method:'POST',headers:bearer,body:JSON.stringify({productId:regulated.id,reviewType:'age',evidence:{verified:true}})});
  assert.equal(review.body.data.status,'pending');
  const eventCount = await query(`select count(*)::int as count from outbox_events where tenant_id = 'us' and event_type in ('entitlement.granted','booking.requested','rental.reserved','travel.booking_requested','prescription.created','subscription.created','regulated.review_requested')`);
  assert.ok(eventCount.rows[0].count >= 7);
});
