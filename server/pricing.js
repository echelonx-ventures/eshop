import {query} from './db.js';
import {HttpError} from './http.js';

function numeric(value) { return Number(value); }

export async function resolveFxRate(context, fromCurrency, toCurrency, at = new Date()) {
  const from = String(fromCurrency || context.currency).toUpperCase();
  const to = String(toCurrency || context.currency).toUpperCase();
  if (from === to) return {rate:1, source:'identity', effectiveFrom:at.toISOString()};
  const direct = await query(`select rate,effective_from as "effectiveFrom",source from fx_rates where tenant_id = $1 and (universe_id = $2 or universe_id is null) and from_currency = $3 and to_currency = $4 and effective_from <= $5 and (effective_until is null or effective_until > $5) order by case when universe_id = $2 then 0 else 1 end,effective_from desc limit 1`, [context.tenantId,context.universeId,from,to,at]);
  if (direct.rowCount) return {rate:numeric(direct.rows[0].rate),source:direct.rows[0].source,effectiveFrom:direct.rows[0].effectiveFrom};
  const inverse = await query(`select rate,effective_from as "effectiveFrom",source from fx_rates where tenant_id = $1 and (universe_id = $2 or universe_id is null) and from_currency = $3 and to_currency = $4 and effective_from <= $5 and (effective_until is null or effective_until > $5) order by case when universe_id = $2 then 0 else 1 end,effective_from desc limit 1`, [context.tenantId,context.universeId,to,from,at]);
  if (inverse.rowCount) return {rate:1 / numeric(inverse.rows[0].rate),source:`inverse:${inverse.rows[0].source}`,effectiveFrom:inverse.rows[0].effectiveFrom};
  throw new HttpError(422, `No effective FX rate is configured from ${from} to ${to}`, 'fx_rate_unavailable');
}

export async function resolveCatalogPrice(context, productId, variantId, quantity = 1, at = new Date()) {
  const product = await query(`select p.id,p.price,p.currency,v.id as "variantId",v.price as "variantPrice",v.currency as "variantCurrency" from products p left join product_variants v on v.id = $4::uuid and v.product_id = p.id and v.tenant_id = p.tenant_id and v.universe_id = p.universe_id and v.status = 'active' where p.id = $1 and p.tenant_id = $2 and p.universe_id = $3 and p.status = 'active'`, [productId,context.tenantId,context.universeId,variantId || null]);
  if (!product.rowCount) throw new HttpError(404, 'Product was not found', 'product_not_found');
  if (variantId && !product.rows[0].variantId) throw new HttpError(422, 'Product variant was not found', 'variant_not_found');
  const sourcePrice = variantId ? numeric(product.rows[0].variantPrice) : numeric(product.rows[0].price);
  const sourceCurrency = variantId ? product.rows[0].variantCurrency : product.rows[0].currency;
  const book = await query(`select pb.id,pb.price_book_key as "priceBookKey",pb.currency,pb.locale,pb.channel,pb.region_key as "regionKey",pb.country_code as "countryCode",pbe.price,pbe.compare_at_price as "compareAtPrice" from price_books pb join price_book_entries pbe on pbe.price_book_id = pb.id and pbe.tenant_id = pb.tenant_id and pbe.product_id = $3 and pbe.variant_id is not distinct from $4::uuid and pbe.min_quantity <= $5 where pb.tenant_id = $1 and (pb.universe_id = $2 or pb.universe_id is null) and pb.currency = $6 and pb.status = 'active' and pb.effective_from <= $7 and (pb.effective_until is null or pb.effective_until > $7) and (pb.locale is null or pb.locale = $8) and (pb.channel is null or pb.channel = $9) and (pb.region_key is null or pb.region_key = $10) and (pb.country_code is null or pb.country_code = $11) order by case when pb.universe_id = $2 then 0 else 1 end,case when pb.locale = $8 then 0 else 1 end,case when pb.channel = $9 then 0 else 1 end,case when pb.region_key = $10 then 0 else 1 end,case when pb.country_code = $11 then 0 else 1 end,pb.effective_from desc,pbe.min_quantity desc limit 1`, [context.tenantId,context.universeId,productId,variantId || null,quantity,context.currency,at,context.locale,context.channel || 'web',context.region,context.countryCode]);
  if (book.rowCount) return {unitPrice:numeric(book.rows[0].price),compareAtPrice:book.rows[0].compareAtPrice === null ? null : numeric(book.rows[0].compareAtPrice),currency:context.currency,sourceCurrency,fxRate:1,priceSource:`price_book:${book.rows[0].priceBookKey}`,priceBookId:book.rows[0].id,effectiveFrom:at.toISOString()};
  const fx = await resolveFxRate(context, sourceCurrency, context.currency, at);
  return {unitPrice:sourcePrice * fx.rate,compareAtPrice:null,currency:context.currency,sourceCurrency,fxRate:fx.rate,priceSource:fx.source,priceBookId:null,effectiveFrom:fx.effectiveFrom};
}

export function taxSnapshot(tax, taxInclusive) {
  const rate = numeric(tax?.rate || 0);
  const reported = numeric(tax?.amount || 0);
  if (!taxInclusive) return {inclusive:false,rate,amount:reported,netAmount:null,grossAmount:null,jurisdiction:tax?.jurisdiction || null};
  const grossAmount = numeric(tax?.grossAmount || tax?.amount || 0);
  const netAmount = tax?.netAmount === undefined && rate > 0 ? grossAmount / (1 + rate) : numeric(tax?.netAmount ?? grossAmount);
  return {inclusive:true,rate,amount:Math.max(0,grossAmount - netAmount),netAmount,grossAmount,jurisdiction:tax?.jurisdiction || null};
}
