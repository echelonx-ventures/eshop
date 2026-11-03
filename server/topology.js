import {capabilities, query} from './db.js';

export async function resolveTopology(context) {
  if (!capabilities.joins) return null;
  const result = await query(`select c.shard_key as "shardKey",p.plane_key as "planeKey",p.adapter_module as "adapterModule",p.endpoint_secret_ref as "endpointSecretRef",p.topology,p.capacity,c.region_key as "regionKey",c.health_score as "healthScore",c.priority from tenant_data_route_candidates c join data_planes p on p.id = c.data_plane_id where c.tenant_id = $1 and (c.universe_id = $2 or c.universe_id is null) and c.status = 'active' and p.status = 'active' and c.health_score >= c.minimum_health and c.effective_from <= now() and (c.effective_until is null or c.effective_until > now()) order by case when c.universe_id = $2 then 0 else 1 end,c.priority asc,c.weight desc,c.health_score desc limit 1`, [context.tenantId, context.universeId]);
  if (result.rowCount) return result.rows[0];
  const fallback = await query(`select r.shard_key as "shardKey",p.plane_key as "planeKey",p.adapter_module as "adapterModule",p.endpoint_secret_ref as "endpointSecretRef",p.topology,p.capacity from tenant_data_routes r join data_planes p on p.id = r.data_plane_id where r.tenant_id = $1 and (r.universe_id = $2 or r.universe_id is null) and p.status = 'active' and r.effective_from <= now() and (r.effective_until is null or r.effective_until > now()) order by case when r.universe_id = $2 then 0 else 1 end, r.weight desc limit 1`, [context.tenantId, context.universeId]);
  return fallback.rows[0] || null;
}
