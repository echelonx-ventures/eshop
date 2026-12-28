import crypto from 'node:crypto';
import fs from 'node:fs';
import path from 'node:path';
import {fileURLToPath} from 'node:url';
import {query} from './db.js';
import {HttpError} from './http.js';

const BUILTIN_CONTROL_TYPES = {
  global_infrastructure:{label:'Global production infrastructure',required:['regions','database','cache','cdn','objectStorage','eventStream','autoscaling','serviceDiscovery','failover']},
  fulfillment_network:{label:'Fulfillment network',required:['warehouses','carriers','routing','delivery','pickup','inventory']},
  ml_platform:{label:'Machine-learning platform',required:['behavioralPipeline','featureStore','modelRegistry','training','evaluation','retraining']},
  search_platform:{label:'Advanced search',required:['cluster','analyzers','synonyms','ranking','facets','autocomplete','experiments','analytics']},
  marketplace_operations:{label:'Marketplace operations',required:['kyc','sellerPerformance','moderation','brandProtection','tax','payouts']},
  financial_platform:{label:'Financial infrastructure',required:['settlement','currencies','disputes','taxDocuments','invoices','financing','wallet','giftCards','reconciliation']},
  customer_ecosystem:{label:'Customer ecosystem',required:['mobile','notifications','support','procurement','accessibility','localization']},
  security_compliance:{label:'Security and compliance',required:['pci','soc2','iso27001','privacy','kms','siem','pam','incidentResponse','penetrationTesting','retention']},
  reliability:{label:'Reliability engineering',required:['tracing','logging','slos','errorBudgets','chaos','queueLag','progressiveDelivery','backups']},
  scale_validation:{label:'Scale validation',required:['datasets','concurrency','soak','failureInjection','objectives']},
  integration_contract:{label:'Commercial integration',required:['serviceType','providers','sandbox','certification','contractTests','credentialRef','support']}
};

const manifestPath = path.resolve(path.dirname(fileURLToPath(import.meta.url)), '..', 'platform-config.json');
const manifest = JSON.parse(fs.readFileSync(manifestPath, 'utf8'));
const manifestTypes = Object.fromEntries((manifest.controlPlaneDomains || []).map(domain => [domain.key, {label:domain.label || domain.key, required:domain.required || BUILTIN_CONTROL_TYPES[domain.key]?.required || [] , supports:domain.supports || []}]));
export const CONTROL_TYPES = Object.freeze({...BUILTIN_CONTROL_TYPES,...manifestTypes});

const SENSITIVE = /pass(word)?|secret|token|api[_-]?key|private[_-]?key|client[_-]?secret|credential/i;
const SCOPE_RANK = {platform:0,tenant:1,universe:2,region:3,country:4,channel:5,environment:6};

function walk(value, path = []) {
  if (!value || typeof value !== 'object') return;
  for (const [key, child] of Object.entries(value)) {
    if (SENSITIVE.test(key)) throw new HttpError(400, `Sensitive value must be stored in an encrypted secret reference: ${[...path,key].join('.')}`, 'sensitive_config_value');
    walk(child, [...path,key]);
  }
}

export function validateControlConfig(type, config = {}) {
  const definition = CONTROL_TYPES[type];
  if (!definition) throw new HttpError(400, `Unsupported control type: ${type}`, 'unsupported_control_type');
  if (!config || typeof config !== 'object' || Array.isArray(config)) throw new HttpError(400, 'Control config must be an object', 'invalid_control_config');
  walk(config);
  const missing = definition.required.filter(key => config[key] === undefined);
  if (missing.length) throw new HttpError(400, `Control config is missing required sections: ${missing.join(', ')}`, 'incomplete_control_config');
  if (JSON.stringify(config).length > 1024 * 1024) throw new HttpError(413, 'Control config exceeds the 1 MB limit', 'control_config_too_large');
  return config;
}

export function controlTypes() { return Object.entries(CONTROL_TYPES).map(([key, definition]) => ({key,...definition})); }

function scopeMatch(context) {
  return {scopeKeys:[
    ['platform','platform'],
    ['tenant',context.tenantId],
    ['universe',context.universeId],
    ['region',context.region],
    ['country',context.countryCode],
    ['channel',context.channel],
    ['environment',context.environment || process.env.NODE_ENV || 'development']
  ]};
}

export async function resolveControl(context, type, key) {
  if (!CONTROL_TYPES[type]) throw new HttpError(404, `Control type was not found: ${type}`, 'control_type_not_found');
  const {scopeKeys} = scopeMatch(context);
  const values = [context.tenantId, context.universeId, type, key];
  const clauses = scopeKeys.map(([scopeType, scopeKey], index) => { values.push(scopeType, scopeKey); return `(scope_type = $${values.length - 1} and scope_key = $${values.length})`; });
  const result = await query(`select id,control_type as "controlType",control_key as "controlKey",universe_id as "universeId",scope_type as "scopeType",scope_key as "scopeKey",region_key as "regionKey",environment,status,rollout_percentage as "rolloutPercentage",config,secret_ref as "secretRef",version,effective_from as "effectiveFrom",effective_until as "effectiveUntil" from platform_controls where tenant_id = $1 and universe_id in ($2,'*') and control_type = $3 and control_key = $4 and status = 'active' and effective_from <= now() and (effective_until is null or effective_until > now()) and (${clauses.join(' or ')}) order by case when universe_id = $2 then 0 else 1 end, case scope_type ${scopeKeys.map(([scopeType], index) => `when $${5 + index * 2} then ${SCOPE_RANK[scopeType]}`).join(' ')} else 99 end, version desc limit 1`, values);
  if (!result.rowCount) throw new HttpError(404, `Control is not configured: ${type}/${key}`, 'control_not_configured');
  return result.rows[0];
}

export function controlRevision(config) { return crypto.createHash('sha256').update(JSON.stringify(config)).digest('hex'); }
