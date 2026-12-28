# Configurable platform control plane

Every major platform domain is represented as a versioned, scoped control:

```text
/api/admin/control-plane/:controlType/:controlKey
```

Controls may be scoped to `platform`, `tenant`, `universe`, `region`,
`country`, `channel`, or `environment`. The runtime resolver selects the most
specific active effective-dated control:

```text
/api/runtime-controls/:controlType/:controlKey
```

Supported control domains are declared in `platform-config.json` under
`controlPlaneDomains`. New domains can be added there with their supported
capabilities; no route or table migration is required. The API validates JSON
objects, rejects embedded credentials, versions every update, stores a hashed
revision, and writes an audit event.

## Domain coverage

| Control | Configuration sections |
| --- | --- |
| `global_infrastructure` | regions, database, replicas, cache, CDN, object storage, event stream, autoscaling, service discovery, failover, RPO/RTO |
| `fulfillment_network` | warehouses, pick/pack/sort, robotics, carriers, labels, routing, last mile, pickup, same day |
| `ml_platform` | behavioral pipeline, feature store, model registry, training, ranking, fraud, forecasting, evaluation, retraining |
| `search_platform` | cluster, analyzers, synonyms, typo/language handling, semantic search, ranking, facets, autocomplete, experiments, quality analytics |
| `marketplace_operations` | KYC/KYB, seller performance, moderation, brand protection, tax, payouts |
| `financial_platform` | settlement, currencies, disputes, tax documents, invoices, financing, wallet, gift cards, memberships, reconciliation |
| `customer_ecosystem` | mobile, push/SMS/email/messaging, contact center, procurement, accessibility, localization |
| `security_compliance` | PCI, SOC, ISO, privacy, KMS/HSM, SIEM, PAM, incident response, penetration testing, retention/legal hold |
| `reliability` | tracing, logging, SLOs, error budgets, chaos, queue lag, progressive delivery, rollback, restore verification |
| `scale_validation` | datasets, concurrency, soak, failure injection, objectives, capacity history |
| `integration_contract` | live providers, sandbox, certification, contract tests, credential references, support agreements |

## Operational evidence

Use `/api/admin/operations` to register and update failover, restore, backup,
chaos, load, soak, model training/evaluation, search experiments, deployments,
provider certification, reconciliation, and security scans. This turns
deployment-specific execution into auditable platform evidence without putting
cloud credentials or vendor secrets into application configuration.
