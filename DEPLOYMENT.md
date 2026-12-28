# Production deployment

## Runtime contract

The API requires a configured storage adapter and, for durable workflow dispatch, Temporal. The API serves the built storefront from `dist/` when `NODE_ENV=production`. PostgreSQL is the reference storage adapter; another adapter may be supplied through `STORAGE_ADAPTER_MODULE`. Production must not rely on the test adapters seeded for local development.

The default API port is `8899`, and the Admin Portal is available at `/admin` on that same service.

Required production environment:

```bash
NODE_ENV=production
STORAGE_ADAPTER=postgres
DATABASE_URL=postgres://... # required by the PostgreSQL adapter
DATABASE_SSL=true # adapter-specific
# document, keyvalue, graph, search, and vector adapters use STORAGE_FILE_PATH instead.
JWT_SECRET=<random secret of at least 32 characters>
CORS_ORIGIN=https://store.example.com
METRICS_TOKEN=<random secret of at least 32 characters>
```

Optional runtime settings are documented in `.env.example`.

The platform exposes Prometheus-compatible metrics at `/api/metrics`; production requires a `METRICS_TOKEN` of at least 32 characters. Requests use a PostgreSQL-backed distributed rate limiter, with an in-process fallback only while storage is unavailable. Provider webhooks are accepted at `/api/webhooks/:serviceType/:connectorKey`, require HMAC signatures by default, and are deduplicated by event ID before entering the durable event/outbox pipeline.

Catalog search is available at `/api/catalog/search?q=...` and uses a portal-configured search connector when available, with the PostgreSQL full-text/local catalog fallback otherwise. Recommendations use the same pattern at `/api/recommendations`. Authenticated clients can publish product and business telemetry through `/api/analytics/events`; these events are persisted and dispatched through the platform event/outbox pipeline.

Operational commerce controls include payment refunds (`POST /api/payments/intents/:id/refund`), inventory reservation release on cancellation, fulfillment reservation finalization, provider webhook state projection for payments and shipments, seller settlement and payout APIs, fraud-review queues, and privacy access/erasure request workflows. HTTP/JSON providers use bounded timeouts, retries, exponential backoff, and per-connector circuit breakers; tune these with `PROVIDER_TIMEOUT_MS`, `PROVIDER_RETRIES`, `PROVIDER_FAILURE_THRESHOLD`, and `PROVIDER_CIRCUIT_RESET_MS`.

The control plane supports health-aware data-plane candidates (`/api/admin/topology/candidates`), fulfillment nodes and node inventory (`/api/admin/fulfillment/nodes`), configurable advertising campaigns and event attribution (`/api/admin/ads/campaigns`, `/api/ads/events`), compliance controls, backup verification records, integration health checks, and aggregated analytics. Runtime clients can use `sdk/mobile-client.mjs` from React Native, Expo, Capacitor, or another mobile shell with secure injected token storage.

Promotions and coupons are managed through `/api/admin/promotions`; checkout accepts `couponCode` and records atomic redemptions. Notifications, disputes, seller order views, and refresh-token logout are available through their authenticated API routes. The versioned API contract is `openapi.yaml`; operational procedures are documented in `OPERATIONS_RUNBOOK.md`.

The complete configuration-level domain registry is documented in `PLATFORM_CONTROL_PLANE.md`. Use the versioned control-plane APIs for infrastructure, fulfillment, ML, search, marketplace, finance, customer, security, reliability, scale, and integration settings. Cloud credentials and provider secrets must remain in the encrypted secret mechanism or deployment secret manager; control JSON accepts references, never plaintext secrets.

## Build and migrate

```bash
npm ci
npm run build
npm run db:migrate
npm start
```

Run `npm run db:seed` only for a new non-production environment. Production tenants, modules, product types, policies, connectors, and experience configuration must be registered through controlled migration or admin capability-bundle operations.

## Container deployment

```bash
docker build -t marketly-platform:latest .
docker run --env-file .env -p 8899:8899 marketly-platform:latest
```

Run migrations as a release job using the same image before switching application traffic:

```bash
docker run --rm --env-file .env marketly-platform:latest npm run db:migrate
```

Run the outbox worker as a separate horizontally scalable process only after `TEMPORAL_ADDRESS` and registered workflow workers are available:

```bash
docker run --rm --env-file .env marketly-platform:latest npm run worker:outbox
```

## Provider onboarding from Admin Portal

1. Migrate the database and start the API.
2. Open `http://localhost:8899/admin`.
3. Sign in with a tenant admin or owner account.
4. Choose a service type, enter the provider base URL, API key, supported context, and operation mapping JSON.
5. Save and activate the provider, then use **Test saved provider**.

The API key is encrypted with `PROVIDER_ENCRYPTION_KEY` before it is stored in `provider_secrets`. The key is never returned to the portal or included in connector configuration responses. Runtime requests select the active connector by context and execute the configured adapter operation.

## Health checks

- `GET /api/live` checks process liveness without touching dependencies.
- `GET /api/ready` checks the configured storage adapter readiness.
- `GET /api/health` checks the configured storage adapter and returns service metadata.

Traffic should be sent only to instances passing `/api/ready`. Shutdown uses connection draining before closing the storage adapter.

## Portal-defined resources

Administrators use `/admin/` to create portable resources with arbitrary typed columns. The API exposes the resource lifecycle under `/api/admin/storage/resources`; adapters materialize those definitions as relational records, documents, key/value entries, graph vertices, or indexed records according to their model. Resource data is validated against the saved schema and uses optimistic versioning.

## Release gates

```bash
npm run check:server
npm run test:kernel
npm run build
npm run test:e2e
npm run test:load
```

The E2E suite must run against a migrated, seeded disposable database in CI. Production deploys must also validate backups, restore procedures, secret rotation, connector health, outbox lag, database pool saturation, error rate, latency, and tenant-isolation probes.

`test:load` is a bounded smoke/load check. Configure `LOAD_BASE_URL`, `LOAD_REQUESTS`, and `LOAD_CONCURRENCY`; use a dedicated disposable environment for larger capacity tests.
