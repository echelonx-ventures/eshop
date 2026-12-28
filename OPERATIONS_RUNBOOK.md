# Marketly operations runbook

## Release and rollback

1. Build the immutable image with `npm ci && npm run build`.
2. Run `npm run db:migrate` as a release job.
3. Check `/api/live`, `/api/ready`, and `/api/health/slo` before shifting traffic.
4. Run `npm run test:load` against the candidate service.
5. Shift traffic gradually and monitor error rate, p95 latency, outbox lag, pool saturation, provider health, and inventory reconciliation.
6. Roll back the image when the release exceeds the configured SLO; database changes are additive and must remain backward compatible.

## Regional failover

Register multiple data-plane candidates for each tenant shard through
`/api/admin/topology/candidates/:regionKey`. Health probes update the candidate
score through `/api/admin/topology/candidates/:id/health`. Traffic selection
requires the candidate health score to meet `minimumHealth`, then chooses
effective date, priority, weight, and health. Keep at least one tested recovery
candidate in a separate region.

## Backups and restore

Record every snapshot, logical export, object backup, and configuration export
with `POST /api/admin/backups`. Verify the artifact with
`POST /api/admin/backups/:id/verify`. A verified record is evidence only; the
deployment must also execute a restore into an isolated database and run the
E2E suite before declaring the recovery point usable.

## Provider incidents

Use `/api/admin/integrations/:serviceType/:key/health` to record a connector
probe. HTTP/JSON connectors use bounded timeout, retry, backoff, and circuit
breaker policies. Disable a failing connector, activate a configured regional
fallback, and replay durable webhook/outbox events after recovery.

## Marketplace controls

Review `/api/admin/fraud-reviews`, `/api/admin/disputes`, seller settlement
balances, payout queues, and notification failures. Never mark a payout paid
until the external provider reference is recorded and reconciled.

## Security and compliance

Review audit events, privacy requests, compliance controls, secret rotation, and
backup verification on a scheduled cadence. Erasure requests must be completed
only after legal-hold and financial-retention checks are satisfied by the
deployment's compliance process.
