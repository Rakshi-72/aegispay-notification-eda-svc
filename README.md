# aegispay-notification-eda-svc

Pure **Event-Driven Architecture (`eda`)** microservice for signed outbound merchant webhooks.

- **Zero inbound business HTTP endpoints** (only `/q/health` probes), enforced by ArchUnit (`edaServiceMustNotExposeHttpEndpoints`).
- **Topics consumed:** `aegis.payment.events.v1`, `aegis.ledger.events.v1`, `aegis.webhook.retry.{1m,10m,1h}.v1`, `aegis.webhook.replay.cmd.v1`
- **Topics produced:** `aegis.webhook.retry.{1m,10m,1h}.v1`, `aegis.webhook.dlq.v1`
- **Security:** `SsrfGuard`, dual-secret HMAC-SHA256 (`X-AegisPay-Signature`), optional outbound mTLS via Quarkus TLS Registry (`%mtls`).
