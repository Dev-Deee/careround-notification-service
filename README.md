# careround-notification-service

Kafka consumer that turns CareRound events into notifications. HTTP 8087 (actuator and swagger only), DB `careround_notification_db`.

| Topic | Sends |
|---|---|
| `user.registered` / `user.verification_resent` | Activation email. The link is fetched from auth-service over gRPC; tokens never travel through Kafka. |
| `PATIENT_EMERGENCY_DECLARED` / `PATIENT_REVIEW_COMPLETED` | SMS to the patient's first next-of-kin who verified their phone and has not revoked, in their language (`notification_templates`, else English), with no clinical detail. If there is none, a FAILED notification records why. |
| `NOK_VERIFICATION_REQUESTED` | (patient-service) SMS with a one-time code. The event holds ids only; the code is fetched over gRPC and never logged, whatever `log-delivery-payload` says. |
| `PATIENT_EMERGENCY_DECLARED` | Also saves an `Alert` and publishes `ALERT_RAISED` to Redis for realtime-service (below). |
| `PATIENT_EMERGENCY_RESOLVED` | No SMS: publishes `ALERT_RESOLVED` to Redis and stops the emergency alert's escalation. |
| `MEDICATION_OVERDUE` | Two **targeted** CRITICAL alerts (must be acknowledged): the prescriber, and the ward's active charge nurse. No SMS/email. |
| `MEDICATION_NOT_GIVEN` | One HIGH **targeted** alert to the doctor who ordered it: refused, or stopped by someone else. In the app only; it does not climb. |
| `TASK_OVERDUE` | One HIGH **ward** alert (must be acknowledged). No SMS/email. |
| `MEDICATION_ADMINISTERED` | One **targeted** INFO alert to the prescriber (`requiresAck=false`), and stops the escalation of the task's overdue alerts. No SMS/email. |
| `TASK_COMPLETED` | (care-task: a task that had gone OVERDUE completed) Stops the escalation of its `TASK_OVERDUE` alert. No alert, no SMS/email. |
| `TASK_CANCELLED` | (care-task: a task that had gone OVERDUE cancelled or retracted) Stops the escalation of every alert about the task and resolves them. No alert, no SMS/email. |

Every notification is recorded in `sent_notifications`, keyed by the Kafka record key (the producer's outbox idempotency key). A redelivered or replayed event is therefore skipped ("already sent") rather than sent twice. Notifications that could not be sent are recorded with status `FAILED`.

## Alerts and Redis

On `PATIENT_EMERGENCY_DECLARED` an `Alert` is saved with `sourceEventId` = the
Kafka record key, and `ALERT_RAISED` is published to the Redis channel `app.alerts.redis-channel` (default
`careround.alerts`) after the transaction commits. realtime-service pushes it to `/topic/wards/{wardId}`.

- `wardId` comes from the event; if it is null, patient-service `PatientExists` (`ward_id`) is asked. If it is still
  unknown the alert has `wardUnresolved=true`, `wardId` null, and realtime routes it to `/topic/admin/alerts`.
- A redelivered or replayed event finds its `sourceEventId` and creates/publishes nothing.
- The ward's alert is raised by a listener alone in its group (`notification-service-emergency-group`, 10 s session), so
  no other listener can hold it up while Kafka rebalances. At its first start the group reads the topic from the
  beginning: events that already have an alert are skipped, but an old emergency that never got one is raised as new, and
  old unusable events are reported again. **Before the first start, copy the offsets** of `notification-service-group` on
  `PATIENT_EMERGENCY_DECLARED` to this group (and to `notification-service-family-group`), with the service stopped.
- The next-of-kin SMS is sent by a second listener in its own group (`notification-service-family-group`), so a slow or
  failing SMS delays no alert. Both listeners' failures are handled as described below, each for its own group.
- Redis is fire-and-forget (500 ms timeouts). A failed publish is logged at ERROR and never fails the listener; the Alert
  row stays and clients recover it from the replay endpoint.

### Targeted alerts (Phase 10a)

`Alert` adds `targetUserId` (null = ward alert), `severity` (`CRITICAL | HIGH | INFO`), `requiresAck`,
`taskPublicId` and `acknowledgedAsAdmin`. All are nullable; rows from before read as `CRITICAL`, `requiresAck=true`
(they are all emergencies). A targeted alert is pushed only to `/topic/users/{targetUserId}`, never to the ward topic.

| Event | Alerts (`sourceEventId`) | Severity / ack |
|---|---|---|
| `MEDICATION_OVERDUE` | `<key>:doctor` → `prescribedBy`; `<key>:charge` → the ward's active charge nurse (ward-service `GetActiveChargeNurse`, 5 s deadline) | CRITICAL, requiresAck |
| `TASK_OVERDUE` | `<key>`, ward alert | HIGH, requiresAck |
| `MEDICATION_ADMINISTERED` | `<key>` → `prescribedBy` | INFO, no ack needed |

- One alert per recipient, each keyed `<record key>:<recipient>`, so the unique `sourceEventId` keeps redelivery
  idempotent without new constraints.
- Missing `wardId` → `PatientExists` fallback as above. If the ward is still unknown, or ward-service fails, or nobody
  holds charge, the charge-nurse alert is skipped with a WARN and the prescriber's alert is still raised; the listener
  never fails on these lookups. A targeted alert is not `wardUnresolved` (it still reaches its recipient); a
  `TASK_OVERDUE` without a ward is, and goes to admins.

**Enum CHECK constraints.** The schema has a `CHECK (col IN (...))` for every enum column: a new enum value needs a migration that widens it. At startup `EnumCheckConstraintVerifier` compares `alerts_type_check`, `alerts_escalation_state_check`
and `alerts_severity_check` with the enums and logs **ERROR** with the exact SQL if a value is missing (startup is
not blocked). Databases created before Phase 10a need, once:

```sql
ALTER TABLE alerts DROP CONSTRAINT IF EXISTS alerts_type_check, ADD CONSTRAINT alerts_type_check CHECK (type IN ('PATIENT_EMERGENCY_DECLARED', 'MEDICATION_OVERDUE', 'ACUITY_ESCALATION', 'STAFF_REACHABILITY_NUDGE', 'TASK_OVERDUE', 'MEDICATION_ADMINISTERED', 'MEDICATION_NOT_GIVEN')), DROP CONSTRAINT IF EXISTS alerts_severity_check, ADD CONSTRAINT alerts_severity_check CHECK (severity IN ('CRITICAL', 'HIGH', 'INFO'));
```

Message (`schemaVersion: 1`, additive only, ids only):

```json
{ "schemaVersion": 1, "kind": "ALERT_RAISED | ALERT_RESOLVED | ALERT_ACKNOWLEDGED | ALERT_ESCALATED",
  "alertId": "<Alert.publicId; null for the ward-wide ALERT_RESOLVED of an emergency>", "eventId": "<Kafka record key>",
  "type": "PATIENT_EMERGENCY_DECLARED", "wardId": "<ward publicId or null>", "patientId": "<patient publicId>",
  "occurredAt": "<ISO-8601>", "acknowledgedBy": "<userId or null>",
  "targetUserId": "<userId or null>", "severity": "CRITICAL | HIGH | INFO", "requiresAck": true,
  "taskPublicId": "<care task publicId or null>", "escalationLevel": 0,
  "escalatedAlertId": "<alertId of the ALERT_ESCALATED this closes for the admins, or null>" }
```

A resolved emergency publishes the ward-wide `ALERT_RESOLVED` as before (`alertId` null, `eventId`
`emergency-resolved-…`) **and** one per stored alert (`alertId` set, `eventId` = its `sourceEventId`).

`ALERT_ESCALATED` is for admins only and needs a realtime-service that knows it: an older one would route it by
`wardId` to the ward topic, so deploy realtime-service first. For a manual TASK/ROUND escalation `alertId` and
`patientId` are null and `type` is `TASK` / `ROUND`.

## Alert REST (replay and acknowledge)

JWT as in the other services. Responses carry ids and state only (`publicId, type, wardId, patientId, createdAt,
acknowledgedBy, acknowledgedAt, escalationState, targetUserId, severity, requiresAck, taskPublicId,
acknowledgedAsAdmin, escalationLevel, resolvedAt`).

| Endpoint | Who | |
|---|---|---|
| `GET /api/v1/wards/{wardId}/alerts?since=<ISO-8601>&unacknowledgedOnly=<bool>` | DOCTOR/NURSE of that ward (token `assignedWardId`), ADMIN any ward | **ward alerts only** (`targetUserId` null), newest first, max 200, default last 24 h. How a tablet recovers alerts it missed (Redis keeps nothing) |
| the two lists here with `?openOnly=true` | as each | every alert that still waits for an answer (not acknowledged, not resolved, `requiresAck`), **however old**, most serious first, max 200; the other parameters are ignored. A tablet reads this next to the list of the day, so that nothing unanswered goes silent |
| `GET /api/v1/alerts/mine?since=&unacknowledgedOnly=` | any DOCTOR/NURSE/ADMIN | the caller's own targeted alerts, same window and cap. How a doctor who was offline recovers a medication alert |
| `GET /api/v1/alerts/emergency/{episodeId}` | whoever declared it (any ward), DOCTOR/NURSE of its ward, ADMIN | `{raised, alertId, raisedAt, wardKnown, acknowledgedBy/At, adminAnsweredBy/At, chargeNurseAlertedAt, administratorsAlertedAt, resolvedAt}`; `raised: false` while there is no alert |
| `GET /api/v1/alerts/unresolved-ward` | ADMIN | alerts with `wardUnresolved=true`, not acknowledged |
| `POST /api/v1/alerts/{publicId}/acknowledge` | ward alert: DOCTOR/NURSE of the alert's ward, ADMIN (only ADMIN when it has no ward). Targeted alert: only its target, or ADMIN (stored as `acknowledgedAsAdmin=true`, logged `AUDIT admin …`); anyone else 403. `requiresAck=false` alerts can be acknowledged too (dismiss) | first ack records who/when, `escalationState=ACKNOWLEDGE`, publishes `ALERT_ACKNOWLEDGED`, for the alert and for its level-1 copy / original; a repeat returns the original ack and publishes nothing. Unknown → 404 |

## Escalation ladder (FR-7.3)

An alert with `requiresAck=true` that nobody acknowledges climbs. The ladder belongs to the **source event** (the
`sourceEventId` without `:doctor` / `:charge` / `:escalation-1`): a medication overdue alerts two people but climbs
once, makes one copy and one `Escalation`, and stops for both.

| Level | When | What |
|---|---|---|
| 0 | raised | the original delivery |
| 1 | `app.escalation.level1-seconds` (90) | a targeted CRITICAL copy to the ward's active charge nurse: `sourceEventId` `<original>:escalation-1`, `escalatedFrom` = the original, `ALERT_RAISED` with `escalationLevel: 1` |
| 2 | a further `app.escalation.level2-seconds` (90) | an OPEN `Escalation` (automatic) and `ALERT_ESCALATED` to the admin topic (`eventId` `<source event>:escalation-2`). One per source event; `targetId` is the prescriber's alert if there are two |

- **Level 1 is skipped** (level 2 happens when level 1 was due) if the charge nurse is already a recipient (their own
  alert, or the `:charge` sibling of a medication-overdue `:doctor` alert), nobody holds charge, the ward is unknown,
  or ward-service does not answer. The last three log WARN.
- **Acknowledging any alert of the event stops its ladder** and resolves the OPEN automatic escalation (`resolvedBy` =
  who acknowledged, `resolvedAutomatically=true`). Manual escalations stay open.
- **An administrator's answer to an emergency is not the ward's.** It sets `adminAnsweredBy/At` ("An administrator is phoning the ward"),
  stops the climb and closes the escalation, and sends `ALERT_ADMIN_ANSWERED` (to the ward, the charge nurse's copy, and with
  `escalatedAlertId` the admins). `acknowledgedAt` stays null and the ward goes on ringing until a doctor or nurse there answers. Only
  an emergency without a known ward is acknowledged by an admin, since no ward sees it.
- **Charge changes hands:** every 15 s (`app.escalation.charge-handover-ms`) unanswered alerts of a ward's charge nurse go to whoever
  holds charge now: `ALERT_REASSIGNED` to the old holder, `ALERT_RAISED` to the new one.
- **An original and its level-1 copy acknowledge each other**: same actor and time on both, one `ALERT_ACKNOWLEDGED`
  each, and neither overwrites an earlier acknowledgement. The other recipient's alert is **not** marked.
- **Handled events stop it too**, at any level: `PATIENT_EMERGENCY_RESOLVED` (matched by episode id in the record key),
  `MEDICATION_ADMINISTERED` (alerts with that `taskPublicId` that need an ack), `TASK_COMPLETED` (its `TASK_OVERDUE`
  alert). The automatic escalation is resolved with the reason as its note, and `ALERT_RESOLVED` is published once per
  alert (originals and copy) with its `alertId`, to that alert's own channel. Handled is not acknowledged: the alerts stay
  unacknowledged and can still be acknowledged.
- The first stop is recorded: `escalationStoppedAt`, `escalationStoppedBy`, `escalationStopReason` (`ACKNOWLEDGED`,
  `EMERGENCY_RESOLVED`, `MEDICATION_ADMINISTERED`, `TASK_COMPLETED`, `TASK_CANCELLED`,
  `PATIENT_DISCHARGED`).
- **Order of arrival.** The overdue and handled events are on different topics, so a handled event can be consumed
  first. It is recorded in `handled_events` before alerts are looked up, and raising an alert checks that table after
  its commit, so the alert is resolved either way. One row per handled emergency, administered medication and late
  completed task; rows older than `app.escalation.handled-events-retention-days` (7, PRD 8.6) are purged hourly.
- Copies never climb a ladder of their own. `requiresAck=false` alerts never escalate.
- `escalationState`: `PENDING`, `ESCALATED` from level 1, `ACKNOWLEDGE` once acknowledged.
- **Timer.** Redis ZSET `careround:alert-escalations` (score = due epoch-ms), written after commit on a background
  thread, so raising an alert never waits on Redis. Polled every `app.escalation.poll-ms` (2000); `ZREM` is the claim
  and the row lock plus a re-check of `nextEscalationAt` make each step happen once. A failed step is retried after 30 s.
- **Reconciliation** at startup and every `app.escalation.reconcile-ms` (300000) rebuilds the ZSET from Postgres and
  runs overdue steps directly (works with Redis down). While Redis is unreachable the
  poll finds due steps in Postgres instead, at most every `app.escalation.fallback-poll-ms` (10000), and re-queues every
  open ladder when Redis is back. Both jobs have their own two-thread scheduler.
- **Backfill guard.** Alerts older than `app.escalation.backfill-max-age-minutes` (60) are not escalated; the count is
  logged at INFO. It applies only to alerts that never escalated: a ladder already at level 1 is always finished, however
  long the service was down.
- All times come from an injected `Clock`.
- Cancelling an overdue task does **not** stop the ladder (no event says so).

### Discharge stops the overdue ladders (Phase 10c)

`PATIENT_DISCHARGED` (patient-service) stops the patient's unresolved `TASK_OVERDUE` and `MEDICATION_OVERDUE` alerts at any
level, whenever they were raised, because the discharge cancels the tasks themselves: the ladder stops with reason
`PATIENT_DISCHARGED`, open automatic escalations are resolved ("Patient discharged"), and `ALERT_RESOLVED` is announced once
per alert. It uses the same `handled_events` row as the other stop events, key `patient-discharged:{patientPublicId}`, so an
overdue alert raised after the discharge is resolved on raise.

An emergency alert is never stopped by a discharge. The gate refuses to discharge a patient with an active emergency, but one
declared while the discharge is being committed gets past it: its alert keeps climbing until the emergency is resolved or the
alert is acknowledged. No next-of-kin message is sent for a discharge (needs the consent work).

## Escalations REST (FR-8.5, FR-12.2)

| Endpoint | Who | |
|---|---|---|
| `POST /api/v1/escalations` `{targetType: ALERT\|TASK\|ROUND, targetId, reason}` | the ward's active charge nurse, ADMIN | 201, OPEN, `ALERT_ESCALATED` to the admin topic. ALERT must exist (404) and its ward is the ward checked. **TASK and ROUND ids are stored unchecked**: from a nurse with their assigned ward, from an admin with the ward of the task or round (none, and a WARN, if it cannot be found). `reason` required, max 1000; never logged or published |
| `GET /api/v1/escalations?status&wardId&page&size` | ADMIN all; active charge nurse: those they raised, and those of their ward's alerts | newest first, `{items,page,size,total}`, `size` 20 (max 100). `alertType` says what an ALERT is about |
| `PUT /api/v1/escalations/{publicId}/resolve` `{resolutionNote?}` | ADMIN | idempotent: a repeat returns the first resolution. Publishes nothing |

Anyone else 403; ward-service unreachable 503 for nurses. `raisedBy` null = automatic (stored as the nil UUID because
the column is NOT NULL). Creates, steps and resolves log an `AUDIT` line with ids only.

## Logging

Recipients are masked in every log line (`0806***0001`, `a***@host.com`). The console delivery line (standing in for
the SMS/email provider) is `NOTIFICATION [<channel> -> <masked>] key=<idempotency key>: <body>`; the body (it holds
the activation link developers copy) is logged only while `app.notification.log-delivery-payload=true` (the dev
default). **Set it to `false` in production**: the line then carries only channel, masked recipient and key. Tokens
are never logged at WARN/ERROR.

## Failed events and the `-dlt` topics

When a listener fails, the record is retried 4 times (1 s, 2 s, 4 s, 8 s) and then published to `<topic>-dlt`, for example `PATIENT_EMERGENCY_DECLARED-dlt`. Unparseable JSON and events without an id go there straight away, without retries. Exception: `PATIENT_EMERGENCY_DECLARED` and `PATIENT_EMERGENCY_RESOLVED` are retried, 2 s apart, for as long as the database fails (an attempt may itself wait 30 s for a connection). A failure that is not the database's (an unusable event, a programming error) still stops after the four retries. Family messages and emergency events are first recorded for the admins (see *Admin: delivery log*). **Nothing consumes the `-dlt` topics.** A family message is resent through the admin endpoint; replaying its dead letter does nothing. Reprocessing is manual, and replaying is safe: a record that has been sent since is skipped.

**1. See what is there (key | value):**

```bash
docker exec careround-kafka /opt/kafka/bin/kafka-console-consumer.sh --bootstrap-server localhost:9092 --topic PATIENT_EMERGENCY_DECLARED-dlt --from-beginning --timeout-ms 5000 --formatter-property print.key=true --formatter-property key.separator='|'
```

**2. See why each one failed** (the headers also hold binary values, hence `strings`):

```bash
docker exec careround-kafka /opt/kafka/bin/kafka-console-consumer.sh --bootstrap-server localhost:9092 --topic PATIENT_EMERGENCY_DECLARED-dlt --from-beginning --timeout-ms 5000 --formatter-property print.headers=true --formatter-property print.value=false | strings | grep -oE 'kafka_dlt-exception-cause-fqcn:[^,]+'
```

- For a failed family message the exception is `FamilyMessageException`, with the real cause in its message. Resend it through the admin endpoint, which checks that the emergency is still going on.
- A transient cause such as `io.grpc.StatusRuntimeException` (patient or auth service down) can be replayed once the dependency is back.
- A poison message (`JsonParseException`, `IllegalArgumentException`) fails again until the producer data is fixed. Don't replay it.

**3. Replay** the records you want onto the **original** topic, with the same key. Keep only the wanted lines from step 1, in a file such as `replay.txt`:

```bash
docker exec -i careround-kafka /opt/kafka/bin/kafka-console-producer.sh --bootstrap-server localhost:9092 --topic PATIENT_EMERGENCY_DECLARED --reader-property parse.key=true --reader-property key.separator='|' < replay.txt
```

Then confirm in the console (`NOTIFICATION [...]` or `already sent`) and in the DB:

```bash
docker exec -it careround-postgres psql -U postgres -d careround_notification_db -c "SELECT idempotency_key, channel, status, sent_at FROM sent_notifications ORDER BY sent_at DESC LIMIT 5;"
```

The `-dlt` topics keep records for Kafka's retention period (7 days by default), so reprocess within that window.

## Not used yet

`NotificationTemplate` (and its repository) is scaffolding for templates and language preference. It is not dead code to delete.

## Postman

See `postman/` (on the `docs/postman-notification` branch until merged).

## Admin: delivery log

`GET /api/v1/admin/notifications?status&channel&page&size` and `GET /api/v1/admin/notifications/failed?channel&page&size`
(= `status=FAILED`) — any ADMIN; routed by the gateway. Newest `sentAt` first; `page` 0-based, `size` 20 (max 100);
`{items, page, size, total}`. Items: `id`, `idempotencyKey`, `eventType`, `channel`, `status`, `recipientMasked`
(`0806***0001`, `a***@host.com`), `failureReason`, `sentAt`. Message bodies are never stored, so never returned.
`failureReason` is recorded for failures from this version on (older FAILED rows have null).

`PATIENT_REVIEW_COMPLETED` is read with the new `roundPublicId`; its `roundId` (round internal id) is
**deprecated**.

Items also carry `patientId`, `resentAt` and `resentBy`; `failureReason` stays after a resend.

**Every family message that is given up on, for any reason, is saved as FAILED with its cause.** While the database is away the
event is tried again until that record can be saved.
An emergency message goes out only while round-service itself shows the emergency as active; it is asked every time, so no clock
decides. Otherwise the message is saved as FAILED. If round-service cannot be asked, it is tried again (about 15 s, plus waiting
for answers) and then saved as FAILED, and an admin can resend it. The ward's alert never waits for any of this.

**Deployment order (11a): patient-service on every instance, then round-service, then this service.** A patient-service from
before 11a does not say whether a contact is verified; such answers are treated as not verified, so nothing is sent.

`POST /api/v1/admin/notifications/{id}/resend` (any ADMIN) sends a FAILED family message now, to the contact who is verified
now → 204. It is refused with 409 and a `code`: `EMERGENCY_OVER` (round-service is asked just before sending),
`EMERGENCY_UNKNOWN`, `NO_VERIFIED_CONTACT`, `ALREADY_SENT`, `NOT_RESENDABLE` (codes and activation links are requested anew; rows
from before this version name no patient). 503 when round-service or patient-service cannot be asked: nothing is sent.

`GET /api/v1/admin/notifications/failed-alerts?page&size` lists emergency, `MEDICATION_OVERDUE` and `TASK_OVERDUE` events that ended in the
dead letters, so that no ward alert was raised (or, for `PATIENT_EMERGENCY_RESOLVED`, taken off): `id`, `eventId`, `eventType`, `patientId`, `wardId`, `cause`,
`failedAt`, `alertRaisedSince`. Each is also logged at ERROR, and all but a lost end are pushed to `/topic/admin/alerts` as
`ALERT_ESCALATED` with a null `alertId` (there is no alert to acknowledge: **contact the ward**).

## Errors

Every error uses the body `{"status", "error", "message", "timestamp"}`.

- A path no endpoint maps (e.g. a collection root with a trailing slash, or a wrong sub-path) → **404**
  `No endpoint <METHOD> <path>`. A wrong HTTP method on a mapped path → 405, unsupported content type → 415,
  malformed JSON → 400.
- Anything unexpected → 500 with a generic message; the exception is logged at ERROR with its stack trace.

## Environment variables

Copy `.env.example` to `.env` (gitignored) and fill in real values. `main()` loads `.env` into system properties;
plain environment variables work too.

| Variable | Purpose |
|---|---|
| `DB_USERNAME` | Postgres user (infra of careround-api-gateway: careround-postgres) |
| `DB_PASSWORD` | Postgres password |
| `JWT_PUBLIC_KEY` | RSA public key used to verify access tokens; same value in every service. PEM on one line, `|` for newlines |
| `NOTIFICATION_GRPC_KEY` | Proves that notification-service is calling (activation links, one-time codes, family contacts). Random, 32+ characters, the same in auth-, patient- and notification-service; the service does not start without it |
| `KAFKA_BOOTSTRAP_SERVERS` | Kafka (infra of careround-api-gateway: careround-kafka) |

## Run

Needs the infrastructure of careround-api-gateway (`infra/bootstrap.sh`: Postgres, Kafka, Redis) and a `.env`.

```bash
./mvnw clean package -DskipTests && java -XX:+ExitOnOutOfMemoryError -jar target/careround-notification-service-0.0.1-SNAPSHOT.jar
```

The whole system in containers: `careround-api-gateway/infra/up.sh`. After an `OutOfMemoryError` the service exits; its container is then started again.

**Database schema.** Flyway owns it (`src/main/resources/db/migration`); Hibernate only checks that it fits and the service does not start if it does not.
Change it with a new `V<n>__<what>.sql`, never by editing one that has run. A database from before Flyway is taken over as version 1 at the first start. Missing columns are no longer added by themselves: first run the last
version without Flyway once (`git log` before phase 12), with the manual SQL this README names, then this one.
If the service runs as a user who may not alter tables, set `DB_MIGRATION_USERNAME` and `DB_MIGRATION_PASSWORD` to the owner. Before the first start on an
empty database the owner has to run `ALTER DEFAULT PRIVILEGES GRANT SELECT, INSERT, UPDATE, DELETE ON TABLES TO <service user>`.


Clients reach the REST API through the gateway on `http://localhost:8080`; the service port also works directly.
