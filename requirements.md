# IIRP — Requirements

> This file defines what the system does, the acceptance criteria for each capability,
> the SLOs that govern reliability targets, and the constraints every implementation decision
> must respect. Use this file to validate whether generated code is solving the right problem.

---

## 0. Project Context

**What is IIRP?**
The Intelligent Incident Response Platform automates the most expensive phase of SRE work: the time between an alert firing and an engineer knowing what to do about it. It ingests monitoring signals, correlates them into incidents, generates AI-powered triage reports from operational runbooks, and orchestrates approved remediation actions — with a complete, immutable audit trail.

**Who uses it?**
- **On-call engineers**: receive triage reports instead of raw alert dumps. Approve or reject remediation actions.
- **SRE leads**: review error budget burn rates, SLO dashboards, incident trends.
- **Engineering managers**: read AI-generated postmortem drafts. Track MTTR improvement over time.

**What it is NOT:**
- Not a monitoring system. It consumes alerts; it does not generate them.
- Not a deployment tool. It recommends and executes operational actions; it does not manage releases.
- Not a ticketing system. It integrates with them but does not replace them.

---

## 1. Functional Requirements

### FR-01: Alert Ingestion
**What:** The system must accept raw alerts from multiple monitoring sources via Kafka topic `iirp.alerts.raw`.
- Supported sources in v1: Prometheus Alertmanager webhook, CloudWatch EventBridge rule, Datadog webhook adapter.
- Each alert must be normalised to the `AlertNormalizedEvent` Avro schema within 10 seconds of receipt.
- Duplicate alerts (same `alertId` within 5 minutes) must be detected and dropped. Log the drop with reason.
- Alerts below a configurable severity threshold for non-production environments must be dropped with a logged reason.
- Failed normalisation must route the raw alert to `iirp.dlq.alerts.raw`. Consumer must continue processing.

**Acceptance criteria:**
- [ ] Inject 1,000 alerts at 500/minute. Zero alerts lost. Zero duplicate normalized events. DLQ receives malformed alerts only.
- [ ] Inject same alert twice within 1 minute. Assert exactly one normalized event emitted.
- [ ] Inject malformed Avro payload. Assert DLQ receives it. Assert consumer does not crash.

---

### FR-02: Alert Correlation
**What:** The Correlation Engine must detect when multiple alerts from the same service indicate a single incident.
- Algorithm: 2-minute tumbling window per `serviceName`. If ≥ 3 P1/P2 alerts within window → emit `IncidentCorrelationEvent`.
- Window boundaries are strict (not sliding). Kafka Streams exactly-once semantics enforced.
- Correlation engine must survive restart without reprocessing already-correlated alerts.
- If the same service produces a second burst after an incident is already OPEN, correlate additional alerts into the existing incident (do not open a new one if one is already open for that service).

**Acceptance criteria:**
- [ ] Inject 3 P2 alerts for `payment-service` within 90 seconds. Assert exactly one `IncidentCorrelationEvent` emitted.
- [ ] Inject 2 P2 alerts within 90 seconds. Assert zero `IncidentCorrelationEvent` emitted.
- [ ] Kill and restart Correlation Engine mid-window. Inject remaining alerts. Assert correct correlation — no double-counting.

---

### FR-03: Incident Lifecycle Management
**What:** The Incident Lifecycle Service owns the complete incident state machine.

**State machine:**
```
OPEN → TRIAGING → MITIGATING → RESOLVED → POSTMORTEM
```
- OPEN: incident created by correlation. Triage request published.
- TRIAGING: AI triage service has picked up the request. Blocks other state transitions.
- MITIGATING: triage report received. Remediation actions proposed and being reviewed/executed.
- RESOLVED: on-call engineer marks incident resolved. Error budget impact recorded.
- POSTMORTEM: postmortem draft requested. Moves here automatically 24h after resolution.

**Rules:**
- An incident cannot skip states (no OPEN → RESOLVED).
- An incident cannot transition backwards.
- All state transitions are domain events persisted to `incident_events` before any Kafka message is published (outbox pattern).
- An incident can have multiple remediation plans (retry after rollback).

**Acceptance criteria:**
- [ ] Reconstitute an incident from 8 stored events. Assert correct final state.
- [ ] Attempt invalid transition (resolve OPEN incident). Assert `InvalidStatusTransitionException`.
- [ ] Simulate PostgreSQL crash mid-transition. Assert event store and outbox are consistent on recovery.

---

### FR-04: AI Triage Report Generation
**What:** For every OPEN incident, the AI Triage Service must produce a `TriageReport` within 5 seconds (p95) of receiving the triage request.

**Report contents (all fields required):**
- `severity`: AI-assessed P1/P2/P3/P4 (may differ from alert-derived severity)
- `blastRadius`: list of affected services inferred from alert context and runbook knowledge
- `rootCauseHypothesis`: plain-English explanation (2–4 sentences)
- `confidence`: float [0.0, 1.0]
- `recommendedActions`: ordered list of concrete steps (minimum 1, maximum 5)
- `runbookCitations`: list of `RunbookCitation` — every cited chunk must be verified
- `warningFlags`: list of quality warnings (empty = clean report)
- `generatedBy`: model name + version used
- `cacheHit`: boolean

**Rules:**
- Every `runbookCitation.chunkId` must correspond to a chunk actually retrieved in Stage 2. Unverified citations are stripped and trigger `WARNING_FLAG: UNVERIFIED_CITATION`.
- Reports with `confidence < 0.5` trigger `WARNING_FLAG: LOW_CONFIDENCE`.
- If LLM budget is exhausted, return a template-based report with `WARNING_FLAG: DEGRADED_MODE`. Do not fail the triage flow.
- A report is never blocked by LLM unavailability. Fallback provider or template is always available.

**Acceptance criteria:**
- [ ] 10-incident golden dataset: ≥ 8/10 correct severity, ≥ 8/10 confidence > 0.6, 0/10 unverified citations.
- [ ] Inject prompt known to cause hallucinated citation. Assert `warningFlags` contains `UNVERIFIED_CITATION`. Assert citation not in final report.
- [ ] Simulate LLM API returning 503. Assert template fallback report returned within 1 second. Assert `DEGRADED_MODE` flag present.
- [ ] Second identical triage request within 5 minutes. Assert `cacheHit: true`. Assert zero LLM API calls made.

---

### FR-05: Runbook Knowledge Management
**What:** The Runbook Knowledge Service stores, indexes, and retrieves operational runbook content.

- Runbooks ingested from S3 (PDF or Markdown). Trigger: S3 PutObject event via SQS → ingestion job.
- Chunking: 512-token chunks, 64-token overlap. Section headings preserved as chunk metadata.
- Embeddings: `text-embedding-3-small` (1536 dimensions). Batch API (100 chunks per call).
- Retrieval: hybrid search = 0.7 × cosine similarity + 0.3 × BM25 ts_rank. Top-8. Filter: `freshness_score > 0.3`.
- Freshness decay: scheduled job runs every 6 hours. Chunks not updated in 30 days decay by 0.05/day.
- Re-indexing: triggered on S3 object update. Old chunks for the same source_url are deleted and re-embedded.

**Acceptance criteria:**
- [ ] Ingest 1 runbook PDF (10 pages). Assert chunks stored with correct source_url, all embeddings 1536-dim.
- [ ] Query for a specific symptom. Assert top result is from the relevant section. Assert freshness-filtered chunks excluded.
- [ ] Update a runbook (new S3 version). Assert old chunks replaced, not duplicated.

---

### FR-06: Remediation Orchestration
**What:** The Remediation Agent executes approved operational actions against AWS infrastructure.

**Tool inventory (v1):**
| Tool | Safety Level | Pre-requisite |
|---|---|---|
| `scale_ecs_service` | RISKY | Dry run required |
| `restart_ecs_tasks` | RISKY | Dry run required |
| `purge_sqs_dlq` | RISKY | Snapshot count before |
| `update_rate_limit` | SAFE | None |
| `enable_feature_flag` | SAFE | None |
| `invoke_remediation_lambda` | SAFE | Lambda must be pre-approved |
| `force_rds_failover` | DESTRUCTIVE | Dual approval + RDS snapshot |
| `scale_down_traffic` | DESTRUCTIVE | Dual approval |

**Approval rules:**
- SAFE: executes automatically after incident is in MITIGATING state.
- RISKY: requires on-call engineer approval via API. Recorded in Audit Service.
- DESTRUCTIVE: requires two separate human approvals (different `actorId`). Recorded in Audit Service.

**Dry run:**
- All RISKY and DESTRUCTIVE actions execute a dry run first.
- Dry run result (what would change) is shown to approver before final approval.
- If dry run fails, action is cancelled and `RemediationRolledBack` event raised.

**Rollback:**
- Before executing, capture before-state into `RemediationPlan.beforeState`.
- Monitor SLI for 5 minutes after execution. If SLI degrades > 20% relative, auto-rollback.

**Acceptance criteria:**
- [ ] SAFE action: executes automatically, recorded in audit log, no approval required.
- [ ] RISKY action: blocked until approval received. Dry run output visible to approver.
- [ ] DESTRUCTIVE action: requires two distinct approver IDs. Blocked on single approval.
- [ ] Simulate post-execution SLI degradation. Assert rollback triggered within 5 minutes.

---

### FR-07: Notification Routing
**What:** The Notification Service routes incident events to the right people via the right channels.

- Channels (v1): PagerDuty (P1/P2 incidents), Slack webhook (all severities), Email (postmortems only).
- Deduplication: same `(incidentId, eventType, channel)` notified at most once per 10 minutes.
- Escalation: P1 incidents not acknowledged within 5 minutes trigger secondary on-call page.
- Notification content: generated from event payload — no LLM call. Templates only.

**Acceptance criteria:**
- [ ] Inject same notification trigger twice within 2 minutes. Assert one notification sent, not two.
- [ ] P1 incident not acknowledged in 5 minutes. Assert escalation notification sent.
- [ ] PagerDuty API returns 503. Assert notification queued for retry. Assert consumer continues.

---

### FR-08: Audit Trail
**What:** The Audit Service maintains an immutable log of all AI decisions and human actions.

- Every event stored is append-only. No UPDATE or DELETE operations ever.
- Row-level security enforces insert-only in production (RLS policy: USING (false) for UPDATE/DELETE).
- Audit events include: all AI triage decisions (with model version, prompt version, confidence), all human approvals (with actor ID, timestamp), all remediation executions (with before-state, after-state, outcome).
- Audit log queryable by incidentId, dateRange, eventCategory, actor.

**Acceptance criteria:**
- [ ] Attempt UPDATE on audit_events via repository. Assert exception at repository level.
- [ ] Record 50 audit events for one incident. Assert all 50 retrievable in order.

---

### FR-09: Postmortem Generation
**What:** After an incident is resolved, the Postmortem Service drafts a structured postmortem document.

- Triggered automatically 24 hours after `IncidentResolved` event.
- Draft assembled from: incident event log, triage reports, audit trail, remediation results.
- LLM generates the narrative sections: timeline summary, root cause analysis, impact assessment, action items.
- Draft requires human review and explicit publish action before it is finalised.
- Published postmortems stored in S3 as Markdown.

**Acceptance criteria:**
- [ ] Simulate resolved incident with 10 events. Assert postmortem draft generated with all required sections.
- [ ] Draft without publish approval remains in DRAFT state. Assert not accessible via published postmortems endpoint.

---

## 2. Non-Functional Requirements

### NFR-01: Performance

| Operation | Target (p95) | Measurement |
|---|---|---|
| Alert normalisation | < 10 seconds end-to-end | From `iirp.alerts.raw` receipt to `iirp.alerts.normalized` publish |
| Incident correlation | < 30 seconds | From first alert to `IncidentCorrelationEvent` |
| Triage report generation | < 5 seconds | From `iirp.triage.requests` receipt to `iirp.triage.results` publish |
| Remediation action execution | < 60 seconds | From approval to AWS SDK call completion |
| API Gateway response | < 200ms p99 | For all read endpoints |
| Runbook retrieval | < 500ms p95 | From retrieval API call to results returned |

### NFR-02: Reliability (SLOs)

| Service | SLI | SLO |
|---|---|---|
| Alert Ingestion | % alerts processed within 10s | 99.5% |
| Correlation Engine | % incidents correlated within 30s | 99.0% |
| AI Triage | % triage reports delivered within 5s | 99.5% |
| Incident Lifecycle | % API requests p99 < 500ms | 99.9% |
| Remediation Agent | % approved actions executed within 60s | 99.5% |
| API Gateway | % requests 2xx or 4xx (not 5xx) | 99.95% |

Error budget window: 30-day rolling.
Alerting: multi-window burn rate (fast burn: 1h + 6h windows).

### NFR-03: Cost
- Total monthly AWS + SaaS spend: ≤ $20/month.
- LLM spend: hard cap at $10/month enforced by Budget Guard.
- LLM spend alert at $8/month: auto-switch to free-tier model.
- Every dollar of spend tagged `Project=IIRP` in AWS Cost Explorer.

### NFR-04: Security
- Zero credentials in source code or git history. Verified by automated secret scanner in CI.
- All inter-service communication within the VPC (no public exposure of individual services).
- JWT authentication on all API Gateway endpoints. No unauthenticated endpoints (except `/actuator/health`).
- All secrets via Parameter Store SecureString. Minimum IAM privilege per service.
- Audit log: immutable. No actor (including the system itself) can modify or delete audit events.
- PII scrubbing before any data reaches an LLM API.

### NFR-05: Observability
- 100% of LLM calls logged with: model, prompt version, tokens in, tokens out, latency, cost, cache hit status.
- All services emit structured JSON logs with mandatory MDC fields (traceId, incidentId, environment).
- All services expose `/actuator/prometheus` with standard + custom metrics.
- Grafana dashboards for: Incident Funnel, AI Quality, Kafka Health, SLO Burn Rate.

### NFR-06: Testability
- Domain layer: testable with zero framework dependencies. Plain JUnit 5 only.
- All external infrastructure (Kafka, PostgreSQL, Redis) replaceable in tests via Testcontainers.
- No test uses `@SpringBootTest` for unit or domain logic tests. Only for full integration validation.
- ArchUnit enforces hexagonal layers mechanically on every CI run.

---

## 3. Constraints

| Constraint | Value | Rationale |
|---|---|---|
| Monthly budget | $20 max | Portfolio project. AWS free tier + managed free tiers. |
| LLM budget | $10/month hard cap | Budget Guard enforces via DynamoDB atomic counter. |
| Java version | 21 LTS | Virtual threads. Long support horizon. |
| No JPA/Hibernate | Banned | Incompatible with event sourcing. Spring Data JDBC only. |
| No NULL returns from domain | Banned | Optional<T> or DomainException. Enforced by ArchUnit custom rule. |
| No Spring in domain layer | Banned | Enforced by ArchUnit. CI fails on violation. |
| No direct service-to-service HTTP | Banned (except documented exceptions) | All inter-service comms via Kafka. |
| Avro schemas pre-registered | Required | `auto.register.schemas=false` on all producers. |
| Remediation actions without approval | Banned for RISKY/DESTRUCTIVE | Approval gate is a domain invariant, not a UI concern. |
| Secrets in source code | Banned | CI secret scanner enforced. |

---

## 4. Out of Scope (v1)

- Multi-tenancy (single organisation only in v1)
- Mobile app or native clients (web console only)
- Custom alert ingestion protocols beyond Prometheus/CloudWatch/Datadog webhooks
- SLA tracking or customer-facing status page
- Automated runbook authoring (runbooks are authored by humans, indexed by the system)
- Real-time collaboration on postmortems (sequential review only)
- Integration with external ticketing systems (Jira, ServiceNow) — planned v2

---

## 5. Definition of "Done" for the Project

The project is portfolio-complete when:
- [ ] All 10 services pass their full test suites from `mvn clean install`.
- [ ] Zero ArchUnit violations across all modules.
- [ ] Zero Checkstyle violations.
- [ ] Zero HIGH/CRITICAL CVEs in dependency scan.
- [ ] Zero secrets in git history (trufflehog scan clean).
- [ ] System runs end-to-end on EC2 t3.small within $20/month budget.
- [ ] Three chaos experiments executed, documented, committed.
- [ ] Gatling load test: 500 alerts/minute, all SLO assertions pass.
- [ ] All four Grafana dashboards live with real data.
- [ ] Golden dataset evaluation: ≥ 8/10 severity correct, zero unverified citations.
- [ ] README tells the system story in < 5 minutes. Architecture diagram present.
- [ ] All ADRs complete and current.
- [ ] 5–8 minute demo recording produced and linked.
- [ ] Monthly cost documented with screenshot: ≤ $20.