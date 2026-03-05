# IIRP — Design Notes

> This file contains all architectural decisions, domain model definitions, event schemas,
> and bounded context responsibilities. It is the contract that all generated code must respect.
> When in doubt, check this file before generating anything.

---

## 0. Ubiquitous Language

These terms are used precisely and consistently across all code, tests, comments, and logs.
Never substitute synonyms. If a method handles an `Incident`, name it `incident`, not `event` or `issue`.

| Term | Precise Definition |
|---|---|
| **Alert** | A raw signal from a monitoring system (Prometheus, CloudWatch, Datadog) that a metric crossed a threshold. Alerts are inputs — they are not incidents. |
| **Incident** | A declared event affecting service reliability. One incident correlates one or more alerts. Incidents have a lifecycle: OPEN → TRIAGING → MITIGATING → RESOLVED → POSTMORTEM. |
| **Triage Report** | A structured AI-generated document produced for an open incident. Contains: severity assessment, blast radius, root cause hypothesis, confidence score, recommended actions, runbook citations, warning flags. |
| **Runbook** | An operational procedure document for handling a known failure class. Runbooks are indexed in pgvector. |
| **Runbook Chunk** | A 512-token slice of a runbook, stored with its embedding in pgvector. The unit of retrieval. |
| **Blast Radius** | The set of services, endpoints, or user cohorts impacted by an incident. |
| **Error Budget** | The allowed downtime/error rate derived from the service SLO. Incidents consume error budget. |
| **Approval Gate** | A mandatory human confirmation step before a destructive remediation action executes. |
| **Remediation Action** | A specific executable operation (scale ECS service, restart task, purge SQS queue) that can be applied to resolve or mitigate an incident. |
| **Runbook Freshness** | A float score [0.0, 1.0] representing how current a runbook chunk is. Decays over time. Chunks below 0.3 are flagged as stale. |
| **Postmortem** | A structured analysis document produced after an incident is resolved. Drafted by AI, reviewed and published by humans. |
| **Correlation Window** | A 2-minute tumbling time window used by the Correlation Engine to group related alerts from the same service into a single incident. |
| **Safety Level** | A classification of a RemediationAction: SAFE (auto-execute), RISKY (on-call approval), DESTRUCTIVE (senior engineer + second approval). |
| **Budget Guard** | The DynamoDB-backed component that tracks monthly LLM spend and routes requests to cheaper providers or fallback mode when thresholds are reached. |
| **Semantic Cache** | A Redis cache keyed by embedding similarity. A cache hit occurs when an incoming request's embedding is within cosine distance 0.08 of a cached request's embedding. |
| **Warning Flag** | An entry in a Triage Report's `warningFlags[]` array indicating a quality concern: unverified citation, low confidence, stale runbook, etc. |

---

## 1. Architecture Decisions

### ADR-001: Hexagonal Architecture (Ports and Adapters) per service
- **Decision:** Every service follows strict hexagonal architecture.
- **Consequence:** `domain/` has zero framework dependencies. `application/` depends only on `domain/`. `adapter/` depends on `application/` and `domain/`. `config/` wires everything.
- **Enforcement:** ArchUnit tests in every service. CI fails on violation. No exceptions.
- **Rule (ArchUnit):** No class in `domain..` may depend on any class in `org.springframework..`, `jakarta.persistence..`, or `org.apache.kafka..`.

### ADR-002: Event Sourcing for the Incident Aggregate
- **Decision:** The `Incident` aggregate is event-sourced. State is never stored directly. Only domain events are persisted.
- **Why:** Complete audit trail of every incident state change. Replay capability. No UPDATE or DELETE on incident state.
- **Implementation:** `incident_events` table (append-only). `Incident.reconstitute(List<IncidentEvent>)` replays events to derive current state.
- **Why NOT JPA:** JPA's dirty checking and identity map are fundamentally incompatible with event sourcing. Spring Data JDBC is used instead.

### ADR-003: Kafka as the Integration Bus
- **Decision:** All inter-service communication is asynchronous via Kafka. No synchronous HTTP calls between backend services.
- **Exception:** The API Gateway → backend services use HTTP (that is its purpose). The Runbook Knowledge Service exposes HTTP to the AI Triage Service (same bounded context boundary).
- **Consequence:** Services are loosely coupled. A service can be down without cascading failures. Events are the source of truth for cross-service state.

### ADR-004: pgvector as the Vector Store
- **Decision:** pgvector extension on the existing PostgreSQL instance. Not a dedicated vector database.
- **Why:** Free. Zero extra infrastructure. HNSW index performance is identical to Weaviate at portfolio scale (<100K chunks).
- **Production upgrade path:** Provision Weaviate or Pinecone. Swap the `VectorStoreRepository` outbound port implementation. Zero domain or use case code changes.
- **Index:** `CREATE INDEX USING hnsw (embedding vector_cosine_ops) WITH (m=16, ef_construction=64)`

### ADR-005: Redpanda Cloud for Development Kafka
- **Decision:** Redpanda Cloud Serverless (free tier) for dev/staging. Full MSK in the production Terraform config (written but not applied).
- **Config change only:** `spring.kafka.bootstrap-servers` value in Parameter Store. All other Kafka config is identical.
- **Schema Registry:** Provided by Redpanda Cloud. Same Confluent Schema Registry API.

### ADR-006: Maven Multi-Module Mono-repo
- **Decision:** All 10 services in one repository, one Maven multi-module build with a parent POM.
- **Why:** Shared `shared-domain-events` module (Avro-generated classes). Shared `shared-test-fixtures` module. Consistent tooling enforced via parent POM plugins. Cross-service contract tests in one CI run.
- **Module naming:** `services/incident-lifecycle`, `services/alert-ingestion`, etc. Each service has its own `pom.xml` inheriting from the root parent.

### ADR-007: Remediation Agent Safety Classification in the Domain
- **Decision:** `SafetyLevel` (SAFE / RISKY / DESTRUCTIVE) is a domain enum on `RemediationAction`. It lives in the domain layer, not in a config file or database.
- **Why:** Safety classification is a business rule, not an operational setting. It must be tested like any other domain rule.

### ADR-008: No NULL returns from Domain Methods
- **Decision:** Domain methods return `Optional<T>` or throw a typed `DomainException`. Never return `null`.
- **Consequence:** `IncidentNotFoundException extends DomainException`. `Optional<TriageReport>` for reports not yet generated.

### ADR-009: Use utils classes whenever possible
- **Decision:** using utils classes like CollectionsUtils, MapUtils, if we notice a function that is being widely reused, create a new utils class, add it in the instructions.md file to be reused in future prompts
- **Consequence:** cleaner code, no repetitive code, avoiding the need to edit multiple places when they can all be combined in one.

---

## 2. Bounded Contexts

```
┌─────────────────────────────────────────────────────────────────────┐
│  AlertIngestion          │  Correlation                              │
│  Normalises raw alerts   │  Groups alerts into incident candidates   │
│  Deduplicates            │  Kafka Streams, 2-min tumbling window     │
│  Publishes normalised    │  Emits IncidentCorrelationEvent           │
└──────────────────────────┴───────────────────────────────────────────┘
                                    │
                                    ▼
┌─────────────────────────────────────────────────────────────────────┐
│  IncidentLifecycle  (CORE — most domain logic here)                  │
│  Owns the Incident aggregate. Event sourcing.                        │
│  FSM: OPEN → TRIAGING → MITIGATING → RESOLVED → POSTMORTEM          │
│  Emits all incident domain events downstream.                        │
└─────────────────────────────────────────────────────────────────────┘
       │                    │                      │
       ▼                    ▼                      ▼
┌───────────────┐  ┌─────────────────┐  ┌──────────────────────────┐
│  AITriage     │  │  Remediation    │  │  Notification            │
│  RAG pipeline │  │  Orchestration  │  │  Routes events to        │
│  Triage report│  │  Approval FSM   │  │  PagerDuty/Slack/email   │
│  generation   │  │  Tool calling   │  │  Deduplication           │
└───────────────┘  └─────────────────┘  └──────────────────────────┘
       │                    │
       ▼                    ▼
┌────────────────┐  ┌──────────────────────────────────────────────┐
│ RunbookKnowl.  │  │  Audit                                        │
│ pgvector store │  │  Immutable event log. Append-only.            │
│ Embedding mgmt │  │  All AI decisions + human approvals recorded  │
│ Freshness score│  └──────────────────────────────────────────────┘
└────────────────┘
                              │
                              ▼
                   ┌─────────────────┐
                   │  Postmortem     │
                   │  AI draft from  │
                   │  incident log   │
                   │  Human review   │
                   └─────────────────┘
```

**Context relationships:**
- `AlertIngestion → Correlation`: Conformist (Correlation consumes AlertIngestion's event schema)
- `Correlation → IncidentLifecycle`: Conformist
- `IncidentLifecycle → AITriage`: Customer/Supplier (IncidentLifecycle defines what a triage request looks like)
- `IncidentLifecycle → Remediation`: Customer/Supplier
- `AITriage → RunbookKnowledge`: Customer/Supplier (AITriage depends on RunbookKnowledge's retrieval API)
- `IncidentLifecycle → Audit`: Conformist (Audit consumes all incident events)
- `IncidentLifecycle → Notification`: Conformist
- `IncidentLifecycle → Postmortem`: Conformist

---

## 3. The Incident Aggregate (Core Domain Model)

```java
// Aggregate root — lives in incident-lifecycle/domain/model/
public class Incident {

    private IncidentId id;                    // UUID value object
    private IncidentStatus status;            // Enum: OPEN, TRIAGING, MITIGATING, RESOLVED, POSTMORTEM
    private Severity severity;                // Enum: P1, P2, P3, P4
    private List<AlertId> correlatedAlerts;   // IDs of alerts that triggered this incident
    private BlastRadius blastRadius;          // Value object: Set<ServiceName>
    private TriageReport triageReport;        // Nullable until triage completes
    private List<RemediationPlan> plans;      // History of remediation attempts
    private Instant openedAt;
    private Instant resolvedAt;               // Null until resolved
    private List<DomainEvent> domainEvents;   // Uncommitted events — cleared after persistence

    // Factory — called by Correlation Engine handler
    public static Incident open(IncidentId id, List<AlertId> alerts, Severity severity, Set<ServiceName> affectedServices) {
        // validates: alerts not empty, severity not null
        // raises: IncidentOpened domain event
    }

    // State transitions — each validates the current status before transitioning
    public void startTriage() { /* OPEN → TRIAGING. Raises: TriageStarted */ }
    public void completeTriage(TriageReport report) { /* TRIAGING → MITIGATING. Raises: TriageCompleted */ }
    public void approveRemediation(RemediationPlan plan, ActorId approver) { /* Raises: RemediationApproved */ }
    public void recordRemediationResult(RemediationPlanId planId, RemediationResult result) { /* Raises: RemediationExecuted or RemediationRolledBack */ }
    public void resolve(ActorId resolvedBy) { /* MITIGATING → RESOLVED. Raises: IncidentResolved */ }
    public void draftPostmortem() { /* RESOLVED → POSTMORTEM. Raises: PostmortemDrafted */ }

    // Event sourcing — reconstitute from event log
    public static Incident reconstitute(List<IncidentEvent> events) {
        // replays each event to rebuild state
        // used by PostgreSQLIncidentEventStore on load
    }

    // Domain exceptions thrown by this aggregate:
    // - InvalidStatusTransitionException: e.g. calling resolve() on OPEN incident
    // - IncidentAlreadyResolvedException
    // - RemediationPlanNotFoundException
}
```

**Value objects:**
- `IncidentId`: wraps UUID. `record IncidentId(UUID value)`. Has `static IncidentId generate()`.
- `Severity`: enum P1/P2/P3/P4. Has `boolean isCritical()` (P1 only), `Duration expectedResolutionTime()`.
- `BlastRadius`: `record BlastRadius(Set<ServiceName> affectedServices, int estimatedUserImpact)`.
- `TriageReport`: `record TriageReport(String rootCauseHypothesis, double confidence, List<String> recommendedActions, List<RunbookCitation> citations, List<String> warningFlags)`.
- `RemediationPlan`: `record RemediationPlan(RemediationPlanId id, List<RemediationAction> actions, SafetyLevel requiredApprovalLevel, ActorId proposedBy)`.
- `RemediationAction`: `record RemediationAction(String actionType, Map<String, String> parameters, SafetyLevel safetyLevel)`.
- `RunbookCitation`: `record RunbookCitation(UUID chunkId, String sourceUrl, String relevantExcerpt, double relevanceScore)`.

---

## 4. Domain Events (Incident Aggregate)

All events implement `IncidentEvent extends DomainEvent`.
All events are immutable records. All have `IncidentId incidentId` and `Instant occurredAt`.

```
IncidentOpened          { incidentId, severity, correlatedAlertIds, affectedServices, occurredAt }
AlertCorrelated         { incidentId, alertId, source, occurredAt }
TriageStarted           { incidentId, occurredAt }
TriageCompleted         { incidentId, triageReport, occurredAt }
RemediationProposed     { incidentId, plan, proposedBy, occurredAt }
RemediationApproved     { incidentId, planId, approvedBy, occurredAt }
RemediationExecuted     { incidentId, planId, result, occurredAt }
RemediationRolledBack   { incidentId, planId, reason, occurredAt }
IncidentResolved        { incidentId, resolvedBy, durationMinutes, occurredAt }
PostmortemDrafted       { incidentId, draftId, occurredAt }
PostmortemPublished     { incidentId, draftId, publishedBy, occurredAt }
```

---

## 5. Kafka Topic Registry

> All topics use Avro. All schemas registered in Schema Registry before deployment.
> `auto.register.schemas=false` on all producers — schemas are pre-registered only.

| Topic | Producer | Consumers | Partitions | Key | Retention |
|---|---|---|---|---|---|
| `iirp.alerts.raw` | External adapters (Prometheus webhook, CW adapter) | AlertIngestion | 12 | `sourceSystem` | 7d |
| `iirp.alerts.normalized` | AlertIngestion | CorrelationEngine | 12 | `serviceName` | 7d |
| `iirp.incidents.events` | IncidentLifecycle (outbox) | AITriage, Notification, Audit, Postmortem | 8 | `incidentId` | 30d |
| `iirp.triage.requests` | IncidentLifecycle | AITriage | 8 | `incidentId` | 3d |
| `iirp.triage.results` | AITriage | IncidentLifecycle, Notification | 8 | `incidentId` | 30d |
| `iirp.remediation.commands` | IncidentLifecycle | RemediationAgent | 4 | `incidentId` | 7d |
| `iirp.remediation.results` | RemediationAgent | IncidentLifecycle, Audit | 4 | `incidentId` | 90d |
| `iirp.postmortem.requests` | IncidentLifecycle | Postmortem | 4 | `incidentId` | 7d |
| `iirp.dlq.*` | Any consumer (on failure) | Ops / alerting | 4 | — | 30d |

**Consumer group naming convention:** `iirp-{service-name}-{topic-suffix}-cg`
Example: `iirp-ai-triage-incidents-events-cg`

---

## 6. Database Schemas (Key Tables)

### incident_events (IncidentLifecycle service — event store)
```sql
CREATE TABLE incident_events (
    id              BIGSERIAL PRIMARY KEY,
    incident_id     UUID        NOT NULL,
    event_type      TEXT        NOT NULL,   -- e.g. 'IncidentOpened'
    payload         JSONB       NOT NULL,
    sequence_num    BIGINT      NOT NULL,   -- monotonic per incident_id
    occurred_at     TIMESTAMPTZ NOT NULL DEFAULT now(),
    caused_by       TEXT        NOT NULL,   -- 'SYSTEM' | 'USER:email' | 'AI_TRIAGE'
    UNIQUE (incident_id, sequence_num)      -- optimistic locking
);
CREATE INDEX idx_incident_events_incident_id ON incident_events(incident_id);
```

### outbox (IncidentLifecycle service — transactional outbox)
```sql
CREATE TABLE outbox (
    id              UUID        PRIMARY KEY DEFAULT gen_random_uuid(),
    aggregate_type  TEXT        NOT NULL,   -- 'Incident'
    aggregate_id    UUID        NOT NULL,
    event_type      TEXT        NOT NULL,
    payload         JSONB       NOT NULL,
    topic           TEXT        NOT NULL,
    created_at      TIMESTAMPTZ NOT NULL DEFAULT now(),
    published_at    TIMESTAMPTZ,            -- NULL until relayed to Kafka
    published       BOOLEAN     NOT NULL DEFAULT FALSE
);
CREATE INDEX idx_outbox_unpublished ON outbox(published) WHERE published = FALSE;
```

### runbook_chunks (RunbookKnowledge service)
```sql
CREATE EXTENSION IF NOT EXISTS vector;

CREATE TABLE runbook_chunks (
    id              UUID        PRIMARY KEY DEFAULT gen_random_uuid(),
    content         TEXT        NOT NULL,
    service_name    TEXT,                   -- NULL = applies to all services
    source_url      TEXT        NOT NULL,
    source_title    TEXT        NOT NULL,
    chunk_index     INT         NOT NULL,   -- position within source document
    updated_at      TIMESTAMPTZ NOT NULL DEFAULT now(),
    freshness_score FLOAT       NOT NULL DEFAULT 1.0 CHECK (freshness_score >= 0.0 AND freshness_score <= 1.0),
    embedding       vector(1536) NOT NULL
);

CREATE INDEX idx_runbook_chunks_hnsw ON runbook_chunks
    USING hnsw (embedding vector_cosine_ops)
    WITH (m = 16, ef_construction = 64);

CREATE INDEX idx_runbook_chunks_service ON runbook_chunks(service_name, freshness_score);
CREATE INDEX idx_runbook_chunks_fts ON runbook_chunks USING gin(to_tsvector('english', content));
```

### audit_events (Audit service — append-only)
```sql
CREATE TABLE audit_events (
    id              BIGSERIAL   PRIMARY KEY,
    event_category  TEXT        NOT NULL,   -- 'AI_DECISION' | 'HUMAN_ACTION' | 'SYSTEM_ACTION'
    incident_id     UUID,
    actor           TEXT        NOT NULL,   -- who or what caused this
    action          TEXT        NOT NULL,   -- what happened
    payload         JSONB       NOT NULL,   -- full context
    recorded_at     TIMESTAMPTZ NOT NULL DEFAULT now()
    -- NO UPDATE, NO DELETE — enforced via RLS in production
);
```

### llm_budget (DynamoDB — Budget Guard)
```
PK: MONTH (String, format: 'YYYY-MM')
Attributes:
  total_tokens_in   (Number) — atomic increments
  total_tokens_out  (Number) — atomic increments
  cost_usd          (Number, 4 decimal places) — atomic increments
  request_count     (Number)
  cache_hits        (Number)
```

---

## 7. AI Pipeline Design

### RAG Pipeline (AITriage service)

```
TriageRequest
     │
     ▼
[Stage 0] Semantic Cache Check
     │ → HIT: return cached TriageReport tagged CACHE_HIT
     │ → MISS: continue
     ▼
[Stage 1] Fact Extraction (LLM call 1, temp=0.1)
     │  Input:  raw alert context, incident metadata
     │  Output: structured facts { services, symptoms, timeRange, severity }
     ▼
[Stage 2] Runbook Retrieval (HTTP → RunbookKnowledge service)
     │  Input:  structured facts from Stage 1
     │  Query:  hybrid search (0.7 dense + 0.3 BM25), top-8, freshness > 0.3
     │  Output: List<RunbookChunk> with relevance scores
     ▼
[Stage 3] Triage Report Generation (LLM call 2, temp=0.15)
     │  Input:  structured facts + retrieved chunks + system prompt
     │  Output: raw TriageReport JSON (may contain unverified citations)
     ▼
[Stage 4] Guardrail Check
     │  Verify: each citation.chunkId exists in retrieved chunks from Stage 2
     │  Strip:  any citation not in retrieved set → add WARNING_FLAG: UNVERIFIED_CITATION
     │  Check:  confidence < 0.5 → add WARNING_FLAG: LOW_CONFIDENCE
     │  Check:  any chunk.freshnessScore < 0.3 → add WARNING_FLAG: STALE_RUNBOOK
     ▼
[Stage 5] Budget Update + Cache Store + Observability Log
     ▼
TriageReport (verified, with warningFlags)
```

### LLM Provider Port (outbound)

```java
// In ai-triage/domain/port/outbound/
public interface LLMProvider {
    TriageReport generateTriageReport(TriagePrompt prompt);
    String extractFacts(String rawContext);
}

// Implementations (in adapter/outbound/):
// ClaudeHaikuLLMProvider   — uses Anthropic API
// GroqLLMProvider          — uses Groq API (free, rate-limited)
// TemplateFallbackProvider — no LLM, returns structured template with DEGRADED flag

// Selection: BudgetGuardService.selectProvider() called before each request
// $0-$8/month  → ClaudeHaikuLLMProvider
// $8-$10/month → GroqLLMProvider
// >$10/month   → TemplateFallbackProvider (+ send alert to ops)
```

### Prompt Template Management
- Templates stored as classpath resources: `prompt-templates/triage-system-v1.txt`
- Version is embedded in filename. Current version logged with every LLM call.
- Templates are NOT hardcoded strings in Java. They are loaded via `ResourceLoader`.
- Changing a prompt = new file + version bump + no code change required.

---

## 8. Resilience Patterns

Apply to every service. Non-negotiable.

| Pattern | Library | Where Applied |
|---|---|---|
| Circuit Breaker | Resilience4j | Every outbound adapter (DB, Kafka, LLM API, AWS SDK, HTTP) |
| Retry | Resilience4j | Transient failures on DB and Kafka. NOT on LLM API (costly). |
| Rate Limiter | Resilience4j | API Gateway: per-client token bucket in Redis |
| Bulkhead | Resilience4j | AI Triage: isolate LLM calls from retrieval calls (separate thread pools) |
| Timeout | Resilience4j | LLM API: 8-second timeout. AWS SDK: 5-second timeout. |
| DLQ | Kafka | Every consumer has a configured DLQ topic. Failed messages never lost. |

**Circuit breaker config (default, override per adapter):**
```yaml
resilience4j.circuitbreaker:
  instances:
    llm-provider:
      slidingWindowSize: 10
      failureRateThreshold: 50
      waitDurationInOpenState: 30s
      permittedCallsInHalfOpenState: 3
```

---

## 9. Observability Contract

Every service MUST emit these. No exceptions.

**Mandatory MDC fields on every log line:**
```
traceId, spanId, incidentId (when in scope), serviceVersion, environment
```

**Mandatory custom Micrometer metrics (per service, add service-specific ones on top):**
```
# Counters
iirp_{service}_requests_total{status, endpoint}
iirp_{service}_errors_total{type, source}
iirp_{service}_kafka_messages_consumed_total{topic, status}
iirp_{service}_kafka_messages_produced_total{topic}

# Histograms
iirp_{service}_request_duration_seconds{endpoint}
iirp_{service}_kafka_processing_duration_seconds{topic}

# AI-specific (ai-triage service only)
iirp_triage_llm_calls_total{provider, status}
iirp_triage_llm_tokens_total{provider, direction}   # direction: in|out
iirp_triage_cache_hits_total
iirp_triage_guardrail_flags_total{flag_type}
iirp_triage_confidence_histogram (histogram)
```

**Structured log format (Logback JSON):**
```json
{
  "timestamp": "2025-08-01T12:00:00.000Z",
  "level": "INFO",
  "logger": "com.iirp.incidentlifecycle.application.usecase.OpenIncidentUseCase",
  "message": "Incident opened successfully",
  "traceId": "abc123",
  "spanId": "def456",
  "incidentId": "uuid-here",
  "severity": "P1",
  "correlatedAlertCount": 3,
  "serviceVersion": "1.0.0",
  "environment": "prod"
}
```

---

## 10. Inter-Service HTTP (Exceptions to Kafka-Only Rule)

Two HTTP calls are permitted:
1. `AITriage → RunbookKnowledge`: `GET /api/v1/runbooks/search` — synchronous retrieval during triage pipeline. Acceptable because triage is already async from the incident's perspective (triage request is Kafka-driven).
2. All services → `APIGateway` (inbound only): the BFF is the single HTTP entry point for the web console.

All other inter-service communication is Kafka. No exceptions.

---

## 11. Security Rules

- JWT tokens validated at API Gateway. Services behind the gateway trust the forwarded `X-User-Id` and `X-User-Roles` headers.
- No service exposes a public port except through the API Gateway.
- All secrets via Parameter Store. `${SSM:/iirp/{env}/{secret-name}}` pattern in all configs.
- Audit Service records every AI decision and human action with the actor's identity. Immutable.
- Remediation Agent: any action with `SafetyLevel.DESTRUCTIVE` requires two separate human approvals with different actor IDs.
- PII scrubbing: alert payloads pass through a `PIIScrubber` domain service before being sent to any LLM. Patterns: email regex, IP ranges, UUID-looking credential strings.