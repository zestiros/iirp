# IIRP — Tech Stack Reference

> This file is authoritative. When generating code, always use the versions and libraries listed here.
> Do not suggest alternatives unless explicitly asked.

---

## Runtime

| Concern | Choice | Version | Reason |
|---|---|---|---|
| Language | Java | 21 (LTS) | Virtual threads (Project Loom). Structured concurrency. Long-term support. |
| Framework | Spring Boot | 3.3.x | Native virtual thread support. Spring Cloud compatibility. Mature ecosystem. |
| Build tool | Maven | 3.9.x | Multi-module support. Industry standard. Familiar to most Java/Spring Boot engineers. |
| JVM flags | See below | — | Memory-constrained deployment on t3.small. |

**JVM flags for all services (apply in Dockerfile):**
```
-XX:+UseG1GC
-XX:MaxRAMPercentage=75
-Djava.security.egd=file:/dev/urandom
-Dspring.threads.virtual.enabled=true
```

---

## Spring Ecosystem

| Concern | Library | Notes |
|---|---|---|
| Web (REST) | Spring Web MVC | Servlet stack. Not WebFlux — virtual threads make blocking acceptable. |
| Data (relational) | Spring Data JDBC | NOT JPA/Hibernate. Event sourcing + JPA is an antipattern. JDBC gives full SQL control. |
| Kafka | Spring Kafka | KafkaTemplate for producers. @KafkaListener for consumers. |
| Kafka Streams | Spring Kafka Streams | Via `@EnableKafkaStreams`. StreamsBuilderFactoryBean. |
| Security | Spring Security | JWT validation via `spring-security-oauth2-resource-server`. |
| Gateway | Spring Cloud Gateway | For the API Gateway / BFF service only. |
| Config | Spring Boot Actuator | `/actuator/health`, `/actuator/prometheus`, `/actuator/info`. |
| Observability | Micrometer + Prometheus | `micrometer-registry-prometheus`. All services expose `/actuator/prometheus`. |
| Resilience | Resilience4j | Circuit breaker, retry, rate limiter. `resilience4j-spring-boot3`. |
| Tracing | Micrometer Tracing + Brave | `micrometer-tracing-bridge-brave`. MDC propagation for incidentId + traceId. |

---

## Messaging

| Concern | Dev | Production |
|---|---|---|
| Broker | Redpanda Cloud Serverless (free tier) | Amazon MSK (3-broker, kafka.m5.large) |
| Schema format | Apache Avro | Apache Avro (identical) |
| Schema Registry | Confluent Schema Registry (provided by Redpanda Cloud) | Confluent Schema Registry on MSK |
| Serialization | `io.confluent:kafka-avro-serializer` | Identical |
| Config switch | `spring.kafka.bootstrap-servers` in Parameter Store | Change SSM parameter value only — zero code change |

**Kafka client config (both environments):**
```yaml
spring:
  kafka:
    producer:
      acks: all
      retries: 3
      properties:
        enable.idempotence: true
        compression.type: snappy
    consumer:
      auto-offset-reset: earliest
      enable-auto-commit: false
      isolation-level: read_committed
```

---

## Databases

| Concern | Dev | Production | Notes |
|---|---|---|---|
| Relational + Vector | PostgreSQL 16 + pgvector 0.7 | RDS PostgreSQL 16 + pgvector | Same schema. Same queries. |
| Dev hosting | Docker container (`pgvector/pgvector:pg16`) | RDS db.t3.micro (yr1 free) → db.r6g.large | |
| ORM | Spring Data JDBC (no Hibernate) | Identical | `@Table`, `@Id`, `@MappedCollection` only |
| Migrations | Flyway | Identical | `/resources/db/migration/V*.sql` |
| Caching | Redis 7 | Redis 7 (Docker) → ElastiCache | Redisson client (`redisson-spring-boot-starter`) |
| Vector index | HNSW via pgvector | HNSW via pgvector | `CREATE INDEX USING hnsw (embedding vector_cosine_ops)` |

**pgvector embedding dimension:** 1536 (OpenAI `text-embedding-3-small`)

---

## AI / LLM

| Concern | Dev/Free | Paid (default) | Production |
|---|---|---|---|
| LLM inference | Groq (llama-3.1-70b) | Claude claude-haiku-4-5 | Claude claude-haiku-4-5 |
| Embeddings | OpenAI `text-embedding-3-small` | Identical | Identical |
| LLM client | Custom port + adapters (see design-notes.md) | Identical interface | Identical interface |
| Budget guard | DynamoDB `LLMBudget` table | Identical | Identical |
| Hard spend cap | $10/month (DynamoDB atomic counter) | Identical | Adjust threshold |

**Model strings:**
```
groq:    llama-3.1-70b-versatile
haiku:   claude-haiku-4-5-20251001  
sonnet:  claude-sonnet-4-6 (demo only)
```

---

## Infrastructure

| Concern | Dev | Production | Tool |
|---|---|---|---|
| Compute | EC2 t3.small (Docker Compose) | ECS Fargate (per-service task) | Terraform |
| Networking | Public subnet, SG-only, no NAT GW | Private subnets + NAT GW per AZ | Terraform |
| Secrets | AWS Parameter Store Standard (free) | AWS Parameter Store Standard | `software.amazon.awssdk:ssm` |
| Object storage | S3 (free tier) | S3 | AWS SDK v2 |
| Observability | Grafana Cloud free tier + Prometheus (Docker) | Grafana Cloud or self-hosted | Docker Compose |
| CI/CD | GitHub Actions (free tier: 2000 min/month) | GitHub Actions | `.github/workflows/` |
| Container registry | GitHub Container Registry (`ghcr.io`, free) | ghcr.io or ECR | GitHub Actions |
| IaC | Terraform 1.8+ | Identical | HCL, modular |
| Local AWS emulation | LocalStack (Docker) | — | `docker-compose.override.yml` |

---

## Testing

| Layer | Tool | Scope |
|---|---|---|
| Unit (domain) | JUnit 5 + AssertJ + Mockito | Zero Spring context. Pure Java. |
| Slice | `@DataJdbcTest`, `@WebMvcTest`, `@JsonTest` | One layer at a time. |
| Integration | Testcontainers (Kafka, PostgreSQL, Redis) | Real infra, real DB. |
| Architecture | ArchUnit 1.x | Hexagonal layer enforcement. No Spring in domain. |
| Contract | Spring Cloud Contract (CDC) | Producer/consumer Kafka event contracts. |
| End-to-end | Testcontainers Compose | Multi-service full-slice. |
| Load | Gatling 3.x | Alert storm simulation. |
| Static analysis | Checkstyle + SpotBugs | Enforced in CI. |

**Testcontainers versions (BOM — declare in root `pom.xml` `<dependencyManagement>`):**
```xml
<dependency>
    <groupId>org.testcontainers</groupId>
    <artifactId>testcontainers-bom</artifactId>
    <version>1.20.x</version>
    <type>pom</type>
    <scope>import</scope>
</dependency>
```

---

## Code Quality & Standards

| Concern | Tool / Convention |
|---|---|
| Java style | Google Java Style (Checkstyle config in `/config/checkstyle/`) |
| Logging | Logback + `logstash-logback-encoder`. Structured JSON. Never use `System.out`. |
| Exceptions | Custom domain exceptions extend `DomainException`. REST errors use `ProblemDetail` (RFC 9457). |
| API versioning | URI prefix: `/api/v1/`, `/api/v2/`. Never remove v1 without deprecation period. |
| Null handling | No `null` returns from domain methods. Use `Optional<T>` or throw domain exception. |
| Immutability | Domain value objects are immutable. Use `record` where appropriate (Java 21). |
| DTOs | Request/response DTOs never expose domain objects. Always use mapper classes. |
| Spring profiles | `local` (LocalStack), `dev` (Redpanda Cloud + real AWS dev), `prod` (full AWS) |

---

## Module Structure (Maven Multi-Module)

```
iirp/
├── pom.xml                           # Root POM — parent, dependency management, plugin config
├── config/
│   ├── checkstyle/checkstyle.xml
│   └── spotbugs/exclude.xml
├── shared/
│   ├── shared-domain-events/         # Avro-generated event classes (shared across services)
│   │   └── pom.xml
│   └── shared-test-fixtures/         # Testcontainers base classes, test data builders
│       └── pom.xml
├── services/
│   ├── incident-lifecycle/
│   │   └── pom.xml
│   ├── alert-ingestion/
│   │   └── pom.xml
│   ├── correlation-engine/
│   │   └── pom.xml
│   ├── runbook-knowledge/
│   │   └── pom.xml
│   ├── ai-triage/
│   │   └── pom.xml
│   ├── remediation-agent/
│   │   └── pom.xml
│   ├── notification/
│   │   └── pom.xml
│   ├── audit/
│   │   └── pom.xml
│   ├── postmortem/
│   │   └── pom.xml
│   └── api-gateway/
│       └── pom.xml
├── infra/
│   ├── terraform/
│   │   ├── modules/
│   │   └── environments/
│   └── grafana/dashboards/
└── docs/
    ├── adr/
    ├── slos.md
    ├── chaos/
    └── cost-management.md
```

**Root `pom.xml` structure:**
```xml
<project>
    <groupId>com.iirp</groupId>
    <artifactId>iirp-parent</artifactId>
    <version>1.0.0-SNAPSHOT</version>
    <packaging>pom</packaging>

    <parent>
        <groupId>org.springframework.boot</groupId>
        <artifactId>spring-boot-starter-parent</artifactId>
        <version>3.3.4</version>
    </parent>

    <modules>
        <module>shared/shared-domain-events</module>
        <module>shared/shared-test-fixtures</module>
        <module>services/incident-lifecycle</module>
        <module>services/alert-ingestion</module>
        <module>services/correlation-engine</module>
        <module>services/runbook-knowledge</module>
        <module>services/ai-triage</module>
        <module>services/remediation-agent</module>
        <module>services/notification</module>
        <module>services/audit</module>
        <module>services/postmortem</module>
        <module>services/api-gateway</module>
    </modules>

    <properties>
        <java.version>21</java.version>
        <spring-cloud.version>2023.0.3</spring-cloud.version>
        <!-- all version properties centralised here — child POMs inherit -->
    </properties>

    <dependencyManagement>
        <!-- Spring Cloud BOM, Testcontainers BOM, AWS SDK BOM, etc. -->
    </dependencyManagement>

    <build>
        <plugins>
            <!-- maven-checkstyle-plugin, spotbugs-maven-plugin, -->
            <!-- maven-surefire-plugin (JUnit 5), spring-boot-maven-plugin -->
        </plugins>
    </build>
</project>
```

**Each service `pom.xml` structure:**
```xml
<project>
    <parent>
        <groupId>com.iirp</groupId>
        <artifactId>iirp-parent</artifactId>
        <version>1.0.0-SNAPSHOT</version>
        <relativePath>../../pom.xml</relativePath>
    </parent>

    <artifactId>incident-lifecycle</artifactId>

    <dependencies>
        <!-- declare only what this service needs -->
        <!-- versions inherited from parent dependencyManagement -->
    </dependencies>

    <build>
        <plugins>
            <plugin>
                <groupId>org.springframework.boot</groupId>
                <artifactId>spring-boot-maven-plugin</artifactId>
            </plugin>
        </plugins>
    </build>
</project>
```

**Key Maven commands:**
```bash
mvn clean install                          # Build all modules
mvn clean install -pl services/incident-lifecycle   # Build one module + dependencies
mvn clean install -pl services/incident-lifecycle --also-make  # Build module + its deps
mvn test -pl services/incident-lifecycle   # Run tests for one module only
mvn checkstyle:check                       # Run Checkstyle across all modules
mvn spotbugs:check                         # Run SpotBugs across all modules
```

**Per-service hexagonal package layout (replicate exactly for every service):**
```
com.iirp.{servicename}/
├── domain/
│   ├── model/          # Aggregates, value objects, domain events
│   ├── port/
│   │   ├── inbound/    # Use case interfaces
│   │   └── outbound/   # Repository, publisher, external service interfaces
│   └── service/        # Domain services (stateless logic spanning aggregates)
├── application/
│   └── usecase/        # Use case implementations. Depends on domain only.
├── adapter/
│   ├── inbound/
│   │   ├── rest/       # @RestController, DTOs, mappers
│   │   └── kafka/      # @KafkaListener consumers
│   └── outbound/
│       ├── persistence/ # Spring Data JDBC repositories
│       ├── kafka/       # KafkaTemplate publishers
│       └── external/   # AWS SDK, LLM API, etc.
└── config/             # Spring @Configuration classes, bean wiring
```

---

## Dependency Versions (Key)

All versions declared in root `pom.xml` `<properties>`. Child modules never hardcode versions.

```xml
<!-- root pom.xml <properties> -->
<java.version>21</java.version>
<spring-boot.version>3.3.4</spring-boot.version>
<spring-cloud.version>2023.0.3</spring-cloud.version>
<avro.version>1.11.3</avro.version>
<confluent.version>7.7.0</confluent.version>
<testcontainers.version>1.20.1</testcontainers.version>
<archunit.version>1.3.0</archunit.version>
<resilience4j.version>2.2.0</resilience4j.version>
<redisson.version>3.35.0</redisson.version>
<aws-sdk.version>2.26.0</aws-sdk.version>
<flyway.version>10.15.0</flyway.version>
<logstash-encoder.version>7.4</logstash-encoder.version>
<checkstyle.version>10.17.0</checkstyle.version>

<!-- BOM imports in <dependencyManagement> -->
<!-- spring-cloud-dependencies, testcontainers-bom, aws-sdk-bom -->
```