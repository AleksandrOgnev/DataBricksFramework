# Metadata-Driven Databricks ETL/ELT Framework

## Phase 1: Enterprise architecture and technical design

**Status:** Proposed architecture; no implementation code.

This design establishes a cloud-provider-neutral foundation for batch and
incremental data processing on Databricks. It uses Unity Catalog and Delta Lake
as requested, while treating source systems, storage credentials, compute
policies, and deployment environments as decisions to confirm before Phase 2.

## 1. High-level architecture

```mermaid
flowchart LR
    subgraph Engineering["Engineering and delivery"]
        Git["GitHub repository<br/>Python, tests, YAML metadata"]
        CI["CI checks<br/>lint, unit tests, validation"]
        Bundle["Declarative Automation Bundles<br/>(formerly Databricks Asset Bundles)"]
        Git --> CI --> Bundle
    end

    subgraph Control["Governed control plane"]
        UC["Unity Catalog<br/>permissions, discovery, lineage"]
        Config["Versioned pipeline metadata<br/>validated release snapshots"]
        State["Delta control tables<br/>watermarks, run state, audit"]
        Secrets["Approved secret management<br/>references only in metadata"]
        Config --> UC
        State --> UC
    end

    subgraph Runtime["Databricks runtime"]
        Jobs["Lakeflow Jobs<br/>(Databricks Workflows)"]
        Runner["Generic pipeline runner"]
        Connectors["Connector and extraction layer"]
        Bronze["Bronze<br/>source-aligned Delta"]
        Silver["Silver<br/>validated, conformed Delta"]
        Gold["Gold<br/>business-ready Delta"]
        Quality["Metadata-driven quality gates"]
        Observe["Run events, metrics, alerts"]
        Jobs --> Runner --> Connectors --> Bronze --> Quality
        Quality --> Silver --> Quality
        Quality --> Gold
        Runner --> Observe
        Quality --> Observe
    end

    subgraph Consumers["Consumers"]
        BI["SQL and BI"]
        ML["Data science and ML"]
        Apps["Downstream data products"]
    end

    Bundle --> Jobs
    UC -. governs .-> Bronze
    UC -. governs .-> Silver
    UC -. governs .-> Gold
    Config --> Runner
    State <--> Runner
    Secrets -. credentials .-> Connectors
    Gold --> BI
    Gold --> ML
    Silver --> Apps
    Observe --> UC
```

### Architectural boundaries

- **Repository is the change and review boundary.** Framework code, tests,
  deployment definitions, and human-authored metadata are versioned together.
- **Metadata is declarative, not arbitrary executable code.** The framework
  interprets validated operations through an allowlisted component registry.
  Complex business transformations use reviewed, versioned files referenced by
  allowlisted `code_ref` values. Gold SQL is bound through registered input
  aliases and scalar parameters rather than embedded as SQL text in metadata.
- **Unity Catalog is the governance boundary.** Catalogs and schemas represent
  environment and data-domain boundaries as agreed by platform governance.
  Access is granted through identities and least-privilege permissions.
- **Delta tables are the durable data and operational state boundary.**
  Transactional tables hold pipeline state and audit records; Unity Catalog
  governs their access. Do not manipulate Delta files or transaction logs
  directly.
- **The Databricks job is the execution boundary.** A generic runner resolves
  a pipeline ID and a published metadata version, then invokes reusable
  framework components.

## 2. Component interaction

```mermaid
flowchart TD
    Trigger["Schedule, file arrival, or approved manual run"]
    Job["Lakeflow Job task"]
    Orchestrator["Pipeline Orchestrator"]
    Manager["Metadata Manager<br/>load, version, validate"]
    State["Run state and watermark store"]
    Factory["Source Connector Factory"]
    Extract["Data Extraction Engine"]
    Bronze["Bronze Processor"]
    Transform["Silver / Gold Transformation Engine"]
    DQ["Data Quality Engine"]
    Schema["Schema Evolution Manager"]
    Audit["Audit, Logging, and Monitoring"]
    Retry["Error Handling and Retry"]
    Tables["Unity Catalog Delta tables"]
    Alert["Databricks notifications / approved alert target"]

    Trigger --> Job --> Orchestrator
    Orchestrator --> Manager
    Manager --> State
    Manager --> Factory --> Extract --> Bronze
    Bronze --> Schema --> Tables
    Tables --> Transform --> DQ
    DQ -->|pass| Tables
    DQ -->|fail / quarantine| Audit
    Orchestrator --> Audit
    Extract --> Audit
    Transform --> Audit
    Orchestrator --> Retry
    Retry -->|retryable failure within policy| Orchestrator
    Retry -->|terminal failure| Audit --> Alert
    Tables --> State
```

### Component responsibilities

| Component | Responsibility and boundary |
|---|---|
| Metadata Manager | Resolve an active pipeline and immutable metadata version; validate references, dependencies, and supported options before work begins. |
| Pipeline Orchestrator | Coordinate stages, parameters, dependencies, outcomes, and restart boundaries. Delegate scheduling and task DAGs to Lakeflow Jobs where possible. |
| Source Connector Factory | Select an allowlisted connector by source type; resolve credential references through the approved identity/secret mechanism. |
| Data Extraction Engine | Implement source-specific reads and extraction modes; record source offsets or watermarks and extraction metrics. |
| Bronze Processor | Persist source-aligned data with ingestion/run provenance; apply only ingestion-required normalization. |
| Silver Transformation Engine | Apply typed mappings, standardization, deduplication, and approved business transformations. |
| Gold Processing Engine | Build curated, consumer-oriented facts, dimensions, aggregates, or data products. |
| Incremental Load Manager | Compute and persist safe progress boundaries; advance a watermark only after the corresponding write and required checks succeed. |
| CDC Processing Engine | Apply source change semantics and delete/update handling when the source provides a supported CDC contract. Do not infer CDC from a timestamp alone. |
| Data Quality Engine | Execute declarative, typed checks; record outcomes; route failures according to severity, threshold, and quarantine policy. |
| Schema Evolution Manager | Compare observed and approved schemas; enforce an explicit compatibility policy and surface breaking changes rather than silently accepting them. |
| Audit and Logging Manager | Emit structured run, stage, and quality events with correlation identifiers and safe error details. |
| Error Handling and Retry Manager | Classify transient versus permanent failures, apply bounded retry/backoff policies, and preserve idempotent restart behavior. |
| Pipeline Monitoring Module | Combine job/task status with framework metrics and audit tables; provide operational alerts and dashboards. |
| AI Agent Orchestrator | Provide bounded, permission-scoped agent workflows; log inputs, outputs, approvals, and actions without exposing secrets or unrestricted data. |

These are logical responsibilities, not a requirement for one Python class per
row. Phase 3 should combine or split modules based on testability and concrete
execution paths.

## 3. Metadata architecture

### Authoring, validation, and runtime publication

1. Engineers author pipeline configuration as YAML or JSON in Git alongside
   schemas and transformation code.
2. CI validates syntax, schema version, required fields, references, duplicate
   IDs, dependency cycles, allowed connector/operation names, and environment
   policy. It runs unit tests without connecting to production data.
3. A reviewed release publishes an immutable, versioned metadata snapshot to a
   governed Delta runtime registry; an environment assignment selects the
   active version. Git remains the authoring source of truth, and runtime state
   is stored separately. See the Phase 2 [metadata model](./metadata-model.md).
4. A job run pins both a code revision and metadata version. It fails before
   extraction if configuration is missing, invalid, inactive, or incompatible.
5. Runtime changes to metadata are not made implicitly by the job. A change
   follows the same review, validation, publication, and rollback process as
   code.

### Logical metadata domains

| Domain | Representative fields |
|---|---|
| Pipeline | `pipeline_id`, name, description, owner, active state, version, schedule/trigger reference, dependencies, execution sequence, timeout and retry policy. |
| Source | System, connector type, source object/path, database/schema, extraction strategy, format/options, credential reference, watermark or source offset. No secret values. |
| Target | Catalog, schema, table, Delta format, medallion layer, write mode, partitioning/clustering intent, retention and ownership tags. |
| Transformation | Ordered mapping rules, source/target types, filters, joins, aggregations, registered Silver operations, and allowlisted SQL-model references for reviewed Gold business logic. |
| Incremental and CDC | Load mode, key columns, watermark semantics, late-arriving-data policy, delete handling, checkpoint or offset strategy, merge behavior. |
| Quality | Rule ID/type, columns, parameters, severity, threshold, action (fail, warn, quarantine), and optional reference-data dependency. |
| Operational | Run ID, pipeline/version, code revision, job/task references, start/end timestamps, status, source/target counts, insert/update/reject counts, watermark before/after, and sanitized error summary. |

### Where each setting lives

Table settings are metadata and live in Git. They are never GitHub or Bundle
variables, so adding a table does not change the deployment workflow.

| Setting | Location |
|---|---|
| Table, keys, load mode, columns, landing subfolder, quality rules | Pipeline definition in `config/metadata/` |
| Catalog, schema, landing root, storage root, triggers | `config/environments/<target>.yaml` |
| Which tables run together | `config/load_groups/<group>.yaml` |
| Checkpoint, schema location, and progress table | Derived from the environment and pipeline ID |
| Values that change every run (batch file, batch ID) | Job run parameters |
| Databricks host and deployment credentials | GitHub environment |

The deployed job reads these files directly. The `pipeline_definitions` and
`pipeline_assignments` tables are designed but not used yet. Add them when
tables must be switched on or off without a deployment, or when the active
configuration must be queryable in SQL. CI should publish them from Git; do
not edit them by hand.

### Design rules

- Treat metadata as a versioned contract. Add a schema version and migration
  policy; do not make incompatible changes silently.
- Separate **definition** (desired pipeline) from **execution state** (run
  status, offsets, watermarks). Restrict write access to state independently.
- Use stable IDs and explicit dependency edges. Validate the DAG before
  execution and reject cycles.
- Keep credentials out of configuration. Store only secret or connection
  references and resolve them at run time under a least-privileged identity.
- Make writes and retries idempotent. Persist a watermark/checkpoint only when
  the data write and required quality gates have reached the defined success
  boundary.
- Record configuration and code versions with every run to support replay and
  audit. A replay must be explicit about whether it reuses or resets progress.
- Do not treat arbitrary SQL/Python expressions in metadata as safe. Prefer
  typed operation definitions with validation and an allowlist.
- Store rejected records only under an approved access, retention, and
  sensitive-data policy; avoid copying raw sensitive values into error logs.

## 4. AI agent architecture

```mermaid
flowchart LR
    User["Engineer / operator"]
    Router["AI Agent Orchestrator<br/>identity, scope, audit, approvals"]
    Context["Approved context provider<br/>metadata, docs, run summaries"]
    Metadata["Metadata Designer"]
    Generator["Pipeline Generator"]
    Quality["Data Quality Agent"]
    Performance["Performance Optimization Agent"]
    Troubleshooting["Monitoring and Troubleshooting Agent"]
    Docs["Documentation Agent"]
    Repo["Reviewed Git changes"]
    Ops["Production-impacting operation"]
    Human["Authorized human approval"]
    Log["Agent audit record"]

    User --> Router
    Router --> Context
    Context --> Metadata
    Context --> Generator
    Context --> Quality
    Context --> Performance
    Context --> Troubleshooting
    Context --> Docs
    Metadata --> Repo
    Generator --> Repo
    Docs --> Repo
    Quality --> User
    Performance --> User
    Troubleshooting --> User
    Router --> Log
    Router -->|propose action only| Ops
    Ops --> Human -->|approve / reject| Router
```

| Agent | Default capability | Guardrail |
|---|---|---|
| Metadata Designer | Draft and validate configuration against the metadata contract. | Cannot publish or activate a production pipeline. |
| Pipeline Generator | Propose code that reuses the framework and add tests in a branch/change for review. | Cannot deploy or run against production data. |
| Data Quality Agent | Suggest rules and explain failed checks from approved, minimized evidence. | Recommendations only; no automatic rule relaxation or data deletion. |
| Performance Optimization Agent | Analyze sanitized plans and metrics; recommend changes. | No automatic production compute or table changes. |
| Monitoring and Troubleshooting Agent | Summarize job/task status and sanitized logs; recommend bounded recovery. | No automatic rerun, checkpoint reset, or production mutation. |
| Documentation Agent | Draft technical documentation, configuration descriptions, and lineage summaries. | Generated claims must be grounded in repository/platform evidence and reviewed. |

Use explicit tool permissions per task, least-privileged service identities,
redaction/minimization of context, prompt/output logging consistent with policy,
and a human approval gate for any action that can deploy, trigger production
work, alter metadata or state, or modify governed data. Prefer recommendation
and pull-request workflows over autonomous mutation. The precise model hosting,
agent runtime, tool integration, retention, and evaluation approach must be
selected after security and platform constraints are known.

## 5. Recommended technology choices

| Concern | Recommendation | Notes / alternatives |
|---|---|---|
| Data processing | Python and PySpark on Databricks compute. | Keep reusable logic in importable Python modules; use notebooks mainly for exploration or user-facing workflows, not as the only home for core logic. |
| Storage and transactions | Delta Lake tables. | Use supported Spark/Delta APIs and platform-managed optimizations; avoid direct manipulation of table files. |
| Governance | Unity Catalog for governed tables, permissions, lineage, and discovery. | Exact catalog/schema layout, storage ownership, and identity model are platform decisions. |
| Orchestration | Lakeflow Jobs (also referred to as Databricks Workflows in the request) for task DAGs, triggers, retries, notifications, and run observability. | Use native job dependencies and task controls rather than reimplementing a scheduler in Python. Use one generic runner with explicit pipeline parameters for metadata-driven execution. |
| File ingestion | Evaluate Auto Loader for supported cloud object storage incremental file ingestion; use batch reads or other native ingestion options where more appropriate. | Choose only after source, latency, schema, and cloud details are confirmed. |
| CDC | Use source-provided change feeds/CDC contracts when available; use Delta Change Data Feed only for applicable Delta sources and after confirming retention/enablement semantics. | A watermark is not equivalent to CDC and does not inherently capture deletes. |
| Configuration | YAML/JSON in Git with a versioned schema and CI validation; publish immutable runtime snapshots if centralized runtime lookup is needed. | Keep secrets and mutable run-state out of source metadata. |
| Deployment | Declarative Automation Bundles, the current name for Databricks Asset Bundles, to define and deploy project resources. | Keep deployment targets/environment values explicit and secret-free. Confirm CLI and workspace compatibility. |
| CI/CD | GitHub Actions as the default repository-native option; Azure DevOps is a viable alternative if organizational standards require it. | Do not maintain two competing deployment pipelines without a concrete requirement. |
| Tests | pytest for pure-Python logic and metadata validation; Spark-aware tests for DataFrame behavior; controlled integration tests in a non-production Databricks environment. | Avoid requiring a live workspace for unit tests. |
| Observability | Lakeflow Jobs run/task UI and notifications, structured framework run tables, and Databricks system tables where available and authorized. | Avoid duplicating native job telemetry; add framework metrics for pipeline-level semantics. |
| AI development | GitHub Copilot and bounded specialized agents for reviewed changes, analysis, and documentation. | Production operation permissions and model/data governance require a separate security design. |

**Terminology note (November 2026):** Databricks documentation calls the
workflow product **Lakeflow Jobs** and the deployment tooling **Declarative
Automation Bundles**, formerly Databricks Asset Bundles. Existing terminology
may remain in some APIs, repositories, and team conventions; verify exact
commands and schemas against the selected CLI/platform version.

## 6. End-to-end execution flow

1. A Lakeflow Job is started by an approved schedule, supported file-arrival
   trigger, upstream task, or authorized manual request.
2. The generic runner receives a pipeline ID, environment, run parameters, and
   pinned metadata/code versions. It creates a correlation/run ID.
3. The Metadata Manager loads the active published snapshot and validates
   schema version, dependencies, source/target access references, supported
   operations, and policies. Invalid configuration stops before source reads.
4. The orchestrator loads the last successful watermark/checkpoint and
   determines the extraction window under the pipeline's defined semantics.
5. The connector obtains access through the approved identity and secret
   mechanism and extracts the source data. It records counts, source boundary,
   and safe provenance.
6. The Bronze processor writes source-aligned records to a governed Delta
   target with run/source provenance. The write strategy is idempotent for the
   selected load mode.
7. Schema checks compare observed and approved structure. Additive or
   incompatible changes follow the explicitly configured policy; unexpected
   breaking changes fail or quarantine rather than silently mutating contracts.
8. Silver transformations apply typed, ordered, reusable operations. Quality
   rules run at configured boundaries; failures are recorded and routed to
   fail, warn, or quarantine behavior.
9. Gold tasks run only after declared dependencies and quality gates succeed.
   Results are exposed through governed tables/views to downstream consumers.
10. The framework persists final counts, quality results, status, timings, code
    and metadata versions, and the committed source boundary. Progress is
    advanced only at the declared success boundary.
11. Lakeflow Jobs and framework telemetry surface run/task outcomes. Retryable
    failures use bounded retry policy; terminal failures alert operators with
    a correlation ID and sanitized diagnostic details.
12. Recovery is an explicit rerun or replay using recorded versions and
    boundaries. Checkpoint reset, backfill, or production data correction
    requires authorized approval.

### Failure and recovery semantics

- Distinguish configuration, authorization, source, transformation, quality,
  and transient infrastructure failures.
- Retry only failures classified as transient, with a bounded policy. Avoid
  nested unbounded retries in both the connector and job.
- Design each stage for idempotent retry or define a durable stage boundary
  before implementation.
- Do not advance progress on partial failure. Define exactly which successful
  writes and quality checks permit watermark/checkpoint commit in Phase 2.
- Preserve enough run metadata to diagnose and replay safely without logging
  secret material or unnecessary sensitive payloads.

## 7. Key architectural decisions and trade-offs

| Decision | Recommendation | Trade-off / question for Phase 2 |
|---|---|---|
| Metadata source of truth | Git-reviewed YAML/JSON; optionally publish immutable snapshots to governed Delta control tables for runtime. | Git gives review/history and portability; runtime tables simplify lookup and audit but introduce a publication/synchronization step. Confirm whether runtime editing is prohibited (recommended) and whether a control-plane table is needed. |
| One generic runner vs generated jobs | Generic runner and reusable operations; materialize job tasks only where operational isolation or dependency visibility requires it. | Fewer duplicated jobs and simpler rollout versus less per-pipeline visibility; job fan-out size and ownership should be validated with real workload counts. |
| Declarative vs custom transformations | Typed allowlisted operations for common patterns; reviewed Python/SQL modules for complex logic. | Declarative metadata is reusable and inspectable; an overly expressive DSL becomes a programming language with security and maintenance costs. |
| Watermark vs CDC | Use a watermark only for source semantics that guarantee adequate change capture; use a true CDC contract for deletes and change ordering. | Watermarks are simpler but can miss deletes, late updates, or same-timestamp changes without overlap/keys. CDC is richer but depends on source support and retention. |
| Bronze fidelity vs normalization | Preserve source meaning and provenance in Bronze; apply business conformance primarily in Silver. | Higher-fidelity history supports replay and audit but increases storage, retention, and sensitive-data obligations. |
| Failure policy | Fail fast on invalid metadata and breaking schemas; make quality outcomes configurable and explicit. | Strict contracts protect consumers but can delay pipelines; warning/quarantine paths need owners and SLAs to avoid silent data decay. |
| Native orchestration vs custom orchestration | Lakeflow Jobs owns scheduling, task DAG, retries, and notifications; framework owns metadata interpretation and data semantics. | Native orchestration reduces duplicate control logic; custom dynamic dispatch may need careful run-level observability and task-boundary design. |
| AI autonomy | Read/recommend by default; human-approved production actions with audit. | Approval adds operational latency but protects governed data and production stability. |
| CI/CD platform | GitHub Actions by default, Azure DevOps if required by organization. | Supporting both raises maintenance and drift; select one deployment authority. |

## 8. Phase 2 decisions required

Before designing the physical metadata schema and database tables, confirm:

1. Cloud provider and available Databricks workspace(s), Unity Catalog
   metastore, environments, and identity model.
2. Initial source systems and types, connectivity/networking, expected volumes,
   latency, and source guarantees for incremental extraction or CDC.
3. Initial data domains, target catalog/schema convention, data sensitivity,
   retention, and ownership model.
4. Whether metadata is Git-only at runtime or published to Delta control
   tables; who can approve, publish, and activate metadata.
5. Batch and streaming scope, expected pipeline/task scale, and scheduling or
   file-arrival requirements.
6. Initial load modes and exact watermark, late-arrival, replay, delete, and
   schema-evolution semantics.
7. CI/CD authority (GitHub Actions or Azure DevOps), deployment promotion
   model, and Databricks CLI/Bundle version constraints.
8. AI provider/runtime, approved context and tools, audit/retention policy, and
   which actions may be proposed versus executed after approval.

## References

- [Lakeflow Jobs](https://docs.databricks.com/aws/en/jobs/)
- [Declarative Automation Bundles](https://docs.databricks.com/aws/en/dev-tools/bundles/)
- [Unity Catalog](https://docs.databricks.com/aws/en/data-governance/unity-catalog/)
- [Delta Lake](https://docs.databricks.com/aws/en/delta/)
