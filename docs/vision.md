# Planet Intelligence: Vision and Scope

Planet Intelligence is a shared data lakehouse for open scientific datasets. The initial platform
validates the architecture across two domains—**Wildlife** (species occurrences and conservation
status) and **Earth** (climate)—to answer a cross-domain question: *how does climate seasonality
relate to observed species activity across space and time?*

## Problem Statement

Open scientific datasets are distributed across separate institutions with incompatible schemas,
spatial resolutions, and quality standards. Combining them typically requires ad-hoc scripts that
cannot be reused. This project builds a modular medallion lakehouse where adding a new data source
requires only an ingestion adapter and domain quality rules on top of shared storage, table format,
and orchestration.

## Core Analytical Questions

1. How do observed species counts vary across regions and seasons in Vietnam?
2. Where are IUCN Red List threatened species (`CR`, `EN`, `VU`) concentrated spatially?
3. How do temperature and precipitation patterns relate to species observation seasonality?
4. How does data completeness and coordinate accuracy vary across contributing institutions?

## Scope

| Tier | Scope |
|---|---|
| **Committed** | Core lakehouse platform + Wildlife (GBIF, IUCN Red List) + Earth (climate) |
| **Stretch** | Ocean (OBIS): shares the Darwin Core standard with GBIF and reuses cleaning rules |
| **Future** | Astronomy: distinct scale and array formats, better suited to a dedicated repository |

**Out of scope for initial phases:** streaming (Kafka), Airbyte, Trino, or external catalog servers.
Infrastructure components are added only when a concrete workload requires them.

## Conceptual Architecture

```text
Sources (GBIF, IUCN, Climate) -> Bronze -> Silver (+ Quarantine) -> Gold (dbt) -> Dashboard
                       Airflow · PySpark · Apache Iceberg · MinIO · H3 · DuckDB
```

See [architecture.md](architecture.md) for the running implementation details.

## Delivery Phases

A phase is complete only when its pipeline **runs on real data, passes automated tests, and is documented**.

| Phase | Deliverables | Completion Criteria |
|---|---|---|
| 1. Core | Bronze GBIF (Vietnam), CI, shared ingestion protocol | Green DAGs, queryable Bronze Iceberg table, green CI |
| 2. Wildlife | Silver cleaning + H3 + border/taxonomy rules, IUCN Red List, dbt Gold + docs, dashboard, incremental | Quarantine audit table, dbt tests & docs passing, live dashboard, benchmarks |
| 3. Earth | Climate Bronze/Silver indexed by H3 and month, joined with Wildlife | Cross-domain seasonality mart and analysis |
| 4. Hardening | PostGIS serving, monitoring, Terraform + cloud object storage, live demo | Cloud deployment with cost guardrails and public demo |

Progress tracking: [roadmap.md](roadmap.md).

## Engineering Principles

- **Filter at the source** rather than scanning global snapshots for a single country.
- **Local-first** with Docker Compose; move to cloud infrastructure in Phase 4.
- **Validate on Vietnam first**, then scale geographically once rules and schemas stabilize.
- **No silent data loss:** route every rejected or duplicate record to a quarantine table with explicit reason codes.
- **Record measured numbers** immediately after each run and publish only verified results.

## Risks and Mitigations

| Risk | Mitigation |
|---|---|
| Climate source trade-offs (ERA5, NOAA, WorldClim differ in access and resolution) | Prototype and benchmark access patterns at the start of Phase 3 |
| Scope creep | Keep Ocean and Astronomy strictly outside committed deliverables |
| Confusing correlation with causation | Document sampling bias and observer effort alongside ecological patterns |
| Spatial sampling bias (higher density near cities and accessible parks) | Normalize by effort where possible; never equate raw observation count with true abundance |
| Local disk and RAM constraints | Run only active services, bound Spark heap/cores, and prune Docker build cache regularly |
