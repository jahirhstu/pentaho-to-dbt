# Podcast series: From Pentaho ETL to dbt, Databricks, and Kafka

## Purpose and audience

Create a tutorial series for data engineers learning through this project. Each episode explains one topic in approximately two minutes, following the journey from understanding the legacy Pentaho ETL to implementing dbt transformations, running them on Databricks, and introducing Kafka ingestion.

Use the sales pipeline as the running example: sales records arrive, customer and product lookups enrich them, missing lookups cause parking, and valid records contribute to reporting summaries.

The first deliverable is this series outline. The next deliverable is a set of NotebookLM-ready scripts, written in episode order beginning with Episode 1.

## Episode sequence

| Episode | Title | Focus |
|---|---|---|
| 1 | Why this project exists | Introduce the migration goal, the original Pentaho pipeline, and the architecture being built toward. |
| 2 | Finding the real ETL logic | Explain how the reference Pentaho jobs and transformations invoke SQL Server stored procedures, and why the procedure contains the business logic to migrate. |
| 3 | Thinking in dbt models | Replace procedural steps with staging, intermediate, and reporting datasets; introduce `source()` and `ref()`. |
| 4 | Organizing the dbt project | Explain sources, models, macros, tests, schemas, and tags; identify Project 1 as the active reference conversion. |
| 5 | Cleaning and validating sales data | Standardize types, names, emails, and timestamps; identify missing customers and products. |
| 6 | Parking data instead of losing it | Retain sales with missing lookups, then resolve parking records when customers or products arrive. |
| 7 | Building enriched sales and reports | Explain customer/product enrichment, sales amount calculation, and summary marts. |
| 8 | Proving the migration works | Cover dbt data tests, controlled source snapshots, reconciliation, and intentional differences from legacy output. |
| 9 | Introducing Databricks | Explain its role in this implementation and introduce Delta tables, Unity Catalog, and the SQL warehouse. |
| 10 | Running dbt on Databricks | Walk through connection profiles, sample data, `dbt debug`, and the first `dbt build`. |
| 11 | Processing only affected sales | Explain incremental merges, changed sales and lookups, and preservation of unchanged rows' `loaded_at` values. |
| 12 | Watermarks: remembering what was processed | Introduce separate sales, customer, and product windows; explain `start < source_updated_at <= end` with a simple example. |
| 13 | Orchestrating a safe workflow | Explain `prepare_watermarks → dbt_build → advance_watermarks`; advance state only after models and tests succeed. |
| 14 | Failures, retries, and runner choices | Explain repair using the original window; compare the native dbt task with the optional Python notebook runner. |
| 15 | Managing Databricks jobs as code | Introduce bundles, environment settings, development deployment, and the paused schedule awaiting acceptance checks. |
| 16 | Why introduce Kafka? | Move beyond manual source snapshots; explain producers, topics, keys, partitions, and consumers in this project. |
| 17 | Generating reproducible Kafka events | Explain the Python synthetic producer, customer/product/sales contracts, stable event IDs, manifests, and replay. |
| 18 | Completing the ingestion-to-report journey | Describe planned consumer validation, durable upserts, duplicate handling, late-event safety, monitoring, and reporting. |

The sequence is a teaching progression. Databricks is already the execution target of the dbt implementation; Episodes 9–10 explain that platform after listeners understand the transformation design.

## Format for each two-minute script

Default to a friendly conversation between two hosts, using plain English. Target approximately 240–270 spoken words, then check the generated audio duration and trim or expand as needed. Word count is a drafting guide, not a guarantee of runtime.

| Time | Segment | Purpose |
|---|---|---|
| 0:00–0:15 | Hook | Introduce a practical question or problem. |
| 0:15–0:40 | Main concept | Explain the episode's single learning objective. |
| 0:40–1:35 | Project example | Walk through a concrete sales-pipeline scenario. |
| 1:35–1:50 | Takeaway | State what the listener should remember. |
| 1:50–2:00 | Next episode | Connect the lesson to the next topic. |

Keep the narration focused on behavior. Avoid reading long commands, SQL statements, file paths, or configuration blocks aloud. Introduce technical terms before using them repeatedly.

## NotebookLM preparation

Prepare each episode as a separate Markdown source document in this folder, using filenames such as `episode_01_why_this_project_exists.md`.

Each document should contain:

- The episode number, title, and learning objective.
- Production notes kept separate from the spoken dialogue.
- A complete two-host script, with speakers labeled consistently.
- Repository sources used to verify the technical claims.
- A short note identifying any feature described as planned or experimental.

Suggested generation instructions to accompany each episode:

> Create an approximately two-minute educational conversation between two hosts using this episode's script as the primary source. Follow the episode order and learning objective. Keep explanations brief, practical, and accessible to data engineers new to the project. Use the sales example provided. Preserve distinctions between implemented, experimental, and planned features. Do not invent deployment results, production readiness, or completed integrations. Avoid expanding into topics reserved for later episodes. Do not read production notes or source references aloud.

## Technical accuracy and review

- Ground scripts in repository code and documentation. Verify implementation claims against code; use the progress tracker for declared completion and pending work.
- Distinguish repository implementation, documented workspace verification, and future plans. Recheck status when writing each episode because the project continues to evolve.
- Describe Project 1 as the reference conversion; do not imply that all six project areas have been migrated.
- Present Kafka as an extension in progress. The producer exists; consumer-to-Databricks integration remains planned in the reviewed project outline.
- Explain that Kafka ingestion does not make dbt transformations continuously streaming.
- Explain the late-event watermark problem: fixed windows alone do not guarantee safe continuous ingestion or freeze the source tables during a run.
- Present monitoring, reporting, production promotion, and advanced orchestration according to their verified status rather than as completed capabilities.
- Use synthetic examples and exclude credentials, private workspace details, and proprietary data.
- Review the spoken script for one clear lesson, technical accuracy, continuity with neighboring episodes, and approximate runtime before generating final audio.

## Repository references

- [Project overview](../../README.md)
- [Project context](../../PROJECT_CONTEXT.md) — historical handoff; verify against current code and tracker.
- [Migration guide](../migration_guide.md)
- [Implementation progress](../steps.txt)
- [Model tests runbook](../model_tests_runbook.md)
- [Native task and notebook runner comparison](../dbt_runner_comparison.md)
- [Version 2 notebook workflow guide](../notebook_runner_v2.md)
- [Streaming scope and contracts](../step_19_1_streaming_scope_and_contracts.md)
- [Synthetic producer](../../streaming/producer/README.md)
