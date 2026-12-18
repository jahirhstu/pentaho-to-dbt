# Step 19.3 — Install and run the Python producer on Ubuntu

This guide installs the synthetic-data producer on the **same Ubuntu VM as the
Kafka broker**. It follows the producer design in
[Step 19.3](step_19_3_python_synthetic_producer.md). The producer is an
offline-capable Python application and does not connect to Databricks or dbt.

## 1. Prerequisites

The Ubuntu VM must have Kafka running from
[Step 19.2](step_19_2_local_kafka_ubuntu.md).

Confirm these prerequisites before installation:

```bash
python3 --version
sudo systemctl status kafka --no-pager
/opt/kafka/bin/kafka-topics.sh \
  --bootstrap-server localhost:9092 --list
```

Use Python 3.11 or newer. If `python3 -m venv` is unavailable, install it:

```bash
sudo apt update
sudo apt install -y python3 python3-venv python3-pip build-essential
```

Confirm the three topics exist:

```text
pentaho.project1.customer.v1
pentaho.project1.product.v1
pentaho.project1.sales.v1
```

Do not publish until all required topics are present. The producer disables
automatic topic creation.

## 2. Put the producer on the Ubuntu host

From an existing VM checkout, update the repository and enter the producer:

```bash
cd ~/pentaho-to-dbt
git pull --ff-only
cd streaming/producer
```

If the repository is not already present, clone it and enter the producer:

```bash
git clone <repository-url> ~/pentaho-to-dbt
cd ~/pentaho-to-dbt/streaming/producer
```

Replace `<repository-url>` only at this step. Do not commit credentials,
private repository configuration, or generated run directories.

## 3. Create the application virtual environment

Create an isolated environment inside the producer project:

```bash
python3 -m venv .venv
source .venv/bin/activate
python -m pip install --upgrade pip
```

The project root ignore rules exclude `.venv/`, so the environment does not
become part of Git.

Install the exact locked dependencies:

```bash
python -m pip install -r requirements-dev.lock
python -m pip install --no-deps -e .
```

The second command installs this producer package without allowing pip to
replace the lock versions.

Verify the CLI and environment:

```bash
python -m synthetic_producer --help
python --version
python -m pip freeze
```

Record the Python and package versions for the Step 19.3 completion evidence.

### Ubuntu dependency troubleshooting

If `confluent-kafka` cannot build or import, check that the Ubuntu image has
working wheels or native build prerequisites:

```bash
python -m pip show confluent-kafka Faker pytest
sudo apt install -y librdkafka-dev
python -m pip install --force-reinstall confluent-kafka==2.12.2
```

Installing `librdkafka-dev` is only needed when the selected Python/platform
must compile the client. Do not change the pinned versions without replacing
and testing the lock files.

## 4. Configure local references and ownership

The checked-in example files are not live evidence. Before generation:

1. Verify region and store IDs with the read-only queries in
   [Step 19.1](../step_19_1_streaming_scope_and_contracts.md).
2. Inspect the deployed job pipeline name and current control-table state.
3. Capture each entity's persisted watermark and source maximum.
4. Reserve a producer allocation that does not overlap existing or other
   producer allocations.

Create local copies of the three example files:

```bash
cp config/references.example.json config/references.local.json
cp config/allocations.example.json config/allocations.local.json
cp config/scenario.example.json config/scenario.local.json
```

Edit the local copies. Keep the values only in local or explicitly approved
fixtures:

- `references.local.json`: verified region and store IDs.
- `allocations.local.json`: one producer identity and disjoint ID ranges.
- `scenario.local.json`: seed, locale, counts, captured bounds, fixed mutation
  base, fixed production timestamp, sales date, and references to the two local
  files.

The example allocation is only a proposal. Before use, check it against source
IDs and other reservations. Only one active writer may use an allocation.

Update `scenario.local.json` so the file paths point to local copies:

```json
{
  "references_file": "config/references.local.json",
  "allocation_file": "config/allocations.local.json"
}
```

The local file names are intentionally excluded from normal Git output if they
contain deployment-specific data, but do not add secrets to them: this producer
does not need credentials.

## 5. Run offline tests and contract checks

Run the tests before starting Kafka verification:

```bash
python -m pytest tests -q
```

Generation must work without Kafka:

```bash
python -m synthetic_producer generate \
  --config config/scenario.local.json \
  --output runs/baseline-001
```

Inspect the immutable artifacts:

```bash
find runs/baseline-001 -maxdepth 1 -type f -printf '%f\n'
sha256sum runs/baseline-001/events.jsonl
cat runs/baseline-001/manifest.json
```

Expected files are:

- `events.jsonl`
- `manifest.json`

The directory must not already exist for generation. Re-run only with a new
output directory or a deliberately retained replay directory.

For exact replay, publish the same directory again. Do not regenerate it
unless the scenario intentionally requires new mutations or IDs.

## 6. Verify Kafka and capture end offsets

Start or confirm the broker:

```bash
sudo systemctl status kafka --no-pager
/opt/kafka/bin/kafka-topics.sh \
  --bootstrap-server localhost:9092 --list
```

Capture the current end offsets before publishing. This is useful because
verification must not consume from the future ingestion consumer group's offset.

One Kafka shell can display broker topic details and another shell can run a
temporary `kafka-console-consumer.sh` verification group. A practical
verification command uses explicit offsets only after reading end-offset output
for the three topics:

```bash
/opt/kafka/bin/kafka-get-offsets.sh \
  --bootstrap-server localhost:9092 \
  --topic pentaho.project1.customer.v1

/opt/kafka/bin/kafka-get-offsets.sh \
  --bootstrap-server localhost:9092 \
  --topic pentaho.project1.product.v1

/opt/kafka/bin/kafka-get-offsets.sh \
  --bootstrap-server localhost:9092 \
  --topic pentaho.project1.sales.v1
```

`kafka-get-offsets.sh` reports the end offset for the current topic and partition.
Record these offsets with the delivery evidence.

## 7. Publish the baseline

Publish with a bounded event rate:

```bash
python -m synthetic_producer publish \
  --run-dir runs/baseline-001 \
  --bootstrap-server localhost:9092 \
  --max-events-per-second 10
```

The implementation CLI currently requires `--bootstrap-servers` with the
plural spelling. Use:

```bash
python -m synthetic_producer publish \
  --run-dir runs/baseline-001 \
  --bootstrap-servers localhost:9092 \
  --max-events-per-second 10
```

The publisher verifies:

- the run directory and manifest are present,
- the event-file SHA-256 matches the manifest,
- keys match payload business IDs,
- topic/entity names agree,
- exact v1 contracts pass,
- all expected events receive delivery callbacks,
- no application failure or unresolved record remains.

A successful `produce()` call is not the completion criterion. Inspect
`delivery-attempt-<id>.jsonl` and
`delivery-summary-<id>.json` in the run directory after publication.

## 8. Read the delivered records

Use a separate temporary verification consumer group. Do not use or alter the
future ingestion application's committed consumer-group offsets.

Example consumer commands start from the beginning of the topic, so use Kafka
inspection tooling or a small Python utility to filter to the recorded scenario
and captured start positions. For a quick textual check:

```bash
/opt/kafka/bin/kafka-console-consumer.sh \
  --bootstrap-server localhost:9092 \
  --topic pentaho.project1.customer.v1 \
  --group step-19-3-verification-customer \
  --from-beginning
```

Stop it after a bounded observation period with `Ctrl-C`. Repeat for product and
sales. Filter output to the scenario event IDs and verify that:

- topic and key agree,
- JSON value exactly matches `events.jsonl`,
- partition and offset match broker delivery evidence,
- record multiplicities match the manifest,
- replay uses unchanged event IDs and bytes.

Do not create or manually advance future ingestion consumer groups as part of
this producer-only verification.

## 9. Replay and failure checks

Replay the immutable run directory:

```bash
python -m synthetic_producer publish \
  --run-dir runs/baseline-001 \
  --bootstrap-servers localhost:9092 \
  --max-events-per-second 10
```

Replay deliberately sends duplicate event IDs. The delivery callback creates a
new attempt report; it must not alter `events.jsonl` or `manifest.json`.

To test bounded broker failure, stop Kafka:

```bash
sudo systemctl stop kafka
```

Start a small publish attempt with the existing run directory and a short
process timeout. It must exit nonzero or remain bounded by the configured
queue and delivery deadlines. Confirm the run artifacts remain present.

Restart Kafka and replay:

```bash
sudo systemctl start kafka
sudo systemctl status kafka --no-pager
python -m synthetic_producer publish \
  --run-dir runs/baseline-001 \
  --bootstrap-servers localhost:9092 \
  --max-events-per-second 10
```

Do not delete the topics or reset source tables during cleanup.

## 10. Repeat for two independent producers

Create a second allocation and scenario with disjoint customer, product, and
sales ranges. Publish it as a separate run directory. Verify that:

- stable IDs do not overlap,
- codes remain stable and unique,
- both producer identities are recorded,
- baseline and replay event IDs remain unchanged,
- the single-partition topics contain both producer allocations.

Two producers do not provide topic-level parallelism because this setup has one
partition per topic.

## 11. Cleanup

Deactivate the Python environment at the end of a shell session:

```bash
deactivate
```

Retain only deliberate replay artifacts under `runs/`; this directory is
ignored by Git. Remove disposable run directories only when they are no longer
needed for replay or audit:

```bash
rm -rf runs/<disposable-run>
```

Do not remove shared Kafka topics, reset KRaft storage, or stop source data
workflow tables as cleanup.

## 12. Completion evidence

Record the following before marking Step 19.3 done:

- Ubuntu OS and Python versions,
- installed package versions,
- Git revision,
- verified reference IDs,
- producer allocation and scenario IDs,
- captured watermark/source bounds,
- offline test result,
- Kafka topic names and end-offset captures,
- baseline delivery and replay attempt IDs,
- partition/offset evidence,
- broker-failure result and successful replay evidence,
- any unresolved issues.

The producer package should contain no Databricks credentials or direct source
writes. Kafka acknowledgements alone do not prove Databricks ingestion or dbt
completion.
