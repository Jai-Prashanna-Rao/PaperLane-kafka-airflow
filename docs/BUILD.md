# Build and explain the pipeline

For the Paperlane checkout, continuous consumer and spreadsheet demo, start with [the storefront walkthrough](PAPERLANE.md). The exercises below use the synthetic producer to study the Airflow analytics path independently.

Use this as a practical course. The finished code is in the repo. Work through one stage at a time and predict the result before you run each command. All commands work in PowerShell from the repository root.

## 1. Define the business question

A checkout service can retry after a network delay. Finance needs the number of distinct paid orders and sales by city and UTC day. Repeated messages must never double revenue. A bad message should be retained so someone can explain why it was excluded.

One event represents one immutable paid order. Refunds and updates would need their own event types.

```json
{
  "version": 1,
  "order_id": "demo-1",
  "ordered_at": "2026-04-15T10:00:00+05:30",
  "city": "Chennai",
  "amount_paise": 125000
}
```

This is ₹1,250.00 because 100 paise equals one rupee. The timestamp converts to 04:30 UTC. The contract accepts a positive integer up to 100,000,000 paise, an ID of 1–64 letters, digits, underscores or hyphens, an English city name up to 50 characters with spaces, and a timestamp with a time zone. The city validator is intentionally narrow for this sample.

## 2. Isolate your lab

Start Docker Desktop. Open the project folder in VS Code and select Terminal → New Terminal.

```powershell
docker version
docker compose version
docker compose config --quiet
docker compose build job
docker compose up -d --wait kafka
docker compose ps
```

Look for a healthy broker. In [compose.yaml](../compose.yaml), follow the `kafka`, `job` and `airflow` services. The first runs the broker. The second starts a temporary client each time you run a command. The third runs the optional UI and scheduler. The client and scheduler share the same image, network and lab volume. Kafka keeps its own volume.

**Already have a populated lab?** Inspect it with `docker compose run --rm job report`. To follow the first-run exercise independently, first run `$env:COMPOSE_PROJECT_NAME = "retail-practice"` in a new PowerShell window. This creates separate volumes. Use the CLI exercises only while another lab owns port 8081. Close the window after running `docker compose --profile ui down` there. Your original lab remains available.

## 3. Build the producer

Read [retail/stream.py](../retail/stream.py) in this order.

1. `order()` constructs a dictionary and `samples()` builds six messages.
2. `create_topic()` asks Kafka for three partitions and one replica. One replica fits a single broker. This lab has no failover.
3. `produce()` encodes the ID as the key and JSON as the value, then prints the broker acknowledgement. Repeated keys go to the same partition while the partition count stays fixed. Offsets increase independently within each partition.

```powershell
docker compose run --rm job seed
docker compose exec kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka:9092 --describe --topic orders.v1
```

Expect six acknowledgements, each with a partition and offset. To inspect the messages in a seeded topic, use a separate console reader.

```powershell
docker compose exec -T kafka /opt/kafka/bin/kafka-console-consumer.sh --bootstrap-server kafka:9092 --topic orders.v1 --from-beginning --max-messages 6 --timeout-ms 15000 --formatter-property print.key=true --formatter-property print.partition=true --formatter-property print.offset=true
```

The broken JSON is intentional. Reading it here does not change the warehouse checkpoints. Find both rows with key `demo-1`. In the fresh lab they share partition 1 and have offsets 0 and 1. They represent two Kafka records but only one paid order. The order in which the console prints different partitions may vary.

## 4. Build the consumer and storage layers

Read `ingest()` and [retail/warehouse.py](../retail/warehouse.py). On paper, draw a partition with offsets 0, 1 and 2. If the largest stored offset is 1, the next read starts at 2.

| Layer | Record identity | Purpose |
| --- | --- | --- |
| Bronze | partition + offset | Preserve the original bytes, status and rejection reason |
| Silver | order ID | Keep one normalized valid sale and its source coordinates |
| Quarantine | a view of rejected bronze rows | Explain malformed or conflicting messages |
| Gold | UTC day + city | Count orders and sum revenue |

The consumer assigns all partitions directly. It reads up to 1,000 offsets per partition toward the end observed at startup and then exits. Newer events wait for the next run. No Kafka group offsets are committed. SQLite stores the raw messages and the checkpoint together because the checkpoint is calculated from those same rows.

- A failure before the raw transaction commits leaves the previous checkpoint in place.
- A failure after commit leaves pending rows for the next transform.
- If the same ID arrives again at another offset, identical normalized data is counted as a duplicate. A conflicting value is quarantined.
- This assumes a fixed, append-only topic and retained raw history. Never truncate bronze or recreate the topic independently. The job fails when a checkpoint is outside Kafka's retained range. A recreated topic with overlapping offsets could evade that check.

## 5. Orchestrate the work with Airflow

Open [dags/retail_orders.py](../dags/retail_orders.py). A DAG is a directed acyclic graph. Here each task waits for the previous one to succeed.

| Task | What to check in the first run |
| --- | --- |
| `ingest_kafka` | 6 new raw rows |
| `validate_orders` | 3 accepted, 1 duplicate, 2 rejected |
| `aggregate_sales` | 2 city and day combinations |
| `check_quality` | 250000 paise across 3 accepted orders |
| `publish_sales` | A local CSV path or an S3 URI |

```powershell
docker compose run --rm job run
docker compose run --rm job report
docker compose run --rm --entrypoint python job scripts/verify_demo.py 1
```

The last command compares both the metrics and the CSV with known answers. Follow the [UI walkthrough](../README.md#try-the-scheduler-and-ui) to use the real scheduler. It runs every five minutes when enabled. `catchup=False` avoids creating a run for each historical interval. `max_active_runs=1` protects the single writer. Scheduled tasks get two retries, spaced 20 seconds apart. Only counts and paths pass through Airflow task results.

## 6. Trace an order with SQL

Open an interactive Python session in the image.

```powershell
docker compose run --rm --entrypoint python job
```

Paste these lines one at a time.

```python
import os, sqlite3
db = sqlite3.connect(os.path.join(os.environ["RETAIL_DIR"], "orders.db"))
print(db.execute("SELECT status, count(*) FROM bronze GROUP BY status").fetchall())
print(db.execute("SELECT order_id, partition_id, kafka_offset FROM silver ORDER BY order_id").fetchall())
print(db.execute("SELECT reason, payload FROM quarantine LIMIT 5").fetchall())
print(db.execute("SELECT city, sum(amount_paise) FROM silver GROUP BY city").fetchall())
db.close()
exit()
```

Compare the silver partition and offset with a producer acknowledgement. Check Chennai by hand. ₹1,250.00 plus ₹499.50 gives ₹1,749.50. Add Bengaluru's ₹750.50 and the grand total is ₹2,500.00.

To keep a CSV outside Docker, run the following in PowerShell.

```powershell
New-Item -ItemType Directory -Force output
docker compose run --rm --no-deps --entrypoint cat -T job /opt/airflow/retail/daily_sales.csv | Set-Content -Encoding utf8 output/daily_sales.csv
```

## 7. Demonstrate retries and late data

Use CLI mode with the UI stopped. Start with only the original six messages.

```powershell
docker compose run --rm job run
docker compose run --rm job report
docker compose run --rm job seed
docker compose run --rm job run
docker compose run --rm --entrypoint python job scripts/verify_demo.py 2
```

| Scenario | Raw | Unique | Duplicate | Rejected | Sales |
| --- | ---: | ---: | ---: | ---: | ---: |
| First delivery | 6 | 3 | 1 | 2 | ₹2,500.00 |
| Retry without new messages | 6 | 3 | 1 | 2 | ₹2,500.00 |
| Same messages sent again | 12 | 3 | 5 | 4 | ₹2,500.00 |

Now read `test_late_arrival_and_utc_boundary` in [the tests](../tests/test_pipeline.py). The 01:00 order in India belongs to the previous UTC day. Rebuilding the summary handles late arrivals. The test for a damaged summary shows how a failed quality check blocks publication.

## 8. Add cloud delivery

Follow [the optional S3 lab](S3.md). The pipeline is fully demonstrable offline after the image build. For a deployed version, replace the local order database with a shared database, use private broker connections and a role scoped to the output prefix, and alert on old checkpoints, high reject rates and missed schedules.

## 9. Make a change of your own

Create a feature branch. A useful first exercise is to add the average order value for each city. Calculate it from revenue divided by the number of accepted orders. Start with a test for Chennai, where the expected value is ₹874.75. Then update the CSV writer, integration test, sample file and README together.

```powershell
git switch -c feature/average-order-value
python -m unittest discover -s tests -v
docker compose build job
git status --short
git add retail/warehouse.py tests/test_pipeline.py scripts/verify_demo.py examples/daily_sales.csv README.md
git diff --cached
git commit -m "Report average order value by city"
git push -u origin feature/average-order-value
```

Run the Git commands after you make the changes and the tests pass. Sign in through Git Credential Manager if prompted. Open a pull request in your repository and review the Actions results. Never stage generated passwords, real customer data, employer material or credentials.

## Troubleshooting

| Symptom | First check |
| --- | --- |
| Docker cannot connect | Start Docker Desktop, wait for Linux containers and rerun `docker version`. |
| Kafka unavailable | Run `docker compose logs --tail 60 kafka` and wait for healthy status. Use `kafka:9092` inside Compose. |
| UI unavailable | Run `docker compose --profile ui ps` and wait for [health](http://localhost:8081/api/v2/monitor/health). If 8081 is busy, change only the host port in Compose. |
| No automatic run | Enable the paused DAG. Look at its next run and check the scheduler heartbeat. |
| Local changes missing | Rebuild with `docker compose build job` and recreate the UI with `docker compose --profile ui up -d airflow`. |
| Memory pressure | Stop this lab's UI and use the one-shot CLI. Check `docker stats --no-stream`. |
| Totals differ | Inspect the raw counts. Previous runs persist in the volumes. Use a separate Compose project for a clean exercise. |
| Missing Kafka history | Stop ingestion and investigate retention or volume loss. Recover from a matching backup or use a fresh independent lab. |

## Three-minute review

1. **First 30 seconds** — Show the question and event schema. Explain why a duplicate order matters.
2. **Next 45 seconds** — Show Kafka acknowledgements. Explain keys, partitions and offsets.
3. **Next 60 seconds** — Open the Airflow graph. Show the five successful tasks and the rejected records.
4. **Final 45 seconds** — Compare the first and replay totals. Show the CSV and identify what would change for a cloud deployment.

## Suggested twelve-week learning plan

| Weeks | Build milestone | Evidence to keep |
| --- | --- | --- |
| 1–2 | Docker, Git, Python and the event contract | Explain an event and start Kafka |
| 3–4 | Producer, partitions and acknowledgements | Trace an order to its offset |
| 5–6 | Consumer, raw storage and validation | SQL results for valid and bad events |
| 7–8 | Airflow DAG, retries and scheduling | Successful run and graph |
| 9–10 | Replays, late events, automated tests and optional S3 | Test output and reconciled CSV |
| 11–12 | Personal enhancement, code review and presentation | Merged change and recorded demo |

Use the schedule as a study guide. Check your training submission deadline separately.
