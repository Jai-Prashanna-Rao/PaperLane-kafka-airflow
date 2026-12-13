# Retail order analytics with Kafka and Airflow

[![Pipeline tests](https://github.com/Jai-Prashanna-Rao/retail-orders-kafka-airflow/actions/workflows/test.yml/badge.svg)](https://github.com/Jai-Prashanna-Rao/retail-orders-kafka-airflow/actions/workflows/test.yml)

**How much did each city sell today, even if the checkout system sent an order twice?** This project turns synthetic online orders into a daily sales report. Each reported order can be traced to a Kafka partition and offset. Bad messages stay available for investigation.

[Step-by-step build guide](docs/BUILD.md) · [AWS S3 setup](docs/S3.md) · [Example CSV](examples/daily_sales.csv)

```mermaid
flowchart LR
    P[Python checkout simulator] -->|order ID as key| K[Kafka orders.v1]
    subgraph A[Airflow micro-batch every 5 minutes]
        K --> B[(Bronze: raw messages)]
        B --> V{Validate}
        V -->|first valid ID| S[(Silver: orders)]
        V -->|bad or conflicting| Q[Quarantine]
        V -->|same order| D[Count duplicate]
        S --> G[(Gold: daily city sales)]
        G --> C{Reconcile}
    end
    C -->|pass| F[daily_sales.csv]
    F -. optional .-> O[Amazon S3]
```

Kafka receives individual events continuously while the producer runs. Airflow processes a bounded snapshot on each run. The local lab uses one Kafka broker, three partitions and a SQLite warehouse on a Docker volume. The Airflow metadata database is separate. All sample data is fictional.

## Run a first batch

Start Docker Desktop in Linux container mode. Use PowerShell, Bash or a terminal in VS Code. If you already have this folder, start at the build command inside it.

```sh
git clone https://github.com/Jai-Prashanna-Rao/retail-orders-kafka-airflow.git
cd retail-orders-kafka-airflow
docker compose build job
docker compose up -d --wait kafka
docker compose run --rm job seed
docker compose run --rm job run
docker compose run --rm job report
```

The `run` command executes the actual five-task Airflow DAG once via [dag.test()](https://airflow.apache.org/docs/apache-airflow/3.2.2/core-concepts/debug.html). This mode needs no running web server. The image contains Python 3.12, Airflow 3.2.2, kafka-python and boto3. Kafka runs in its own Apache Kafka 4.3.0 container.

### Expected on a fresh lab

**6 messages → 3 orders · 1 duplicate · 2 rejected · ₹2,500.00 in sales**

| Day (UTC) | City | Orders | Revenue (INR) |
| --- | --- | ---: | ---: |
| 2026-04-15 | Bengaluru | 1 | 750.50 |
| 2026-04-15 | Chennai | 2 | 1,749.50 |

The rejected records are broken JSON and a negative amount. Run `job run` again with no new data and the totals stay unchanged. Send the same six events again and the warehouse will contain 12 raw records, five duplicates, four rejects and the same three orders.

## Try the scheduler and UI

```sh
docker compose --profile ui up -d airflow
docker compose exec airflow cat /opt/airflow/simple_auth_manager_passwords.json.generated
```

Wait for startup. Open [Airflow on localhost](http://localhost:8081), use the local `admin` login from the command above, and keep the generated password private. The DAG starts paused. Enable **retail_orders**, then publish new orders from your terminal.

```sh
docker compose run --rm job stream --count 20 --delay 1
```

Trigger the DAG in the UI or wait for the next five-minute interval. Inspect **Graph** and the task logs. Run `docker compose run --rm job report` after success. On top of the original sample, these 20 orders bring the total to **23 orders and ₹4,737.50**. Pause the DAG before ending the demo. Use one execution mode at a time. Stop the UI service before using the one-shot runner again.

```sh
docker compose --profile ui stop airflow
docker compose --profile ui down
```

The named volumes preserve the orders, offsets and run history across shutdowns.

## Test and inspect

```sh
# Python 3.12+ on the host, no additional Python packages needed
python -m unittest discover -s tests -v

# Or use the built image
docker compose run --rm --entrypoint python job -m unittest discover -s tests -v

# Check the exact first batch on a clean lab, before adding other orders
docker compose run --rm --entrypoint python job scripts/verify_demo.py 1
```

## Design decisions

- **Reprocessing** uses a unique raw key of partition and offset. The next offset comes from the last committed raw record. An order ID protects the business totals if the same event is published at a new offset.
- **Data quality** checks accepted counts and every city/day aggregate before publication. A different amount under an existing order ID goes to quarantine.
- **Event time** is converted to UTC. A late order updates the original day. Revenue is stored in whole paise to avoid rounding errors.
- **Cloud path** uses a local CSV by default. [Enable S3](docs/S3.md) to publish only the verified summary to an existing bucket.
- **Scope** is an educational single-writer deployment. One broker has no redundancy. Full aggregate rebuilds work for small data. A larger installation could use managed Kafka, Airflow with a shared transactional warehouse, partitioned storage and incremental rebuilds. There is no claim of end-to-end exactly-once delivery.

See [the guide](docs/BUILD.md) for the event schema, code tour, replay lab, troubleshooting, Git workflow and a three-minute presentation.
