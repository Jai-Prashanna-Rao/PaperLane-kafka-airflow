# Paperlane Stationery — Live Order Processing with Kafka and Airflow

[Place a guest order on Firebase](https://paperlane-orders-jpr.web.app/) · [Connect Firestore to Kafka](docs/HOSTING.md)

For an independent cloud copy of Kafka and Airflow, see the [single-server setup](docs/ALWAYS-ON.md). The public checkout works independently of either analytics service.

The hosted shop saves fictional orders in Firestore and shows the 25 most recent purchases, even when the presenter’s laptop is off. Start **Start-Analytics.cmd** on the configured Windows machine to forward saved orders to Kafka and run Airflow locally. The public shop needs no trainer link.

[![Pipeline tests](https://github.com/Jai-Prashanna-Rao/PaperLane-kafka-airflow/actions/workflows/test.yml/badge.svg)](https://github.com/Jai-Prashanna-Rao/PaperLane-kafka-airflow/actions/workflows/test.yml)

Place a notebook order in a browser, watch it arrive in the live order register, then trace the same sale into Airflow's daily revenue report. Paperlane is a local training store with a three-product catalogue and prices in Indian rupees. Checkout uses a fictional alias and collects no payment.

[Storefront demo and Google Sheets setup](docs/PAPERLANE.md) · [Pipeline build guide](docs/BUILD.md) · [AWS S3 setup](docs/S3.md) · [Example CSV](examples/daily_sales.csv)

```mermaid
flowchart LR
    H[Firebase Hosting] --> DBO[Firestore guest orders]
    DBO --> I[Local importer every 30 seconds]
    I --> K
    W[Local storefront] --> API[FastAPI checkout]
    API -->|order ID as key| K[Kafka orders.v1]
    P[CLI sample producer] --> K
    K --> L[Continuous Python consumer]
    L --> R[(Live stationery order register)]
    R -. optional sync .-> T[Google Sheets]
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

## Demonstrate a storefront order

Start Docker Desktop in Linux container mode. If you have already opened the project folder, start at the build command.

```sh
git clone https://github.com/Jai-Prashanna-Rao/PaperLane-kafka-airflow.git
cd PaperLane-kafka-airflow
docker compose build job
docker compose --profile shop --profile ui up -d
```

1. Open the [Paperlane storefront](http://localhost:8090). Choose **Field Notes**, quantity **2**, city **Chennai** and enter a fictional customer alias. The total is **₹298.00**.
2. Click **Place demo order**. Match the partition and offset on your receipt to the row in the live register. The page refreshes the register every three seconds.
3. Open [Airflow](http://localhost:8081), enable and trigger `retail_orders`, then run `docker compose run --rm job report` after the run succeeds. On an otherwise idle lab this adds **one order and ₹298.00** to Chennai's UTC-day sales. The username is `admin`. Retrieve the generated password privately with `docker compose exec airflow cat /opt/airflow/simple_auth_manager_passwords.json.generated`.
4. Connect a dedicated Google Sheet to demonstrate the same register in the cloud. The local demo runs without credentials. [Setup and demo notes](docs/PAPERLANE.md)

The browser, FastAPI, Kafka and spreadsheet workflow was inspired by [Ragavan-coder's e-commerce training project](https://github.com/Ragavan-coder/kafka_ecommerce_project). Paperlane has its own catalogue, interface and implementation.

## Run the synthetic batch exercise

Use a separate Compose project for the fixed six-message example so prior website orders stay in their own lab. Open a fresh PowerShell window in the repository folder.

```powershell
$env:COMPOSE_PROJECT_NAME = "retail-practice"
docker compose build job
docker compose up -d --wait kafka
docker compose run --rm job seed
docker compose run --rm job run
docker compose run --rm job report
docker compose down
```

Close the practice terminal to return to the main lab in your original window.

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
docker compose --profile shop --profile ui down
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
