"""A scheduled, finite micro-batch of order events."""
from datetime import datetime, timedelta, timezone

from airflow.sdk import dag, task


@dag(
    dag_id="retail_orders",
    start_date=datetime(2026, 1, 1, tzinfo=timezone.utc),
    schedule="*/5 * * * *",
    catchup=False,
    max_active_runs=1,
    default_args={"retries": 2, "retry_delay": timedelta(seconds=20),
                  "execution_timeout": timedelta(minutes=3)},
    tags=["kafka", "retail"],
)
def pipeline():
    @task
    def ingest_kafka():
        from retail.stream import ingest
        return ingest()

    @task
    def validate_orders():
        from retail.warehouse import transform
        return transform()

    @task
    def aggregate_sales():
        from retail.warehouse import aggregate
        return aggregate()

    @task
    def check_quality():
        from retail.warehouse import check
        return check()

    @task
    def publish_sales():
        from retail.warehouse import publish
        return publish()

    ingest_kafka() >> validate_orders() >> aggregate_sales() >> check_quality() >> publish_sales()


retail_orders = pipeline()

if __name__ == "__main__":
    result = retail_orders.test()
    if result.state != "success":
        raise SystemExit(f"DAG finished with {result.state}")
