import argparse
import json
import subprocess
import sys
from pathlib import Path

from retail import stream, warehouse


def main():
    parser = argparse.ArgumentParser(description="Retail order pipeline")
    parser.add_argument("action", choices=["seed", "stream", "run", "report", "publish"])
    parser.add_argument("--count", type=int, default=20)
    parser.add_argument("--delay", type=float, default=1)
    args = parser.parse_args()
    if args.action == "seed":
        stream.produce()
    elif args.action == "stream":
        if not 1 <= args.count <= 100000 or args.delay < 0:
            parser.error("Use 1 to 100000 orders and a non-negative delay.")
        stream.produce(args.count, args.delay)
    elif args.action == "run":
        subprocess.run(["airflow", "db", "migrate"], check=True)
        dag = Path(__file__).resolve().parents[1] / "dags" / "retail_orders.py"
        subprocess.run([sys.executable, str(dag)], check=True)
    elif args.action == "publish":
        warehouse.check()
        print(warehouse.publish())
    else:
        print(json.dumps(warehouse.check(), indent=2))
        with warehouse.database() as db:
            for row in db.execute("SELECT reason,count(*) FROM quarantine GROUP BY reason"):
                print("Rejected:", *row)
        path = warehouse.ROOT / "daily_sales.csv"
        if path.exists():
            print(path.read_text(encoding="utf-8"))


if __name__ == "__main__":
    main()
