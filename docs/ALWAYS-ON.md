# Running the Firebase pipeline on one small server

The optional cloud worker uses an amd64 Airflow 3.2.2 image. It starts a private Kafka broker with three order partitions, the Firestore importer, the live register, an Airflow DAG processor, scheduler and loopback-only execution API. The guest storefront stays on Firebase Hosting. No Firebase admin key, AWS keys, Google Sheets credentials or local customer records are copied.

**Scope.** This worker processes the public Firestore guest collection only. The optional FastAPI trainer sessions still belong to the laptop. The hosted container and laptop keep separate warehouses. Their totals overlap, so never add the two reports together. Stop the laptop importer to conserve Firebase reads once the cloud instance is healthy.

## Setup

1. Use a free Altare team with an unused server slot, at least 3072 MB of memory, 120% CPU and 10240 MB of available storage. Keep usage billing disabled. Check the [current plan](https://altare.gg/en/help/getting-started/free-package) and [Docker app documentation](https://docs.altare.gg/apps/docker) before deploying.
2. Sign in with the [official CLI](https://docs.altare.gg/cli) using `altr login`. Keep your token private. Run `altr teams`, `altr servers` and `altr server locations` to check the team and region.
3. From the published Git checkout, run `./scripts/deploy-altare.ps1 -Team TEAM_ID -Location REGION` in PowerShell to print the settings. The command pins the Airflow image and the Git commit, so publish all changes first.
4. Create one Docker app using those settings in the console or add `-Create` once to the script. Set the persistent data folder to `/opt/airflow/paperlane` in the image settings before redeploying. Disable automatic image updates. Only port 8095 should be public. Never expose 8080, 9092 or 9093.
5. Allow several minutes for initial downloads and setup. Check the app logs, then visit the app's HTTPS address at `/health`. The response shows broker and execution API connectivity, the accepted order count and report age in seconds after the first publish. A listening port alone cannot confirm workflow success.
6. Submit a synthetic order on the [public site](https://paperlane-orders-jpr.web.app/) while local Docker is off. Look for its short ID in the server logs within about 30 seconds. Wait for the five-minute schedule, check that the Airflow run succeeded and match the increase in the health endpoint count. The CSV is under `warehouse/daily_sales.csv` inside the data folder.

The free service is shared and availability can change. Watch disk space, workflow logs, report age and Firestore reads. The server bounds Kafka retention and rotates old Airflow task logs. The SQLite metadata and sales history still grow. Back up the data folder before replacement. A fresh, empty folder replays public orders from Firestore and rebuilds the warehouse. Keep the Kafka log, ingestion cursor and databases together. Never reuse a cursor after losing the corresponding Kafka history.
