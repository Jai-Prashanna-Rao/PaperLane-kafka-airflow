# Paperlane Stationery demo

**Two Field Notes notebooks at ₹149 each create one order worth ₹298.** Use this example to explain the difference between capturing a purchase immediately and reporting on sales every five minutes.

## Start the store

Open PowerShell in the repository. Start Docker Desktop in Linux container mode.

```powershell
docker compose build job
docker compose --profile shop --profile ui up -d
docker compose --profile shop --profile ui ps
```

Open [the checkout](http://localhost:8090) and [the Airflow dashboard](http://localhost:8081). The [interactive FastAPI docs](http://localhost:8090/docs) describe the API. Read the initial warehouse report with `docker compose run --rm job report` and note the order count and revenue.

## Give a three-minute demonstration

| Time | Show | Explain |
| --- | --- | --- |
| 0:00–0:45 | Select Field Notes, quantity 2 and Chennai. Enter the fictional alias Asha and submit. | FastAPI validates the fields, looks up the catalogue price and publishes to Kafka with the order ID as its key. |
| 0:45–1:15 | Point to the receipt, then its matching row in the live register. | The receipt proves Kafka acknowledged a write. The separate consumer's row proves downstream processing took place. |
| 1:15–2:15 | Enable and trigger `retail_orders` in Airflow. Open its task graph. | Airflow reads the same topic independently. It lands raw events, validates and deduplicates orders, aggregates sales by UTC date and city, checks totals and publishes CSV. |
| 2:15–3:00 | Run the report command again. Compare the Chennai total before and after. If connected, show the spreadsheet row. | The order adds ₹298 to sales. The Kafka coordinates link checkout, register and raw analytics data. |

Retrieve the local Airflow admin password privately with `docker compose exec airflow cat /opt/airflow/simple_auth_manager_passwords.json.generated`. The local web register shows the latest 25 valid website orders. The CLI sample generator sends generic retail events for Airflow's separate replay exercise.

## Follow the code

| Code | Responsibility |
| --- | --- |
| [web](../web) | Product selection, quantity, checkout receipt and register refresh |
| [storefront.py](../retail/storefront.py) | `GET /api/catalog`, `POST /order` and `GET /api/orders` |
| [shop.py](../retail/shop.py) | Server-side prices, stable checkout events and persistent order register |
| [register.py](../retail/register.py) | Continuous Kafka consumer group `paperlane-live-register-v1` |
| [sheets.py](../retail/sheets.py) | Write pending rows to Google Sheets and checkpoint confirmed writes |
| [retail_orders.py](../dags/retail_orders.py) | Scheduled analytics DAG |

The storefront saves a checkout ID for a pending request. A retry with the same details reuses the original price and time. A response can get lost after Kafka accepts a message, so a retry can publish a second Kafka record. The live register and Airflow each count the order ID once. Reusing an ID with changed checkout details returns HTTP 409.

The live consumer commits Kafka offsets after the local register transaction succeeds. Airflow stores its own offsets with its raw messages. Both can read the same order at their own pace.

## Connect Google Sheets

1. In a Google Cloud project you control, enable the Google Sheets API. Use a service account permitted by your training environment. [Google Sheets API setup](https://developers.google.com/workspace/sheets/api/quickstart/python)
2. Create a dedicated blank spreadsheet. Share it with the service account's email as **Editor**. Copy the spreadsheet ID between `/d/` and `/edit` in the URL.
3. Put the authorized service-account JSON file at `secrets/service-account.json` inside the project. This directory is ignored by Git. The Compose override mounts it only into the register service. Keep the key outside screenshots.
4. Start the consumer with the Sheets override.

```powershell
$env:PAPERLANE_SHEET_ID = "your-spreadsheet-id"
docker compose -f compose.yaml -f compose.sheets.yaml --profile shop up -d register
docker compose logs --tail 30 register
```

The service creates a **Paperlane Orders** tab with order ID, customer alias, product, quantity, city, INR amount, status, UTC order time, partition and offset. Existing local website orders are included on first sync. Give each lab its own spreadsheet. Leave the managed tab's row order intact and use a separate analysis tab for sorting.

Rows are updated at stable positions. If a write succeeds but the response is lost, the next attempt writes those same rows. The register keeps collecting orders during a Sheets outage and retries failed syncs every 30 seconds. The writer uses raw cell values and a saved destination-specific checkpoint. [Google Sheets range update API](https://developers.google.com/workspace/sheets/api/reference/rest/v4/spreadsheets.values/update)

For a local-only session, recreate the consumer from the base Compose file with `docker compose --profile shop up -d --force-recreate register`.

## Stop after the demo

```powershell
docker compose --profile shop --profile ui down
```

Named volumes preserve the training data for the next session. The default configuration binds both web interfaces to localhost.
