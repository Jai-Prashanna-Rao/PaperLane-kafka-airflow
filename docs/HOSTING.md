# Firebase guest checkout and local analytics

Share [the public shop](https://paperlane-orders-jpr.web.app/) directly. It accepts fictional orders without a sign-in or a running laptop. The receipt means Firestore saved the order. The public register refreshes after checkout and every 15 seconds while the tab is visible. Orders appear as **Guest**. No payment or customer data is requested.

## Demonstrate the full pipeline

1. Open the public shop. Choose Field Notes, quantity two, and Chennai. Submit once and note the ₹298 receipt and the first eight characters of its ID.
2. Double-click **Start-Analytics.cmd** on the configured Windows machine. On a fresh clone, build the images first using the commands below.
3. Open [the local shop](http://localhost:8090). Once Kafka starts, allow about 30 seconds for the new order to appear with a partition and offset. The local register also includes local purchases. The public register shows only Firebase orders.
4. Open [Airflow](http://localhost:8081), enable `retail_orders` if paused, and trigger it or wait for the next five-minute run. Use the README instructions to retrieve the local password privately. After success, run `docker compose exec -T airflow python -m retail report`. Match the sale to the original UTC day and city.
5. Stop just the importer using `docker compose --profile firebase stop firebase-import` and place another order in the public shop. Run `docker compose --profile firebase start firebase-import` and confirm it catches up. To stop the entire local stack while retaining its data, run `docker compose --profile shop --profile ui --profile firebase down`.

### First local setup

```powershell
docker compose build job firebase-import
docker compose --profile shop --profile ui --profile firebase up -d
docker compose --profile firebase logs --tail 10 firebase-import
```

The optional firebase profile reads the public training collection. It uses the Firestore timestamp and document path as a cursor and updates SQLite after a Kafka acknowledgement. A crash can replay an event. The register and Airflow both deduplicate by order ID. The shop and importer use the same fixed catalogue. Keep these prices constant for this training dataset.

### Deploy your own copy

Use a **dedicated** Spark project. The included rules deny access to other collections. Guest orders are public, including the ID, product code, quantity, city and timestamp. Rules restrict values, block changes and deletions, and limit queries to 50 documents. Anyone can submit valid fictional orders. This small demo has no per-user rate limit and can run out of [free quota](https://firebase.google.com/docs/firestore/quotas). Do not use real customer data.

With the local shop running, install the Firebase CLI and Node.js 22 or newer. Set your own project ID in the console and in a local .env file as PAPERLANE_PROJECT for future Docker sessions. The default database location in firebase.json is Mumbai.

```powershell
$env:PAPERLANE_PROJECT = "YOUR_PROJECT_ID"
firebase login
firebase deploy --only firestore:rules --project $env:PAPERLANE_PROJECT
node scripts/build-site.mjs $env:PAPERLANE_PROJECT
firebase deploy --only hosting --project $env:PAPERLANE_PROJECT
docker compose --profile firebase up -d firebase-import
```

## Optional live trainer session

For direct FastAPI checkout with a fictional alias and a Kafka acknowledgement in the browser, the original invitation mode is still available. Install [cloudflared](https://developers.cloudflare.com/tunnel/get-started/quick-tunnels/) and Node.js if needed. Set the project ID in Start-Paperlane.cmd when using your own Firebase project. Only this mode needs a tunnel.

1. Open Docker Desktop. Double-click **Start-Paperlane.cmd** in the project folder. Keep the window open and the laptop awake.
2. Wait for the invitation message. Copy the entire line from **output/Trainer-link.txt** into a private message to the trainer. The part after the # is required. Keep it out of screenshots, recordings and GitHub.
3. Open that link in a private browser window. Wait for the register to connect. Order two Field Notes for Chennai and check the ₹298 receipt against the register.
4. Open [Airflow](http://localhost:8081) locally. Enable the `retail_orders` workflow if paused. Trigger it or wait for the five-minute schedule, then run `docker compose exec -T airflow python -m retail report`.
5. Double-click **Stop-Paperlane.cmd** to close the tunnel. Sessions also expire after three hours. The next start generates a fresh invitation. Docker stays running. Use `docker compose --profile shop --profile ui down` to stop the local services and keep stored data.

If a demo is already running, use its existing invitation or stop it before starting another. If the host is offline, check [the local shop](http://localhost:8090) first. A disconnected tunnel, sleeping laptop or blocked network may require a new session. The public guest checkout stays available.
