# Host a Paperlane training session

[Public preview](https://paperlane-orders-jpr.web.app/) shows the catalogue and calculates totals even when the presenter is offline. Checkout requires an invitation. Use fictional aliases. Everyone with the invitation can submit orders and read the latest orders for that session.

## Run another session on the configured Windows laptop

1. Open Docker Desktop. Double-click **Start-Paperlane.cmd** in the project folder. Keep the window open and the laptop awake.
2. Wait for the invitation message. Copy the entire line from **output/Trainer-link.txt** into a private message to the trainer. The part after the # is required. Keep it out of screenshots, recordings and GitHub.
3. Open that link in a private browser window. Wait for the register to connect. Order two Field Notes for Chennai and check the ₹298 receipt against the register.
4. Open [Airflow](http://localhost:8081) locally. Enable the `retail_orders` workflow if paused. Trigger it or wait for the five-minute schedule, then run `docker compose exec -T airflow python -m retail report`.
5. Double-click **Stop-Paperlane.cmd** to close the tunnel. Sessions also expire after three hours. The next start generates a fresh invitation. Docker stays running. Use `docker compose --profile shop --profile ui down` to stop the local services and keep stored data.

If a demo is already running, use its existing invitation or stop it before starting another. If the host is offline, check [the local shop](http://localhost:8090) first. A disconnected tunnel, sleeping laptop or blocked network may require a new session. The preview URL stays the same.

## Set up a new machine or a separate Firebase project

Use Docker Compose, Node.js 22 or newer, the Firebase CLI and [cloudflared](https://developers.cloudflare.com/cloudflare-one/networks/connectors/cloudflare-tunnel/downloads/). Install cloudflared on PATH or place the Windows executable at `output/tools/cloudflared.exe`. Run the README build and startup steps first. Create your own Firebase project and substitute its ID below and in Start-Paperlane.cmd.

```powershell
firebase login
node scripts/build-site.mjs
firebase deploy --only hosting --project YOUR_PROJECT_ID
node scripts/demo-gateway.mjs YOUR_PROJECT_ID
```

Rebuild and redeploy when catalogue or web files change. Firebase serves only the generated HTML, CSS, JavaScript and catalogue from `output/firebase-site`. The browser uses the invitation to reach a temporary Cloudflare tunnel. A local gateway on 127.0.0.1:18791 accepts the configured web.app origin and checks a random session key. It forwards only POST /order and GET /api/orders to FastAPI. The remote register filters the latest 25 local rows to checkout receipts issued during the session. Kafka and Airflow remain local. Local analytics include previous sessions.

This is a small training demo. Anyone who receives a forwarded invitation has the same access until the session ends. Use the official web.app address and invitations from a trusted presenter only. Quick Tunnels can disconnect. Keep the local shop available for presentations.
