"""Local FastAPI storefront. An HTTP receipt means Kafka acknowledged the order."""
import json
from contextlib import asynccontextmanager
from pathlib import Path
from uuid import UUID

from fastapi import FastAPI, HTTPException
from fastapi.responses import FileResponse
from fastapi.staticfiles import StaticFiles
from kafka import KafkaProducer
from kafka.errors import KafkaError
from pydantic import BaseModel, Field

from retail import shop, stream

WEB = Path(__file__).resolve().parents[1] / "web"


@asynccontextmanager
async def lifespan(app):
    stream.create_topic()
    producer = KafkaProducer(bootstrap_servers=stream.BROKER, acks="all", retries=3,
                             max_in_flight_requests_per_connection=1, max_block_ms=10000)
    app.state.producer = producer
    try:
        yield
    finally:
        producer.close(timeout=5)


app = FastAPI(title="Paperlane Stationery", lifespan=lifespan)
app.mount("/assets", StaticFiles(directory=WEB), name="assets")


class Checkout(BaseModel):
    checkout_id: UUID
    customer: str = Field(min_length=1, max_length=50, pattern=r"^[A-Za-z][A-Za-z .'-]*$")
    sku: str
    quantity: int = Field(strict=True, ge=1, le=10)
    city: str


@app.get("/", include_in_schema=False)
def home():
    return FileResponse(WEB / "index.html")


@app.get("/api/catalog")
def catalog():
    return {"items": shop.CATALOG, "cities": shop.CITIES}


@app.post("/order", status_code=201)
def checkout(body: Checkout):
    if body.city not in shop.CITIES or body.sku not in shop.CATALOG:
        raise HTTPException(422, "Choose a listed city and product.")
    try:
        event = shop.reserve(str(body.checkout_id), body.customer.strip(), body.sku,
                             body.quantity, body.city)
        ack = app.state.producer.send(stream.TOPIC, key=event["order_id"].encode(),
                                      value=json.dumps(event).encode()).get(timeout=15)
    except shop.CheckoutConflict as exc:
        raise HTTPException(409, str(exc)) from exc
    except KafkaError as exc:
        raise HTTPException(503, "Delivery unconfirmed. Retry with the same checkout ID.") from exc
    return {"order_id": event["order_id"], "amount_paise": event["amount_paise"],
            "topic": ack.topic, "partition": ack.partition, "offset": ack.offset}


@app.get("/api/orders")
def orders():
    with shop.db() as conn:
        rows = conn.execute("SELECT * FROM orders ORDER BY id DESC LIMIT 25")
        return [dict(row) for row in rows]
