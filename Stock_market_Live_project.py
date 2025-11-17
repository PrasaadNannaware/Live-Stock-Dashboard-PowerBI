# --------------------------------------------------------------
#  Stock_market_project.py   (V3 – FINAL + AUTO-REFRESH)
# --------------------------------------------------------------
import asyncio
import json
import random
from datetime import datetime

# Azure Event Hub
from azure.eventhub.aio import EventHubProducerClient
from azure.eventhub import EventData
from azure.core.exceptions import AzureError

# Upstox SDK
import upstox_client
from upstox_client.rest import ApiException

# --------------------------------------------------------------
# CONFIGURATION
# --------------------------------------------------------------
FABRIC_CONNECTION_STR = "YOUR_FABRIC_CONNECTION_STRING_GOES_HERE
FABRIC_EVENTHUB_NAME   = "es_84707082-6ba8-4e7a-94e8-7ba7e218e7fb"

UPSTOX_API_KEY    = "YOUR_UPSTOX_API_KEY_GOES_HERE"
UPSTOX_API_SECRET = "YOUR_UPSTOX_API_SECRET_GOES_HERE"
UPSTOX_REDIRECT_URI = "http://127.0.0.1"
UPSTOX_AUTH_CODE   = ""   # <-- fresh code from browser

STOCKS_TO_SUBSCRIBE = ["NSE_INDEX|Nifty 50", "NSE_EQ|INE002A01018"]

# --------------------------------------------------------------
# GLOBALS
# --------------------------------------------------------------
fabric_producer: EventHubProducerClient | None = None
loop: asyncio.AbstractEventLoop | None = None


# --------------------------------------------------------------
# Send to Fabric with retry + auto-refresh trigger
# --------------------------------------------------------------
async def send_to_fabric(data: dict, attempt: int = 0):
    global fabric_producer
    max_retries = 5
    backoff = 2 ** attempt + random.uniform(0, 1)

    try:
        payload = json.dumps(data)
        batch = await fabric_producer.create_batch()
        batch.add(EventData(payload))
        await fabric_producer.send_batch(batch)
        print(f"SENT TO FABRIC: {payload}")
    except (AzureError, OSError) as exc:
        if attempt >= max_retries:
            print(f"Fabric error (giving up): {exc}")
            return
        print(f"Fabric retry {attempt+1}/{max_retries} in {backoff:.1f}s: {exc}")
        await asyncio.sleep(backoff)
        await send_to_fabric(data, attempt + 1)


# --------------------------------------------------------------
# Upstox V3 callbacks
# --------------------------------------------------------------
def on_message(message):
    msg_dict = message.to_dict() if hasattr(message, "to_dict") else message
    feeds = msg_dict.get("feeds", {})
    for key, feed in feeds.items():
        ltpc = feed.get("ltpc", {})
        if not ltpc:
            continue
        ltp = ltpc.get("ltp")
        if ltp is None:
            continue

        ltt_str = ltpc.get("ltt")
        ltt_ms = int(ltt_str) if isinstance(ltt_str, str) else ltt_str
        ts = datetime.fromtimestamp(ltt_ms / 1000).isoformat()

        print(f"RECEIVED FROM UPSTOX: {key} | Price: {ltp}")

        # This sends data → triggers Power BI auto-refresh
        asyncio.run_coroutine_threadsafe(
            send_to_fabric({
                "stock_name": key,
                "price": ltp,
                "timestamp": ts
            }),
            loop,
        )


def on_error(err):
    print(f"Streamer error: {err}")


# This is the NEW, FIXED code
def on_close(ws, reason):
    print(f"Stream connection closed. Reason: {reason}")
    # Auto-reconnect
    asyncio.run_coroutine_threadsafe(reconnect_upstox(), loop)


# --------------------------------------------------------------
# Reconnect Upstox
# --------------------------------------------------------------
async def reconnect_upstox():
    await asyncio.sleep(5)
    print("Reconnecting to Upstox...")
    streamer.connect()
    print("Connection established! Subscribing to stocks...")


# --------------------------------------------------------------
# MAIN
# --------------------------------------------------------------
async def main():
    global fabric_producer, loop, streamer
    loop = asyncio.get_running_loop()

    # 1. Fabric
    fabric_producer = EventHubProducerClient.from_connection_string(
        conn_str=FABRIC_CONNECTION_STR,
        eventhub_name=FABRIC_EVENTHUB_NAME,
    )
    async with fabric_producer:
        print("Fabric Producer is ready.")

        # 2. OAuth
        cfg = upstox_client.Configuration()
        cfg.api_key["apiKey"] = UPSTOX_API_KEY
        cfg.api_secret = UPSTOX_API_SECRET
        cfg.redirect_uri = UPSTOX_REDIRECT_URI

        client = upstox_client.ApiClient(cfg)
        login = upstox_client.LoginApi(client)

        try:
            token = login.token(
                api_version="2.0",
                code=UPSTOX_AUTH_CODE,
                client_id=UPSTOX_API_KEY,
                client_secret=UPSTOX_API_SECRET,
                redirect_uri=UPSTOX_REDIRECT_URI,
                grant_type="authorization_code",
            )
            cfg.access_token = token.access_token
            print("Upstox Access Token generated successfully.")
        except ApiException as e:
            print(f"OAuth error: {e.body}")
            return

        # 3. V3 Streamer
        streamer = upstox_client.MarketDataStreamerV3(
            api_client=client,
            instrumentKeys=STOCKS_TO_SUBSCRIBE,
            mode="ltpc",
        )

        streamer.on("message", on_message)
        streamer.on("error",   on_error)
        streamer.on("close",   on_close)

        streamer.connect()
        print("Connection established! Subscribing to stocks...")

        # Keep alive + heartbeat
        try:
            heartbeat = 0
            while True:
                await asyncio.sleep(1)
                heartbeat += 1
                if heartbeat % 30 == 0:
                    print(f"HEARTBEAT: Alive @ {datetime.now().strftime('%H:%M:%S')}")
        except KeyboardInterrupt:
            streamer.disconnect()
            print("\nShutting down...")


if __name__ == "__main__":
    asyncio.run(main())