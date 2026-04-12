import websocket
import json
from datetime import datetime, timezone
from kafka import KafkaProducer

producer = KafkaProducer(
    bootstrap_servers=["localhost:9092"],
    value_serializer=lambda v: json.dumps(v).encode("utf-8"),
)

topic_name = "crypto-trades"


def on_message(ws, message):
    data = json.loads(message)

    event_time = datetime.fromtimestamp(data["E"] / 1000, tz=timezone.utc).strftime(
        "%Y-%m-%d %H:%M:%S"
    )
    symbol = data["s"]
    price = float(data["p"])
    quantity = float(data["q"])

    payload = {
        "timestamp": event_time,
        "symbol": symbol,
        "price": price,
        "volume": quantity,
    }

    producer.send(topic_name, payload)

    print(f"Sent to Kafka topic '{topic_name}': {payload}")


def on_error(ws, error):
    print(f"Error encountered: {error}")


def on_close(ws, close_status_code, close_msg):
    print("Connection Closed")


def on_open(ws):
    print("Connected to Binance Live Trade Stream")


if __name__ == "__main__":
    socket = "wss://stream.binance.com:9443/ws/btcusdt@trade"

    ws = websocket.WebSocketApp(
        socket,
        on_open=on_open,
        on_message=on_message,
        on_error=on_error,
        on_close=on_close,
    )

    ws.run_forever()
