import json
import uuid
from confluent_kafka import Producer

# Kafka Producer Configuration
KAFKA_CONFIG = {
    "bootstrap.servers": "localhost:9092"
}


def delivery_report(error, message):
    """Callback to confirm message delivery status."""
    if error:
        print(f" Delivery failed: {error}")
    else:
        print(
            f" Delivered message: {message.value().decode('utf-8')}\n"
            f"   → Topic: {message.topic()} | "
            f"Partition: {message.partition()} | "
            f"Offset: {message.offset()}"
        )

def create_order(user: str, item: str, quantity: int) -> dict:
    """Generate an order payload with a unique ID."""
    return {
        "order_id": str(uuid.uuid4()),
        "user": user,
        "item": item,
        "quantity": quantity
    }

def main():
    # Initialize Kafka Producer
    producer = Producer(KAFKA_CONFIG)

    # Build order message
    order_payload = create_order("Ajinkya", "Veg sushi", 15)
    order_json = json.dumps(order_payload).encode("utf-8")

    # Send message to Kafka topic
    producer.produce(
        topic="orders",
        value=order_json,
        callback=delivery_report
    )

    # Ensure all messages are delivered
    producer.flush()

if __name__ == "__main__":
    main()