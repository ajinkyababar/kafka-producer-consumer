import json
from confluent_kafka import Consumer, KafkaError


# Kafka Consumer Configuration
KAFKA_CONFIG = {
    "bootstrap.servers": "localhost:9092",
    "group.id": "order-tracker",
    "auto.offset.reset": "earliest",   # Start from earliest if no offset is committed
}


def main():
    """Kafka consumer to listen for order messages."""
    consumer = Consumer(KAFKA_CONFIG)
    consumer.subscribe(["orders"])

    print("Consumer started — subscribed to 'orders' topic")

    try:
        while True:
            message = consumer.poll(timeout=1.0)

            if message is None:
                continue

            if message.error():
                # Skip partition EOF "error" messages
                if message.error().code() == KafkaError._PARTITION_EOF:
                    continue
                print(f"Kafka error: {message.error()}")
                continue

            try:
                order_data = json.loads(message.value().decode("utf-8"))
                print(
                    f"Order received → {order_data['quantity']} x {order_data['item']} "
                    f"for user: {order_data['user']} "
                    f"(offset: {message.offset()}, partition: {message.partition()})"
                )
            except Exception as e:
                print(f"Failed to process message: {e}")

    except KeyboardInterrupt:
        print("\nConsumer interrupted — shutting down")

    finally:
        consumer.close()
        print("Consumer closed safely")


if __name__ == "__main__":
    main()
