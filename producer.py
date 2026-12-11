from kafka import KafkaProducer
import json

producer = KafkaProducer(
    bootstrap_servers="kafka:9092",
    value_serializer=lambda data: json.dumps(data).encode("utf-8")
)

notification = {
    "user_id": 1,
    "channel": "email",
    "recipient": "alice@example.com",
    "message": "Welcome to NotifyX!"
}

future = producer.send("notifications", notification)

result = future.get(timeout=10)

print("Message sent successfully!")
print("Topic:", result.topic)
print("Partition:", result.partition)
print("Offset:", result.offset)

producer.flush()
producer.close()