import os
import psycopg
from kafka import KafkaConsumer
import json

def update_notification_status(notification_id, status):
    with psycopg.connect(
        host=os.getenv("DB_HOST"),
        dbname=os.getenv("DB_NAME"),
        user=os.getenv("DB_USER"),
        password=os.getenv("DB_PASSWORD"),
        port=os.getenv("DB_PORT")
    ) as conn:

        with conn.cursor() as cur:
            cur.execute(
                """
                UPDATE notifications
                SET status = %s
                WHERE id = %s
                """,
                (status, notification_id)
            )

consumer = KafkaConsumer(
    "notifications",
    bootstrap_servers="kafka:9092",
    group_id="notifyx-workers",
    auto_offset_reset="earliest",
    enable_auto_commit=False,
    value_deserializer=lambda data: json.loads(data.decode("utf-8"))
)

print("NotifyX Worker started. Waiting for notifications...")

try:
    for message in consumer:
        notification = message.value

        print("\nNew notification received!")
        print("Notification ID:", notification["notification_id"])

        try:
            # Simulate successful notification processing
            update_notification_status(
                notification["notification_id"],
                "SENT"
            )

            print("Notification status updated to SENT")

            # Commit Kafka offset only after successful processing
            consumer.commit()

        except Exception as e:
            print("Processing failed:", e)

except KeyboardInterrupt:
    print("\nWorker shutting down...")

finally:
    consumer.close()
