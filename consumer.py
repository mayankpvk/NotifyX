import os
import psycopg
from kafka import KafkaConsumer
import json
import time
from kafka import KafkaConsumer, KafkaProducer

MAX_RETRIES = 3
BASE_DELAY = 1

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

def process_notification(notification):
    for attempt in range(1, MAX_RETRIES + 1):

        try:
            print(f"Processing attempt {attempt}...")

            # Simulate notification delivery
            update_notification_status(
                notification["notification_id"],
                "SENT"
            )

            # raise Exception("Simulated email provider failure")

            print("Notification successfully processed!")
            return True

        except Exception as e:
            print(f"Attempt {attempt} failed: {e}")

            if attempt < MAX_RETRIES:
                delay = BASE_DELAY * (2 ** (attempt - 1))
                print(f"Retrying in {delay} seconds...")
                time.sleep(delay)

    update_notification_status(
        notification["notification_id"],
        "FAILED"
    )

    print("Notification marked as FAILED in PostgreSQL.")
    return False

consumer = KafkaConsumer(
    "notifications",
    bootstrap_servers="kafka:9092",
    group_id="notifyx-workers",
    auto_offset_reset="earliest",
    enable_auto_commit=False,
    value_deserializer=lambda data: json.loads(data.decode("utf-8"))
)

dlq_producer = KafkaProducer(
    bootstrap_servers="kafka:9092",
    value_serializer=lambda data: json.dumps(data).encode("utf-8")
)

print("NotifyX Worker started. Waiting for notifications...")

try:
    for message in consumer:
        notification = message.value

        print("\nNew notification received!")
        print("Notification ID:", notification["notification_id"])

        success = process_notification(notification)

        if success:
            print("Notification delivered successfully.")
            consumer.commit()

        else:
            print("Maximum retries reached. Sending to DLQ...")

            dlq_event = {
                **notification,
                "failure_reason": "Maximum retry attempts exceeded",
                "max_retries": MAX_RETRIES
            }

            dlq_producer.send(
                "notifications-dlq",
                dlq_event
            ).get(timeout=10)

            print("Message successfully moved to DLQ.")

            consumer.commit()

except KeyboardInterrupt:
    print("\nWorker shutting down...")

finally:
    consumer.close()
