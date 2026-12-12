import os
import psycopg
import json
import time
from kafka import KafkaConsumer, KafkaProducer
import uuid

WORKER_ID = str(uuid.uuid4())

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
                SET status = %s, processing_started_at = NULL, processing_owner = NULL
                WHERE id = %s and status = "PROCESSING" and processing_owner = %s returning id
                """,
                (status, notification_id, WORKER_ID)
            )
            row = cur.fetchone()
            if row is None:
                raise Exception("Worker no longer owns this notification")

def get_notification_status(notification_id):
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
                SELECT status
                FROM notifications
                WHERE id = %s
                """,
                (notification_id,)
            )

            row = cur.fetchone()

            if row is None:
                return None

            return row[0]

def claim_notification(notification_id):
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
                SET status = 'PROCESSING', processing_started_at = CURRENT_TIMESTAMP, processing_owner = %s
                WHERE id = %s
                AND status = 'PENDING'
                RETURNING id
                """,
                (WORKER_ID, notification_id)
            )

            row = cur.fetchone()

            return row is not None


def recover_stuck_notifications():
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
                SET status = 'PENDING',
                    processing_started_at = NULL,
                    processing_owner = NULL
                WHERE status = 'PROCESSING'
                AND processing_started_at < CURRENT_TIMESTAMP - INTERVAL '5 minutes'
                RETURNING id
                """
            )

            recovered = cur.fetchall()

            return recovered

def process_notification(notification):
    notification_id = notification["notification_id"]

    status = get_notification_status(notification_id)

    if status == "SENT":
        print("Notification already processed. Skipping duplicate.")
        return True

    if status == "FAILED":
        print("Notification has already failed. Skipping duplicate.")
        return True

    if status is None:
        print("Notification not found in database.")
        return True

    if status == "PROCESSING":
        print("Notification is already being processed. Skipping duplicate.")
        return True

    claimed = claim_notification(notification_id)

    if not claimed:
        print("Could not claim notification. Another worker may have claimed it.")
        return True
    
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


def main():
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

    recovered = recover_stuck_notifications()

    if recovered:
        print(f"Recovered {len(recovered)} stuck notifications.")

        for row in recovered:
            print("Recovered notification:", row[0])
    else:
        print("No stuck notifications found.")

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
        dlq_producer.close()


if __name__ == "__main__":
    main()

