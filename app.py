from flask import Flask, request
import uuid
import psycopg
import os
from dotenv import load_dotenv
from psycopg_pool import ConnectionPool
import atexit
import re
import time
from collections import defaultdict
import redis
import json
from kafka import KafkaProducer


VALID_STATUSES = ["PENDING", "SENT", "FAILED"]
VALID_CHANNELS = ["email", "sms", "push"]
RATE_LIMIT = 10
WINDOW_SIZE = 60

load_dotenv()

pool = ConnectionPool(                      #Pool connection min=2 max=10 ttl=5s
    conninfo=(
        f"host={os.getenv('DB_HOST')} "
        f"dbname={os.getenv('DB_NAME')} "
        f"user={os.getenv('DB_USER')} "
        f"password={os.getenv('DB_PASSWORD')} "
        f"port={os.getenv('DB_PORT')}"
    ),
    min_size=2,
    max_size=10,
    timeout=5,
    open=True
)

with pool.connection() as conn:
    with conn.cursor() as cur:
        cur.execute("SELECT 1")
        print("Connection Pool Test:", cur.fetchone())

app = Flask(__name__)

kafka_producer = KafkaProducer(
    bootstrap_servers="kafka:9092",
    value_serializer=lambda data: json.dumps(data).encode("utf-8")
)

redis_client = redis.Redis(
    host=os.getenv("REDIS_HOST", "localhost"),
    port=6379,
    decode_responses=True
)

try:
    redis_client.ping()
    print("Redis connected successfully!")
except redis.ConnectionError:
    print("Redis connection failed!")


#Used Lua Script so that the Redis INCR and EXPIRE run atomically
RATE_LIMIT_SCRIPT = """
local current = redis.call('INCR', KEYS[1])

if current == 1 then
    redis.call('EXPIRE', KEYS[1], ARGV[1])
end

return current
"""

#Limit the request sent by the client to 10 request per min
def rate_limit():
    client_ip = request.remote_addr
    redis_key = f"rate_limit:{client_ip}"

    request_count = redis_client.eval(
        RATE_LIMIT_SCRIPT,
        1,
        redis_key,
        WINDOW_SIZE
    )

    if request_count > RATE_LIMIT:
        return False

    return True



@app.before_request
def enforce_rate_limit():

    # Apply rate limiting only to API endpoints
    if request.path.startswith("/api/"):

        if not rate_limit():
            return {
                "error": "Rate limit exceeded. Try again later."
            }, 429


# Home endpoint
@app.route("/", methods=["GET"])
def home():
    return {
        "message": "Welcome to NotifyX!",
        "status": "Running",
        "version": "1.0"
    }

# Health endpoint
@app.route("/health")
def health():
    redis_status = redis_client.ping()

    with pool.connection() as conn:
        conn.execute("SELECT 1").fetchone()

    return {
        "status": "healthy",
        "redis": redis_status,
        "postgres": True
    }, 200

# Create notification endpoint
@app.route("/api/v1/notifications", methods=["POST"])
def create_notification():

    idempotency_key = request.headers.get("Idempotency-key")
    if not idempotency_key:
        return {
            "error": "Idempotency key header is required"
        }, 400

    # Read JSON data sent by the client
    data = request.get_json()

    # Validate required fields
    required_fields = ["user_id", "channel", "recipient", "message"]

    if not data:
        return {"error": "Request body must contain JSON"}, 400

    for field in required_fields:
        if field not in data:
            return {"error": f"Missing required field: {field}"}, 400

    # Generate a unique notification ID
    notification_id = str(uuid.uuid4())


    #Validate Channel
    channel = data["channel"].lower()

    if channel not in VALID_CHANNELS:
        return {
            "error": "Invalid notification channel",
            "allowed_channels": VALID_CHANNELS
        }, 400

    #Validate userID
    if not isinstance(data["user_id"], int) or data["user_id"] <= 0:
        return {"error": "user_id must be a positive integer"}, 400

    #Validate recipient channel
    recipient = data["recipient"].strip()
    if channel == "email":
        if not re.fullmatch(r"[^@\s]+@[^@\s]+\.[^@\s]+", recipient):
            return {"error": "Invalid email address"}, 400
    
    elif channel == "sms":
        if not re.fullmatch(r"\+?[1-9]\d{7,14}", recipient):
            return {"error": "Invalid phone number"}, 400
    
    elif channel == "push":
        if len(recipient) < 10:
            return {"error": "Invalid device token"}, 400

    #Validate non empty messages
    message = data["message"].strip()

    if not message:
        return {"error": "Message cannot be empty"}, 400

    if len(message) > 5000:
        return {"error": "Message cannot exceed 5000 characters"}, 400

    try:
        with pool.connection() as conn:
            with conn.cursor() as cur:

                cur.execute("""
                    insert into notifications (id, user_id, channel, recipient, message, status, idempotency_key)
                    values (%s,%s,%s,%s,%s,%s,%s)
                    on conflict(idempotency_key)
                    where idempotency_key is not null
                    do nothing
                    returning id
                    """, (
                        notification_id,
                        data["user_id"],
                        channel,
                        recipient,
                        message,
                        "PENDING",
                        idempotency_key
                    ))

                row = cur.fetchone()

                if row is None:
                    cur.execute("""
                        SELECT id, user_id, channel, recipient, message, status, created_at
                        FROM notifications
                        WHERE idempotency_key = %s
                    """, (idempotency_key,))

                    existing = cur.fetchone()

                    if existing is None:
                        return {"error": "Unable to retrieve existing notification"}, 500

                    if (existing[1] != data["user_id"] or existing[2] != channel or existing[3] != recipient or existing[4] != message):
                        return {
                            "error": "Idempotency key already used with a different request"
                        }, 409
                    
                    return {
                        "message": "Notification already exists",
                        "notification_id": str(existing[0]),
                        "status": existing[5]
                    }, 200

                notification_event = {
                    "notification_id": notification_id,
                    "user_id": data["user_id"],
                    "channel": channel,
                    "recipient": recipient,
                    "message": message,
                    "status": "PENDING"
                }
        try:
            kafka_producer.send(
                "notifications",
                notification_event
            ).get(timeout=10)

        except Exception as kafka_error:
            return {
                "error": "Notification saved, but Kafka publishing failed",
                "notification_id": notification_id
            }, 503

        return {
            "message": "Notification created and published successfully",
            "notification_id": notification_id,
            "status": "PENDING"
        }, 201        

    except Exception as e:
        return {"error": str(e)}, 500

@app.route("/api/v1/notifications/<notification_id>", methods=["GET"])
def get_notification(notification_id):

    try:
        with pool.connection() as conn:
            with conn.cursor() as cur:

                cur.execute("""
                    SELECT id, user_id, channel, recipient,
                           message, status, created_at
                    FROM notifications
                    WHERE id = %s
                """, (notification_id,))

                row = cur.fetchone()

        if row is None:
            return {"error": "Notification not found"}, 404

        return {
            "notification": {
                "id": str(row[0]),
                "user_id": row[1],
                "channel": row[2],
                "recipient": row[3],
                "message": row[4],
                "status": row[5],
                "created_at": row[6].isoformat() if row[6] else None
            }
        }, 200

    except Exception as e:
        return {"error": str(e)}, 500

@app.route("/api/v1/notifications", methods = ["GET"])
def get_all_notifications():

    #Get inputs from url
    page = request.args.get("page", 1, type=int)
    limit = request.args.get("limit", 10, type=int)
    status = request.args.get("status")

    #Status Validation
    if status:
        status = status.upper()

        if status not in VALID_STATUSES:
            return {
                "error": "Invalid status",
                "allowed_statuses": VALID_STATUSES
            }, 400

    #Page and Limit Validation
    if page < 1:
        return {"error": "Page must be greater than 0"}, 400

    if limit < 1 or limit > 100:
        return {"error": "Limit must be between 1 and 100"}, 400

    offset = (page - 1) * limit

    try:
        with pool.connection() as conn:
            with conn.cursor() as cur:
                if status:      #If the URL contains Status
                    cur.execute("""
                        select id, user_id, channel, recipient, message, status, created_at
                        from notifications
                        where status = %s
                        order by created_at desc
                        limit %s offset %s
                    """, (status, limit, offset))
                else:           #If the URL doesnt contain Status
                    cur.execute("""
                        select id, user_id, channel, recipient, message, status, created_at
                        from notifications
                        order by created_at desc
                        limit %s offset %s
                    """, (limit, offset))                

                rows = cur.fetchall()

        notifications = []      #List for all Notifications     

        for row in rows:
            notifications.append({
                "id": str(row[0]),
                "user_id": row[1],
                "channel": row[2],
                "recipient": row[3],
                "message": row[4],
                "status": row[5],
                "created_at": row[6].isoformat() if row[6] else None
            })

        return {
            "notifications": notifications,
            "total": len(notifications)
        }, 200
    
    except Exception as e:
        return {"error": str(e)}, 500

@app.route("/api/v1/users/<int:user_id>/notifications", methods=["GET"])
def get_user_notifications(user_id):

    page = request.args.get("page", 1, type=int)
    limit = request.args.get("limit", 10, type=int)

    if page < 1:
        return {"error": "Page must be greater than 0"}, 400

    if limit < 1 or limit > 100:
        return {"error": "Limit must be between 1 and 100"}, 400

    offset = (page - 1) * limit 
    try:
        with pool.connection() as conn:
            with conn.cursor() as cur:

                # Check whether user exists
                cur.execute(
                    "SELECT id FROM users WHERE id = %s",
                    (user_id,)
                )

                user = cur.fetchone()

                if user is None:
                    return {"error": "User not found"}, 404

                # Fetch user's notifications
                cur.execute("""
                    SELECT
                        id, channel, recipient,
                        message, status, created_at
                    FROM notifications
                    WHERE user_id = %s
                    ORDER BY created_at DESC
                    LIMIT %s OFFSET %s
                """, (user_id, limit, offset))

                rows = cur.fetchall()

        notifications = []

        for row in rows:
            notifications.append({
                "id": str(row[0]),
                "channel": row[1],
                "recipient": row[2],
                "message": row[3],
                "status": row[4],
                "created_at": row[5].isoformat() if row[5] else None
            })

        return {
            "user_id": user_id,
            "count": len(notifications),
            "notifications": notifications
        }, 200

    except Exception as e:
        return {"error": str(e)}, 500

@app.route("/api/v1/notifications/<notification_id>", methods=["PATCH"])
def update_notification(notification_id):

    data = request.get_json()       #Read the new status

    if not data:
        return {
            "error": "Request body must contain JSON"
        }, 400

    new_status = data["status"].upper()

    if new_status not in VALID_STATUSES:
        return {"error": "Invalid status"}, 400

    try:
        with pool.connection() as conn:
            with conn.cursor() as cur:

                cur.execute("""
                    update notifications
                    set status = %s
                    where id = %s
                    returning id, user_id, channel, recipient, message, status, created_at
                """, (data["status"], notification_id))

                row = cur.fetchone()

                if row is None:         #If no notification is found
                    conn.rollback()
                    return {"error": "Notification not found"}, 404
        
                conn.commit()

                notification = {
                    "id": str(row[0]),
                    "user_id": row[1],
                    "channel": row[2],
                    "recipient": row[3],
                    "message" : row[4],
                    "status" : row[5],
                    "created_at" : row[6].isoformat() if row[6] else None
                }

                return {
                    "message": "Notification update successfully!",
                    "notification": notification
                }, 200
    
    except Exception as e:
        return {"error": str(e)}, 500

@app.route("/api/v1/notifications/<notification_id>", methods=["DELETE"])
def delete_notification(notification_id):

    try:
        with pool.connection() as conn:
            with conn.cursor() as cur:

                cur.execute("""
                    DELETE FROM notifications
                    WHERE id = %s
                    RETURNING id
                """, (notification_id,))

                row = cur.fetchone()

                if row is None:         #If no notification is found
                    conn.rollback()
                    return {"error": "Notification not found"}, 404

                conn.commit()

                return {
                    "message": "Notification deleted successfully!",
                    "notification_id": str(row[0])
                }, 200

    except Exception as e:
        return {"error": str(e)}, 500

try:
    conn = pool.connection()
    print("Connected to PostgreSQL successfully!")

    conn.close()

except Exception as e:
    print("Database connection failed:", e)

if __name__ == "__main__":
    app.run(host="0.0.0.0", port=5000, debug=True)

atexit.register(pool.close)