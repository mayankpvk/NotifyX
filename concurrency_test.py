
import json
import urllib.request
import urllib.error
from concurrent.futures import ThreadPoolExecutor
from threading import Barrier

URL = "http://127.0.0.1:5000/api/v1/notifications"

headers = {
    "Content-Type": "application/json",
    "Idempotency-Key": "notifyx-concurrent-002"
}

payload = {
    "user_id": 1,
    "channel": "email",
    "recipient": "alice@example.com",
    "message": "True concurrency test"
}

barrier = Barrier(2)

def send_request():
    request = urllib.request.Request(
        URL,
        data=json.dumps(payload).encode("utf-8"),
        headers=headers,
        method="POST"
    )

    barrier.wait()

    try:
        with urllib.request.urlopen(request) as response:
            return response.status, json.loads(response.read())

    except urllib.error.HTTPError as error:
        return error.code, json.loads(error.read())


with ThreadPoolExecutor(max_workers=2) as executor:
    futures = [
        executor.submit(send_request),
        executor.submit(send_request)
    ]

    for future in futures:
        status, response = future.result()
        print("Status:", status)
        print("Response:", response)
        print("-" * 40)
