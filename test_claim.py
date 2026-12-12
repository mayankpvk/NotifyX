from concurrent.futures import ThreadPoolExecutor
from threading import Barrier
from consumer import claim_notification
from dotenv import load_dotenv

load_dotenv()

# Replace this with an existing notification UUID
notification_id = "84e8ac08-4487-462b-a122-cbecd95dfb12"

barrier = Barrier(3)

def attempt_claim():
    barrier.wait()
    return claim_notification(notification_id)

with ThreadPoolExecutor(max_workers=3) as executor:
    results = list(executor.map(
        lambda _: attempt_claim(),
        range(3)
    ))

print("Worker results:", results)
print("Successful claims:", results.count(True))
print("Rejected claims:", results.count(False))
