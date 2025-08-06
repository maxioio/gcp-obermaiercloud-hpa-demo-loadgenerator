# pubsub_worker.py
# A Python worker script that listens to a Google Cloud Pub/Sub subscription
# and calculates the Fibonacci number for each message.
#
# This script uses the Google Cloud Pub/Sub client library's streaming pull
# feature to continuously process messages.
#
import os
import sys
import time
from concurrent.futures import TimeoutError
from google.cloud import pubsub_v1

# The manual run you performed showed an error for large number-to-string conversions.
# We need to increase this limit to handle the massive output from a large Fibonacci number.
sys.set_int_max_str_digits(0)

# Set environment variables for project ID and subscription name
project_id = os.environ.get("GCP_PROJECT_ID")
subscription_id = os.environ.get("SUBSCRIPTION_NAME")

# Create a subscriber client
subscriber = pubsub_v1.SubscriberClient()
subscription_path = subscriber.subscription_path(project_id, subscription_id)

def fibonacci(n):
    """
    Calculates the Nth Fibonacci number using an iterative approach.
    """
    if n <= 1:
        return n
    
    a, b = 0, 1
    for _ in range(2, n + 1):
        a, b = b, a + b
    return b

def callback(message):
    """
    Callback function that is executed for each new message received.
    """
    message_id = message.message_id
    data = message.data.decode("utf-8")
    print(f"[{os.getpid()}] Received message: ID={message_id}, Data='{data}'")

    try:
        # We expect a number in the message data
        n = int(data)

        # Check for non-positive numbers to avoid unexpected behavior
        if n <= 0:
            print(f"[{os.getpid()}] Invalid number: '{data}'. Acknowledging.")
            message.ack()
            return

        print(f"[{os.getpid()}] Starting Fibonacci calculation for N={n}...")
        start_time = time.time()
        result = fibonacci(n)
        end_time = time.time()
        print(f"[{os.getpid()}] Fibonacci({n}) = {result}")
        print(f"[{os.getpid()}] Message processed in {end_time - start_time:.2f} seconds. Acknowledging.")
        message.ack()

    except ValueError:
        # Handle cases where the message data is not a valid number
        print(f"[{os.getpid()}] Error: Invalid number in message '{data}'. Not acknowledging.")
        message.nack()
    except Exception as e:
        # Catch all other exceptions and do not acknowledge the message
        print(f"[{os.getpid()}] Error processing message ID={message_id}: {e}. Not acknowledging.")
        message.nack()

def main():
    """
    Main function that sets up the Pub/Sub worker and starts listening.
    """
    print(f"[{os.getpid()}] Starting Pub/Sub worker for subscription: {subscription_path}")


    streaming_pull_future = subscriber.subscribe(subscription_path, callback=callback)
    print(f"[{os.getpid()}] Listening for messages on {subscription_path}...")

    try:
        streaming_pull_future.result()
    except TimeoutError:
        streaming_pull_future.cancel()
        streaming_pull_future.result()

if __name__ == "__main__":
    main()
