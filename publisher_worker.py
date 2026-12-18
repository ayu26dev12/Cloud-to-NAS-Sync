import json
import pika
import os
from dotenv import load_dotenv

# Load config
load_dotenv()

def push_job(file_key, total_size):
    """
    Worker 1 (Publisher): Pushes a download job to RabbitMQ.
    """
    host = os.getenv("RMQ_HOST", "localhost")
    user = os.getenv("RMQ_USER", "guest")
    password = os.getenv("RMQ_PASSWORD", "guest")
    queue_name = os.getenv("RMQ_QUEUE", "r2_sync_jobs")

    credentials = pika.PlainCredentials(user, password)
    connection = pika.BlockingConnection(pika.ConnectionParameters(host=host, credentials=credentials))
    channel = connection.channel()

    # Ensure queue exists
    channel.queue_declare(queue=queue_name, durable=True)

    # The Message payload (Context: Exact file to download and from which folder)
    message = {
        "file_key": file_key,
        "total_size": total_size
    }

    # Push to RabbitMQ
    channel.basic_publish(
        exchange='',
        routing_key=queue_name,
        body=json.dumps(message),
        properties=pika.BasicProperties(
            delivery_mode=2,  # Make message durable (survives RMQ restarts)
        )
    )

    print(f"✅ [Worker 1] Successfully pushed to RMQ: {file_key} ({total_size} bytes)")
    connection.close()

if __name__ == "__main__":
    # CHANGEME: Example usage. You can import this script into other tools or run it directly.
    print("Publishing test job to RabbitMQ...")
    # e.g., downloading from the 'hotdata' folder in R2
    push_job("hotdata/test_dataset_v1.zip", 52428800) # 50 MB example
