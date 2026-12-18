import os
import json
import logging
from pathlib import Path
import pika
import boto3
from boto3.s3.transfer import TransferConfig
from botocore.config import Config as BotoConfig
from dotenv import load_dotenv

load_dotenv()
logging.basicConfig(level=logging.INFO, format='%(asctime)s [%(levelname)s] %(message)s')

def get_s3_client():
    return boto3.client(
        's3',
        endpoint_url=os.getenv("R2_ENDPOINT"),
        aws_access_key_id=os.getenv("ACCESS_KEY"),
        aws_secret_access_key=os.getenv("SECRET_KEY"),
        config=BotoConfig(connect_timeout=60, read_timeout=None, retries={'max_attempts': 10})
    )

def get_rmq_channel(conn):
    channel = conn.channel()
    queue_name = os.getenv("RMQ_QUEUE", "r2_sync_jobs")
    channel.queue_declare(queue=queue_name, durable=True)
    return channel, queue_name

def process_single_file(s3, channel, queue_name, local_file_path, r2_target_key, bucket):
    file_size = os.path.getsize(local_file_path)
    logging.info(f"Uploading: {local_file_path} -> {r2_target_key} (Size: {file_size / (1024**2):.2f} MB)")

    transfer_config = TransferConfig(
        multipart_threshold=100 * 1024 * 1024, max_concurrency=5, 
        multipart_chunksize=50 * 1024 * 1024, use_threads=True
    )

    try:
        s3.upload_file(Filename=local_file_path, Bucket=bucket, Key=r2_target_key, Config=transfer_config)
    except Exception as e:
        logging.error(f"❌ Upload failed for {local_file_path}: {e}")
        return

    # Publish to RabbitMQ
    msg = json.dumps({"file_key": r2_target_key, "total_size": file_size})
    channel.basic_publish(
        exchange='', routing_key=queue_name, body=msg,
        properties=pika.BasicProperties(delivery_mode=2)
    )
    logging.info(f"✅ Queued in RabbitMQ: {r2_target_key}")

def upload_and_publish():
    source_path = os.getenv("UPLOAD_SOURCE_FILE")
    base_r2_key = os.getenv("UPLOAD_TARGET_R2_KEY")
    bucket = os.getenv("BUCKET_NAME")

    if not source_path or not os.path.exists(source_path):
        logging.error(f"Source not found: {source_path}. Check your .env file.")
        return

    s3 = get_s3_client()
    
    # Setup RabbitMQ Connection
    creds = pika.PlainCredentials(os.getenv("RMQ_USER", "guest"), os.getenv("RMQ_PASSWORD", "guest"))
    conn = pika.BlockingConnection(pika.ConnectionParameters(host=os.getenv("RMQ_HOST", "localhost"), credentials=creds))
    channel, queue_name = get_rmq_channel(conn)

    # 1. If it's a FOLDER, loop through every file inside it
    if os.path.isdir(source_path):
        logging.info(f"📁 Directory detected! Uploading all files inside: {source_path}")
        
        # Ensure base target key ends with a slash for folders
        if not base_r2_key.endswith('/'):
            base_r2_key += '/'
            
        for root, dirs, files in os.walk(source_path):
            for file_name in files:
                # Ignore hidden mac files
                if file_name.startswith('.'): continue
                
                local_file_path = os.path.join(root, file_name)
                # Calculate relative path to maintain folder structure in R2
                rel_path = os.path.relpath(local_file_path, source_path)
                r2_target_key = os.path.join(base_r2_key, rel_path).replace("\\", "/")
                
                process_single_file(s3, channel, queue_name, local_file_path, r2_target_key, bucket)
                
    # 2. If it's a SINGLE FILE, just upload it
    elif os.path.isfile(source_path):
        process_single_file(s3, channel, queue_name, source_path, base_r2_key, bucket)

    conn.close()
    logging.info("🎉 All uploads finished and messages sent to RabbitMQ!")

if __name__ == "__main__":
    upload_and_publish()
