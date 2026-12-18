import os
import json
import time
import logging
import threading
import shutil
from pathlib import Path
from concurrent.futures import ThreadPoolExecutor

import pika
import mysql.connector
import boto3
import requests
from dotenv import load_dotenv
from mysql.connector.errors import IntegrityError
from botocore.config import Config as BotoConfig

load_dotenv()

# ==============================================================================
# CONFIG & LOGGING
# ==============================================================================
logging.basicConfig(level=logging.INFO, format='%(asctime)s [%(levelname)s] [%(threadName)s] %(message)s')
logger = logging.getLogger("MacSyncDaemon")

class Config:
    nas_path = os.getenv("NAS_PATH", "/Volumes/TestTestTest")
    temp_dir = os.getenv("TEMP_DOWNLOAD_DIR", "/tmp/nas_downloads")
    
    r2_endpoint = os.getenv("R2_ENDPOINT")
    r2_access = os.getenv("ACCESS_KEY")
    r2_secret = os.getenv("SECRET_KEY")
    r2_bucket = os.getenv("BUCKET_NAME")
    
    rmq_host = os.getenv("RMQ_HOST", "localhost")
    rmq_user = os.getenv("RMQ_USER", "guest")
    rmq_pass = os.getenv("RMQ_PASSWORD", "guest")
    rmq_queue = os.getenv("RMQ_QUEUE", "r2_sync_jobs")
    
    db_host = os.getenv("MYSQL_HOST", "localhost")
    db_user = os.getenv("MYSQL_USER", "root")
    db_pass = os.getenv("MYSQL_PASSWORD", "")
    db_name = os.getenv("MYSQL_DATABASE", "r2_nas_sync")
    
    slack_webhook = os.getenv("SLACK_WEBHOOK_URL", "")
    chunk_size = int(os.getenv("DOWNLOAD_CHUNK_SIZE_MB", "16")) * 1024 * 1024
    max_retries = int(os.getenv("MAX_DOWNLOAD_RETRIES", "10"))

cfg = Config()
Path(cfg.temp_dir).mkdir(parents=True, exist_ok=True)

# ==============================================================================
# HELPERS
# ==============================================================================
def send_slack(msg: str):
    if not cfg.slack_webhook or "YOUR/WEBHOOK" in cfg.slack_webhook:
        return
    try:
        requests.post(cfg.slack_webhook, json={"text": msg}, timeout=5)
    except Exception:
        pass

def get_db():
    return mysql.connector.connect(
        host=cfg.db_host, user=cfg.db_user, password=cfg.db_pass, database=cfg.db_name
    )

def get_s3():
    # NO READ TIMEOUT. Essential for massive 50GB-100GB files.
    return boto3.client(
        's3',
        endpoint_url=cfg.r2_endpoint,
        aws_access_key_id=cfg.r2_access,
        aws_secret_access_key=cfg.r2_secret,
        config=BotoConfig(connect_timeout=60, read_timeout=None, retries={'max_attempts': 10})
    )

# ==============================================================================
# WORKER 2: THE DOWNLOAD PROCESS (3 CONCURRENT)
# ==============================================================================
def process_job(file_key: str, total_size: int):
    """Downloads file from R2, handles 15-50% resume, and moves to NAS."""
    db = get_db()
    cursor = db.cursor()
    s3 = get_s3()
    
    # 1. DB Log: Prevent Duplicates
    try:
        cursor.execute(
            "INSERT INTO sync_files (file_key, total_size, status) VALUES (%s, %s, %s)",
            (file_key, total_size, 'DOWNLOADING')
        )
        db.commit()
    except IntegrityError:
        cursor.execute("SELECT status FROM sync_files WHERE file_key=%s", (file_key,))
        row = cursor.fetchone()
        if row and row[0] == 'COMPLETED':
            logger.info(f"Skipping {file_key}, already COMPLETED in DB.")
            return True
        cursor.execute("UPDATE sync_files SET status='DOWNLOADING' WHERE file_key=%s", (file_key,))
        db.commit()

    # Paths (Dynamically created based on R2 folder structure)
    safe_name = file_key.replace("/", "_")
    temp_file = Path(cfg.temp_dir) / f"{safe_name}.part"
    dest_path = Path(cfg.nas_path) / file_key
    
    attempt = 0
    while attempt < cfg.max_retries:
        attempt += 1
        try:
            resume_bytes = temp_file.stat().st_size if temp_file.exists() else 0
                
            if resume_bytes >= total_size and total_size > 0:
                logger.info(f"{file_key} fully downloaded in temp.")
            else:
                if resume_bytes > 0:
                    percentage = (resume_bytes/total_size)*100 if total_size else 0
                    logger.info(f"Resuming {file_key} from {resume_bytes} bytes ({percentage:.1f}%)")
                    send_slack(f"🔄 Resuming `{file_key}` from {percentage:.1f}%\nAttempt: {attempt}/{cfg.max_retries}")
                
                req_kwargs = {"Bucket": cfg.r2_bucket, "Key": file_key}
                if resume_bytes > 0:
                    req_kwargs["Range"] = f"bytes={resume_bytes}-"
                
                logger.info(f"Downloading {file_key} -> {temp_file}")
                resp = s3.get_object(**req_kwargs)
                
                mode = "ab" if resume_bytes > 0 else "wb"
                with open(temp_file, mode) as f:
                    downloaded = resume_bytes
                    for chunk in resp['Body'].iter_chunks(chunk_size=cfg.chunk_size):
                        if chunk:
                            f.write(chunk)
                            downloaded += len(chunk)
                            # Log to DB so we can track progress of a 100GB file
                            cursor.execute(
                                "UPDATE sync_files SET downloaded_bytes=%s WHERE file_key=%s",
                                (downloaded, file_key)
                            )
                            db.commit()

            # Copy to NAS (Auto-creates the exact R2 folder structure on the NAS)
            logger.info(f"Copying {temp_file} -> NAS: {dest_path}")
            dest_path.parent.mkdir(parents=True, exist_ok=True)
            shutil.copy2(temp_file, dest_path)
            temp_file.unlink() # Cleanup local drive
            
            # Mark Success
            cursor.execute("UPDATE sync_files SET status='COMPLETED' WHERE file_key=%s", (file_key,))
            db.commit()
            logger.info(f"✅ Success: {file_key}")
            return True

        except Exception as e:
            logger.error(f"Attempt {attempt} failed for {file_key}: {e}")
            cursor.execute("UPDATE sync_files SET attempt_count=%s, error_msg=%s WHERE file_key=%s", (attempt, str(e), file_key))
            db.commit()
            send_slack(f"⚠️ Error downloading `{file_key}`\nAttempt {attempt}/{cfg.max_retries}\nError: {e}")
            
            if attempt >= cfg.max_retries:
                cursor.execute("UPDATE sync_files SET status='FAILED' WHERE file_key=%s", (file_key,))
                db.commit()
                send_slack(f"❌ FAILED permanently: `{file_key}`")
                return False
            time.sleep(10 * attempt) # Exponential backoff

    return False

# ==============================================================================
# RABBITMQ CONSUMER & CRASH RECOVERY
# ==============================================================================
def crash_recovery():
    """If power cuts, reads DB on startup and pushes interrupted jobs back to RMQ."""
    try:
        db = get_db()
        cursor = db.cursor()
        cursor.execute("SELECT file_key, total_size FROM sync_files WHERE status IN ('PENDING', 'DOWNLOADING')")
        interrupted = cursor.fetchall()
        
        if interrupted:
            logger.info(f"Crash recovery: found {len(interrupted)} interrupted jobs. Re-queueing...")
            creds = pika.PlainCredentials(cfg.rmq_user, cfg.rmq_pass)
            conn = pika.BlockingConnection(pika.ConnectionParameters(host=cfg.rmq_host, credentials=creds))
            ch = conn.channel()
            ch.queue_declare(queue=cfg.rmq_queue, durable=True)
            
            for file_key, total_size in interrupted:
                cursor.execute("UPDATE sync_files SET status='PENDING' WHERE file_key=%s", (file_key,))
                db.commit()
                msg = json.dumps({"file_key": file_key, "total_size": total_size})
                ch.basic_publish(exchange='', routing_key=cfg.rmq_queue, body=msg, properties=pika.BasicProperties(delivery_mode=2))
                
            conn.close()
    except Exception as e:
        logger.error(f"Recovery failed: {e}. Is MySQL running?")

def rmq_consumer_loop():
    creds = pika.PlainCredentials(cfg.rmq_user, cfg.rmq_pass)
    conn = pika.BlockingConnection(pika.ConnectionParameters(host=cfg.rmq_host, credentials=creds))
    channel = conn.channel()
    channel.queue_declare(queue=cfg.rmq_queue, durable=True)
    
    # EXACTLY 3 concurrent workers pulling from the queue. Rest wait in RMQ.
    channel.basic_qos(prefetch_count=3) 
    executor = ThreadPoolExecutor(max_workers=3)

    def ack_message(delivery_tag):
        channel.basic_ack(delivery_tag)

    def worker_callback(ch, method, properties, body):
        try:
            data = json.loads(body)
            file_key = data['file_key']
            total_size = data.get('total_size', 0)
            
            # Submit to ThreadPool
            future = executor.submit(process_job, file_key, total_size)
            
            # Safely ACK when the download finishes
            def on_done(f):
                conn.add_callback_threadsafe(lambda: ack_message(method.delivery_tag))
            future.add_done_callback(on_done)
            
        except Exception as e:
            logger.error(f"Failed to process message: {e}")
            conn.add_callback_threadsafe(lambda: channel.basic_nack(method.delivery_tag, requeue=False))

    channel.basic_consume(queue=cfg.rmq_queue, on_message_callback=worker_callback, auto_ack=False)
    logger.info("🐰 RMQ Consumer started. Waiting for jobs...")
    try:
        channel.start_consuming()
    except KeyboardInterrupt:
        logger.info("Stopping...")
        channel.stop_consuming()
        executor.shutdown(wait=True)

if __name__ == "__main__":
    logger.info("Starting Massive Scale Mac Sync Daemon...")
    crash_recovery()
    rmq_consumer_loop()
