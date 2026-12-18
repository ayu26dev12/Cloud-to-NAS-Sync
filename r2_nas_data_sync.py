import boto3
import os
import sqlite3
import logging
import requests
import time
from tqdm import tqdm

# --- 1. Configuration ---
CF_ACCOUNT_ID = 'your_account_id'
QUEUE_ID = 'your_queue_id' # e.g., mlops-sync-queue
CF_API_TOKEN = 'your_cloudflare_api_token'

R2_ENDPOINT = f'https://{CF_ACCOUNT_ID}.r2.cloudflarestorage.com'
ACCESS_KEY = 'your_access_key'
SECRET_KEY = 'your_secret_key'
BUCKET_NAME = 'mlops-datasets'
NAS_MOUNT_PATH = '/mnt/qnap/mlops_archive'

# --- 2. Setup Logging & State DB ---
logging.basicConfig(
    filename='mlops_realtime_sync.log', 
    level=logging.INFO,
    format='%(asctime)s - %(levelname)s - %(message)s'
)

def init_db():
    conn = sqlite3.connect('sync_state.db')
    conn.execute('''CREATE TABLE IF NOT EXISTS sync_state 
                    (file_key TEXT PRIMARY KEY, total_size INTEGER, 
                     downloaded_bytes INTEGER, status TEXT)''')
    return conn

# --- 3. The Resumable Download Logic ---
def download_resumable(s3_client, bucket, key, nas_path, conn):
    file_path = os.path.join(nas_path, key)
    os.makedirs(os.path.dirname(file_path), exist_ok=True)

    total_size = s3_client.head_object(Bucket=bucket, Key=key)['ContentLength']
    downloaded = os.path.getsize(file_path) if os.path.exists(file_path) else 0
    
    if downloaded >= total_size:
        logging.info(f"Skipping {key}: Already fully downloaded.")
        conn.execute("REPLACE INTO sync_state VALUES (?, ?, ?, ?)", (key, total_size, total_size, 'COMPLETED'))
        conn.commit()
        return True

    headers = {"Range": f"bytes={downloaded}-"}
    logging.info(f"Downloading {key} - Resuming from {downloaded}/{total_size} bytes")
    
    response = s3_client.get_object(Bucket=bucket, Key=key, Range=headers['Range'])
    
    with open(file_path, 'ab') as f: 
        with tqdm(total=total_size, initial=downloaded, unit='B', unit_scale=True, desc=key) as pbar:
            for chunk in response['Body'].iter_chunks(chunk_size=8 * 1024 * 1024):
                if chunk:
                    f.write(chunk)
                    downloaded += len(chunk)
                    pbar.update(len(chunk))
                    
    conn.execute("REPLACE INTO sync_state VALUES (?, ?, ?, ?)", (key, total_size, downloaded, 'COMPLETED'))
    conn.commit()
    return True

# --- 4. The Real-Time Queue Worker ---
def pull_and_process_queue(s3_client, db_conn):
    pull_url = f"https://api.cloudflare.com/client/v4/accounts/{CF_ACCOUNT_ID}/queues/{QUEUE_ID}/messages/pull"
    ack_url = f"https://api.cloudflare.com/client/v4/accounts/{CF_ACCOUNT_ID}/queues/{QUEUE_ID}/messages/ack"
    headers = {"Authorization": f"Bearer {CF_API_TOKEN}", "Content-Type": "application/json"}

    while True:
        try:
            # 1. Pull a batch of messages from the Queue
            resp = requests.post(pull_url, headers=headers, json={"batch_size": 1})
            data = resp.json()
            
            messages = data.get('result', {}).get('messages', [])
            
            if not messages:
                # No new files. Sleep for 10 seconds before polling again to save CPU.
                time.sleep(10)
                continue

            for msg in messages:
                lease_id = msg['lease_id']
                # Cloudflare R2 embeds the event data inside the message body
                event_data = msg.get('body', {})
                
                if event_data.get('action') in ['PutObject', 'CopyObject', 'CompleteMultipartUpload']:
                    file_key = event_data['object']['key']
                    
                    # 2. Download the file
                    success = download_resumable(s3_client, BUCKET_NAME, file_key, NAS_MOUNT_PATH, db_conn)
                    
                    # 3. Acknowledge and delete the message ONLY if successful
                    if success:
                        requests.post(ack_url, headers=headers, json={"acks": [{"lease_id": lease_id}]})
                        logging.info(f"ACK sent to Cloudflare Queue for {file_key}")
                        
        except Exception as e:
            logging.error(f"Worker Error: {str(e)}")
            time.sleep(5) # Back off slightly on network failure

if __name__ == '__main__':
    s3 = boto3.client('s3', endpoint_url=R2_ENDPOINT, 
                      aws_access_key_id=ACCESS_KEY, aws_secret_access_key=SECRET_KEY)
    
    db_conn = init_db()
    logging.info("Starting real-time MLOps data sync worker...")
    pull_and_process_queue(s3, db_conn)