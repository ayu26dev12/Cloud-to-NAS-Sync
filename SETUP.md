# R2 → NAS Sync — Setup & Deployment Guide (Windows)

## Architecture

```
R2 Bucket (datasets/*.zip)
         │
         │  polling every 5 min (FREE)        push optional (Workers Paid)
         ▼                                           ▼
  nas_sync_daemon.py  ◄──────────── nas_webhook_server.py ◄── cf_webhook_worker.js
  (runs as Windows         (pending_jobs table, shared SQLite)
   background process)
         │
         ▼
  Z:\mlops_archive\datasets\...    ← mapped QNAP NAS drive
         │
         ▼
  Slack alerts
```

---

## Prerequisites
This is compatible with AWS S3.
- Windows 10/11 or Windows Server 2019+
- Python 3.11+ installed → https://www.python.org/downloads/
- QNAP NAS accessible on your network
- Port **8765** forwarded on your router (for webhook receiver)

---

## Step 1 — Map your QNAP NAS as a network drive

1. Open **File Explorer → This PC → Map Network Drive**
2. Choose drive letter **Z:**
3. Folder: `\\QNAP-NAS\mlops_archive`  
   *(replace `QNAP-NAS` with your NAS hostname or LAN IP e.g. `\\192.168.1.50\mlops_archive`)*
4. Check **"Reconnect at sign-in"**
5. Click Finish

> [!TIP]
> To make the mapped drive available when no user is logged in (needed for a background service), also run this in an admin PowerShell:
> ```powershell
> cmdkey /add:QNAP-NAS /user:admin /pass:YOUR_NAS_PASSWORD
> ```

---

## Step 2 — Install Python dependencies

Open PowerShell in the project folder:

```powershell
cd "C:\Users\Rushi\Downloads\Cloud to NAS data sync"
python -m pip install -r requirements.txt
```

> [!NOTE]
> `gunicorn` in requirements.txt will fail to install on Windows — that's expected and fine.
> `waitress` is the Windows-compatible replacement and installs automatically.
> Run `pip install waitress boto3 flask requests python-dotenv tqdm` if you get errors.

---

## Step 3 — Configure .env

```powershell
copy .env.example .env
notepad .env
```

Key values to fill in:

| Variable | Where to get it |
|----------|----------------|
| `CF_ACCOUNT_ID` | Cloudflare Dashboard → right sidebar |
| `ACCESS_KEY` / `SECRET_KEY` | R2 → Manage API tokens → Create R2 Token |
| `NAS_MOUNT_PATH` | `Z:\mlops_archive` (your mapped drive from Step 1) |
| `DB_PATH` | `C:\ProgramData\R2NasSync\sync_ledger.db` |
| `LOG_PATH` | `C:\ProgramData\R2NasSync\sync.log` |
| `NAS_PUBLIC_IP` | Your router's public IP (google "what is my ip") |
| `WEBHOOK_SECRET` | Run: `python -c "import secrets; print(secrets.token_hex(32))"` |
| `SLACK_WEBHOOK_URL` | https://api.slack.com/apps → Incoming Webhooks |

Create the data directory:
```powershell
New-Item -ItemType Directory -Force -Path "C:\ProgramData\R2NasSync"
```

---

## Step 4 — Test connectivity

```powershell
python nas_sync_daemon.py --test-conn
```

Expected:
```
✅ R2 OK — bucket accessible, prefix reachable
✅ Slack OK — test message sent
Connectivity test PASSED. You're good to go.
```

---

## Step 5 — Run manually (quick test)

Open **two** PowerShell windows:

**Window 1 — Sync daemon:**
```powershell
python nas_sync_daemon.py
```

**Window 2 — Webhook server:**
```powershell
python nas_webhook_server.py
```

Upload a `.zip` to `datasets/` in your R2 bucket and watch the daemon pick it up within 5 minutes (or instantly if the Worker is set up).

Stop with **Ctrl+C** — the daemon finishes the current download chunk before exiting.

---

## Step 6 — Run as Windows background services (permanent)

Use **NSSM** (Non-Sucking Service Manager) — free, no admin PowerShell needed.

### 6a. Download NSSM

```powershell
# Using winget (Windows 10+)
winget install NSSM.NSSM

# Or download from: https://nssm.cc/download
# Extract nssm.exe to C:\Windows\System32\
```

### 6b. Install Sync Daemon as a service

Open PowerShell **as Administrator**:

```powershell
$ProjectDir = "C:\Users\Rushi\Downloads\Cloud to NAS data sync"
$Python = (Get-Command python).Source

nssm install R2NasSyncDaemon $Python "$ProjectDir\nas_sync_daemon.py"
nssm set R2NasSyncDaemon AppDirectory $ProjectDir
nssm set R2NasSyncDaemon AppEnvironmentExtra "PYTHONUNBUFFERED=1"
nssm set R2NasSyncDaemon DisplayName "R2 NAS Sync Daemon"
nssm set R2NasSyncDaemon Description "Cloudflare R2 to QNAP NAS file sync"
nssm set R2NasSyncDaemon Start SERVICE_AUTO_START
nssm set R2NasSyncDaemon AppStdout "C:\ProgramData\R2NasSync\daemon_stdout.log"
nssm set R2NasSyncDaemon AppStderr "C:\ProgramData\R2NasSync\daemon_stderr.log"
nssm set R2NasSyncDaemon AppRotateFiles 1
nssm set R2NasSyncDaemon AppRotateBytes 52428800
```

### 6c. Install Webhook Server as a service

```powershell
nssm install R2NasWebhook $Python "$ProjectDir\nas_webhook_server.py"
nssm set R2NasWebhook AppDirectory $ProjectDir
nssm set R2NasWebhook DisplayName "R2 NAS Webhook Server"
nssm set R2NasWebhook Start SERVICE_AUTO_START
nssm set R2NasWebhook AppStdout "C:\ProgramData\R2NasSync\webhook_stdout.log"
nssm set R2NasWebhook AppStderr "C:\ProgramData\R2NasSync\webhook_stderr.log"
```

### 6d. Start both services

```powershell
nssm start R2NasSyncDaemon
nssm start R2NasWebhook

# Check status
nssm status R2NasSyncDaemon
nssm status R2NasWebhook
```

Both services will now:
- **Start automatically on Windows boot** (even before login)
- **Restart automatically if they crash**
- **Log to** `C:\ProgramData\R2NasSync\`

### Managing services

```powershell
# Stop
nssm stop R2NasSyncDaemon

# Restart
nssm restart R2NasSyncDaemon

# Remove service completely
nssm remove R2NasSyncDaemon confirm

# Or use the GUI editor
nssm edit R2NasSyncDaemon
```

---

## Step 7 — Router Port Forwarding

In your router admin panel, add:

| Field | Value |
|-------|-------|
| Protocol | TCP |
| External Port | 8765 |
| Internal IP | Your Windows PC LAN IP (run `ipconfig` to find it) |
| Internal Port | 8765 |

Test from outside your network (use your phone's mobile data):
```
curl http://YOUR_PUBLIC_IP:8765/health
# Expected: {"db": "ok", "status": "ok", "timestamp": ...}
```

> [!IMPORTANT]
> The webhook server is what your public IP needs to reach. The NAS itself does **not** need to be port-forwarded — only your Windows PC does.

---

## Step 8 — Deploy Cloudflare Worker (Optional — push mode)

> Skip this for now — the 5-min poll is free and works great.
> Only do this if you need **instant** (<1s) sync when a file is uploaded.
> Requires **Workers Paid** plan (\$5/month).

```bash
npm install -g wrangler
wrangler login
npx wrangler queues create mlops-sync-queue
npx wrangler secret put NAS_WEBHOOK_URL   # http://YOUR_PUBLIC_IP:8765/webhook
npx wrangler secret put WEBHOOK_SECRET    # same as in your .env
npx wrangler deploy

# Enable R2 event notifications
npx wrangler r2 bucket notification create mlops-datasets \
  --event-type object-create \
  --queue mlops-sync-queue \
  --prefix datasets/ \
  --suffix .zip
```

---

## R2 Cost Reference

| What | Class | Free Tier | After Free |
|------|-------|-----------|------------|
| Poll LIST every 5 min | A | 1M ops/month | \$4.50/M |
| HEAD per new file | B | 10M ops/month | \$0.36/M |
| GET per new file (download) | B | 10M ops/month | \$0.36/M |
| **Egress** (data downloaded) | — | **FREE** | **\$0** |

At 100 files/month + 5-min poll = **effectively \$0/month** (well inside free tier).

---

## File Layout

R2 key paths are mirrored exactly onto the NAS:

```
R2:  datasets/experiment_001/raw_data.zip
NAS: Z:\mlops_archive\datasets\experiment_001\raw_data.zip
```

---

## Monitoring

```powershell
# Live daemon log
Get-Content "C:\ProgramData\R2NasSync\sync.log" -Wait -Tail 50

# Check sync state
sqlite3 "C:\ProgramData\R2NasSync\sync_ledger.db" `
  "SELECT file_key, status, downloaded_bytes, total_size FROM sync_files ORDER BY first_seen_at DESC LIMIT 20;"

# Check pending webhook jobs
sqlite3 "C:\ProgramData\R2NasSync\sync_ledger.db" `
  "SELECT * FROM pending_jobs WHERE claimed = 0;"

# Service events in Windows Event Viewer
Get-EventLog -LogName Application -Source NSSM -Newest 20
```

---

## Troubleshooting

| Symptom | Fix |
|---------|-----|
| `R2 connection FAILED` | Check `ACCESS_KEY`, `SECRET_KEY`, `CF_ACCOUNT_ID`, bucket name in `.env` |
| Files land in wrong folder | Check `NAS_MOUNT_PATH` matches your mapped drive and `Z:` is connected |
| Mapped drive not available at boot | Run `cmdkey` command from Step 1 to store NAS credentials |
| Webhook 401 `Invalid signature` | `WEBHOOK_SECRET` mismatch between `.env` and Worker secrets |
| Webhook 401 `Request too old` | PC clock out of sync — run `w32tm /resync /force` as admin |
| `waitress is not installed` | Run `pip install waitress` |
| Port 8765 not reachable | Check Windows Firewall: allow port 8765 inbound TCP |
| Downloads stop after PC sleep | Disable sleep in Windows Power Options for the sync PC |

### Open Windows Firewall for port 8765

```powershell
New-NetFirewallRule -DisplayName "R2 NAS Webhook" `
  -Direction Inbound -Protocol TCP -LocalPort 8765 -Action Allow
```
