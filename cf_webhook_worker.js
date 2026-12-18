/**
 * cf_webhook_worker.js
 * ====================
 * Cloudflare Worker — Queue Consumer.
 *
 * This worker is OPTIONAL. It enables event-driven push (sub-second latency)
 * instead of waiting for the NAS to poll R2 every 5 minutes.
 *
 * Architecture:
 *   R2 Bucket (PutObject) → Cloudflare Queue → THIS WORKER → POST /webhook on NAS
 *
 * How to use (requires Workers Paid plan for R2 event notifications):
 *   1. Deploy this worker via Wrangler (see SETUP.md)
 *   2. Bind the Queue as a consumer (wrangler.toml)
 *   3. Enable R2 event notifications: wrangler r2 bucket notification create ...
 *
 * If you are on the FREE plan, you DON'T need this file.
 * The nas_sync_daemon.py polls R2 directly and costs nothing extra.
 *
 * Environment Variables (set in Cloudflare Worker dashboard → Settings → Variables):
 *   NAS_WEBHOOK_URL  — e.g. http://1.2.3.4:8765/webhook
 *   WEBHOOK_SECRET   — same value as in your NAS .env
 */

const WATCHED_ACTIONS = new Set([
  "PutObject",
  "CopyObject",
  "CompleteMultipartUpload",
]);

const WATCH_PREFIX = "datasets/";
const SUFFIX_FILTER = ".zip";

// Maximum time to wait for the NAS to respond (ms)
const NAS_TIMEOUT_MS = 15_000;

export default {
  /**
   * Queue handler — called by Cloudflare with a batch of R2 events.
   *
   * @param {MessageBatch} batch
   * @param {object} env
   */
  async queue(batch, env) {
    const nasUrl = env.NAS_WEBHOOK_URL;
    const secret = env.WEBHOOK_SECRET;

    if (!nasUrl || !secret) {
      console.error(
        "FATAL: NAS_WEBHOOK_URL or WEBHOOK_SECRET env var is not set on the Worker. " +
          "Configure them in the Cloudflare dashboard → Worker → Settings → Variables."
      );
      // Retry the whole batch — don't ack anything until we're configured
      batch.retryAll();
      return;
    }

    for (const message of batch.messages) {
      const event = message.body;

      try {
        // ── Filter by action type ─────────────────────────────────────────────
        if (!WATCHED_ACTIONS.has(event?.action)) {
          console.log(`Ignoring event action=${event?.action}`);
          message.ack(); // Remove from queue — we don't care about this event
          continue;
        }

        const fileKey = event?.object?.key ?? "";
        const fileSize = event?.object?.size ?? 0;

        // ── Filter by prefix ──────────────────────────────────────────────────
        if (!fileKey.startsWith(WATCH_PREFIX)) {
          console.log(`Ignoring key outside watch prefix: ${fileKey}`);
          message.ack();
          continue;
        }

        // ── Filter by suffix ──────────────────────────────────────────────────
        if (!fileKey.toLowerCase().endsWith(SUFFIX_FILTER)) {
          console.log(`Ignoring non-zip key: ${fileKey}`);
          message.ack();
          continue;
        }

        // ── Skip zero-byte objects (aborted uploads, etc.) ────────────────────
        if (fileSize === 0) {
          console.log(`Ignoring zero-byte object: ${fileKey}`);
          message.ack();
          continue;
        }

        console.log(`Processing event: action=${event.action} key=${fileKey} size=${fileSize}`);

        // ── Build signed request ──────────────────────────────────────────────
        const bodyJson = JSON.stringify(event);
        const timestamp = Math.floor(Date.now() / 1000).toString();

        // HMAC-SHA256 over "<timestamp>:<body_bytes>"
        const sigHex = await computeHmacSha256(secret, timestamp, bodyJson);

        // ── POST to NAS webhook with timeout ──────────────────────────────────
        const controller = new AbortController();
        const timeoutId = setTimeout(() => controller.abort(), NAS_TIMEOUT_MS);

        let response;
        try {
          response = await fetch(nasUrl, {
            method: "POST",
            signal: controller.signal,
            headers: {
              "Content-Type": "application/json",
              "X-Signature": `hmac-sha256=${sigHex}`,
              "X-Timestamp": timestamp,
              // Helps NAS identify Cloudflare as the source
              "User-Agent": "CloudflareR2SyncWorker/1.0",
            },
            body: bodyJson,
          });
        } finally {
          clearTimeout(timeoutId);
        }

        if (!response.ok) {
          // NAS returned a non-2xx status.
          // 4xx (bad request / auth failure) = don't retry — it's our config fault.
          // 5xx (server error) = retry — NAS may be temporarily overloaded.
          if (response.status >= 400 && response.status < 500) {
            console.error(
              `NAS returned ${response.status} for ${fileKey} — ` +
                "check WEBHOOK_SECRET and NAS logs. NOT retrying."
            );
            message.ack(); // Don't retry 4xx — it will keep failing
          } else {
            console.error(
              `NAS returned ${response.status} for ${fileKey} — will retry`
            );
            message.retry(); // 5xx: retry with CF Queue backoff
          }
          continue;
        }

        console.log(`Successfully notified NAS for ${fileKey}`);
        message.ack();
      } catch (err) {
        if (err.name === "AbortError") {
          console.error(`NAS webhook timed out after ${NAS_TIMEOUT_MS}ms for ${message.body?.object?.key}`);
        } else {
          console.error(`Unexpected error processing message: ${err}`);
        }
        // Network errors (NAS offline, DNS failure) → retry
        // CF Queue will back off exponentially and retry up to 14 days
        message.retry();
      }
    }
  },
};

/**
 * Compute HMAC-SHA256 signature.
 *
 * Signs the string: "<timestamp>:<bodyJson>"
 * This binds the timestamp to the body to prevent replay attacks where
 * an attacker could reuse a valid body with a different timestamp.
 *
 * @param {string} secret
 * @param {string} timestamp
 * @param {string} bodyJson
 * @returns {Promise<string>} hex-encoded signature
 */
async function computeHmacSha256(secret, timestamp, bodyJson) {
  const encoder = new TextEncoder();

  const key = await crypto.subtle.importKey(
    "raw",
    encoder.encode(secret),
    { name: "HMAC", hash: "SHA-256" },
    false,
    ["sign"]
  );

  // Match what Python does: timestamp_bytes + ":" + body_bytes
  const signingData = encoder.encode(`${timestamp}:${bodyJson}`);

  const signatureBuffer = await crypto.subtle.sign("HMAC", key, signingData);

  return Array.from(new Uint8Array(signatureBuffer))
    .map((b) => b.toString(16).padStart(2, "0"))
    .join("");
}
