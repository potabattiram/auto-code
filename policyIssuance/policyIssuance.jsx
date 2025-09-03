// File: agg_case_trigger.js
// Usage:
//   1) npm i oracledb axios dotenv
//   2) Create .env (see template below) or rely on defaults
//   3) node agg_case_trigger.js
//
// Notes:
// - This script processes quotes sequentially (one-by-one) as requested.
// - It performs two checks on policy_audit (immediately and after 2 minutes).
// - If still no record, it performs a 10..1 countdown with a final safety check before triggering.
// - Set DRY_RUN=1 to test without calling the external API.

require("dotenv").config();
const oracledb = require("oracledb");
const axios = require("axios");
const https = require("https");
const agent = new https.Agent({
  rejectUnauthorized: false, // ❗ disables SSL verification (use only for testing!)
});
// ---------- Config ----------
const CONFIG = {
  // Oracle (defaults from your message; can be overridden by env)
  host: process.env.ORCL_HOST || "10.102.0.38",
  port: process.env.ORCL_PORT || "1521",
  service: process.env.ORCL_SER || "NEUTRNOS.client.exaprod.oraclevcn.com",
  user: process.env.ORCL_USER || "DIGITAL",
  password: process.env.ORCL_KEY || "l#phi1Ag",

  // Business logic
  statusId: Number(process.env.STATUS_ID || 11),
  tenantMin: Number(process.env.TENANT_MIN || 10000), // AGG threshold
  waitBeforeRecheckMs: Number(process.env.WAIT_BEFORE_RECHECK_MS || 120000), // 2 minutes
  countdownStart: Number(process.env.COUNTDOWN_START || 10),
  pauseBetweenQuotesMs: Number(process.env.PAUSE_BETWEEN_QUOTES_MS || 0), // optional gap between items

  // API
  apiUrl:
    process.env.CASE_API_URL ||
    "https://neutrinos-alpha-motor-sales.alrajhitakaful.com/caseservice/case/instance/create",
  requestTimeoutMs: Number(process.env.REQUEST_TIMEOUT_MS || 30000),
  dryRun: String(process.env.DRY_RUN || "0") === "1",
};

// ---------- Helpers ----------
const sleep = (ms) => new Promise((r) => setTimeout(r, ms));

// Add this at top of your file:
const CONCURRENCY = Number(process.env.CONCURRENCY || 3); // run 3 quotes in parallel

// Replace the for-loop in main() with this concurrency handler:
async function runWithConcurrency(quotes, conn, concurrency) {
  let index = 0;

  async function worker(workerId) {
    while (index < quotes.length) {
      const currentIndex = index++;
      const quote = quotes[currentIndex];
      try {
        console.log(`👷 Worker-${workerId} picked quote ${quote.id}`);
        await processOneQuote(conn, quote, currentIndex, quotes.length);
      } catch (err) {
        console.error(`💥 Error in Worker-${workerId} for quote ${quote.id}:`, err);
      }
    }
  }

  // Launch N workers
  const workers = [];
  for (let w = 1; w <= concurrency; w++) {
    workers.push(worker(w));
  }
  await Promise.all(workers);
}



function connectString() {
  return `${CONFIG.host}:${CONFIG.port}/${CONFIG.service}`;
}

function buildPayload(quoteId) {
  return {
    caseType: "CREATE_AGGREGATOR_POLICY",
    caseData: {
      quote_id: quoteId,
      skipNajmUpload: false,
      generateERPReceipt: false,
      business_type: "AGG",
    },
    wfData: {
      quote_id: quoteId,
      skipNajmUpload: false,
      generateERPReceipt: false,
      business_type: "AGG",
    },
  };
}

async function triggerCase(quoteId) {
  const payload = buildPayload(quoteId);
  if (CONFIG.dryRun) {
    console.log(
      `[DRY RUN] Would trigger create-case for quote_id=${quoteId} with payload: ${JSON.stringify(
        payload
      )}`
    );
    return { status: "DRY_RUN", data: null };
  }
  const client = axios.create({ timeout: CONFIG.requestTimeoutMs , httpsAgent: agent });
  const res = await client.post(CONFIG.apiUrl, payload, {
    headers: {
      accept: "application/json",
      "Content-Type": "application/json",
    },
  });
  return { status: res.status, data: res.data };
  // return console.log(`Triggered ${quoteId}`);
}

// Try lower-case quoted first (consistent with DIGITAL."quote"), then unquoted uppercase as fallback.
async function policyAuditHasRecord(conn, quoteId) {
  const opts = { outFormat: oracledb.OUT_FORMAT_OBJECT };
  const tries = [
    `SELECT 1 AS CNT FROM DIGITAL."policy_audit" WHERE "quote_id" = :id AND ROWNUM = 1`,
    `SELECT 1 AS CNT FROM DIGITAL.policy_audit WHERE quote_id = :id AND ROWNUM = 1`,
  ];
  for (const sql of tries) {
    try {
      const res = await conn.execute(sql, { id: quoteId }, opts);
      if (res.rows && res.rows.length > 0) return true;
    } catch (e) {
      // Silently try next variant if table/column case doesn't match; otherwise continue.
      // e.errorNum === 942 (table/view does not exist) could happen if case differs.
      continue;
    }
  }
  return false;
}

async function fetchAggQuotes(conn) {
  const sql = `
    SELECT "id" AS ID, "tenant_id" AS TENANT_ID
    FROM DIGITAL."quote"
    WHERE "status_id" = :statusId
      AND "tenant_id" > :tenantMin
  `;
  const binds = { statusId: CONFIG.statusId, tenantMin: CONFIG.tenantMin };
  const opts = { outFormat: oracledb.OUT_FORMAT_OBJECT };
  const res = await conn.execute(sql, binds, opts);
  const rows = (res.rows || []).map((r) => ({
    id: Number(r.ID),
    tenant_id: Number(r.TENANT_ID),
  }));
  return rows;
}

async function processOneQuote(conn, quote, index, total) {
  const qid = Number(quote.id);
  const tenantId = Number(quote.tenant_id);

  console.log(
    `\n[${index + 1}/${total}] ▶️  Quote ID=${qid}, tenant_id=${tenantId} (AGG Quote)`
  );

  if (!(tenantId > CONFIG.tenantMin)) {
    console.log(
      `⏭️  Skipping: tenant_id (${tenantId}) is not > ${CONFIG.tenantMin}.`
    );
    return;
  }

  console.log(
    `🔎 Checking policy_audit for quote_id=${qid} (first check)...`
  );
  const first = await policyAuditHasRecord(conn, qid);
  if (first) {
    console.log(
      `✅ policy_audit record already exists for quote_id=${qid}. No trigger.`
    );
    return;
  }

  console.log(
    `⏳ No record yet for quote_id=${qid}. Waiting ${
      CONFIG.waitBeforeRecheckMs / 1000
    }s before re-check...`
  );
  await sleep(CONFIG.waitBeforeRecheckMs);

  console.log(
    `🔎 Re-checking policy_audit for quote_id=${qid} (second check)...`
  );
  const second = await policyAuditHasRecord(conn, qid);
  if (second) {
    console.log(
      `✅ policy_audit record appeared for quote_id=${qid} after wait. No trigger.`
    );
    return;
  }

  console.log(
    `⚠️  Still no policy_audit record for quote_id=${qid}. Preparing to trigger...`
  );

  // Safety countdown with a last-moment check at T-3s and at T-1s
  for (let s = CONFIG.countdownStart; s >= 1; s--) {
    console.log(`Now in ${s}...`);
    await sleep(1000);

    if (s === 3 || s === 1) {
      const exists = await policyAuditHasRecord(conn, qid);
      if (exists) {
        console.log(
          `⏹️  Abort at T-${s}s: policy_audit record detected for quote_id=${qid}.`
        );
        return;
      }
    }
  }

  console.log(`🚀 Triggering create-case for quote_id=${qid}...`);
  try {
    const { status, data } = await triggerCase(qid);
    console.log(`📨 API status: ${status}`);
    if (data) console.log(`📦 API response: ${JSON.stringify(data)}`);
    console.log(`✅ Done with quote_id=${qid}`);
  } catch (e) {
    const status = e?.response?.status;
    const body = e?.response?.data;
    console.error(
      `❌ API error for quote_id=${qid}: ${status || ""} ${
        body ? JSON.stringify(body) : e.message
      }`
    );
  }
}

async function main() {
  let pool;
  try {
    pool = await oracledb.createPool({
      user: CONFIG.user,
      password: CONFIG.password,
      connectString: connectString(),
      poolMin: 1,
      poolMax: 2,
      poolIncrement: 1,
    });

    const conn = await pool.getConnection();
    console.log("✅ Connected to Oracle");

    while (true) {
      // Fetch AGG quotes
      const quotes = await fetchAggQuotes(conn);
      console.log(
        `📊 AGG Quotes found (status_id=${CONFIG.statusId}, tenant_id>${CONFIG.tenantMin}): ${quotes.length}`
      );

      if (quotes.length === 0) {
        console.log("✅ No AGG quotes left. Exiting loop.");
        break; // exit while loop
      }

      // 🔥 Process with concurrency (3 at a time)
      await runWithConcurrency(quotes, conn, CONCURRENCY);

      console.log("🔄 Re-checking for new AGG quotes...");
      await sleep(10_000); // wait 10s before recheck (tune as needed)
    }

    await conn.close();
    console.log("🔌 DB connection released");
    await pool.close(0);
    console.log("🔌 Connection pool closed");
  } catch (err) {
    console.error("💥 Fatal error:", err);
    try {
      if (pool) await pool.close(0);
    } catch (_) {}
  }
}



process.on("SIGINT", async () => {
  console.log("\n🛑 Caught SIGINT. Exiting gracefully...");
  process.exit(0);
});

main();
