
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

    // 👇 await the API call
    const result = await triggerCase();
    console.log("📨 API result:", result);
    // 107616090
    // cleanup
    await conn.close();
    await pool.close(0);
    console.log("🔌 Oracle connections closed");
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




