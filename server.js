// ==========================================================
// server.js — WhatsApp Bot Manager (multi-bot, persistent, self-healing)
// Upgrades:
// - Provides raw QR payload + dataURL
// - Server-Sent Events (SSE) for live QR / status updates
// - Spawn queue with concurrency limit to avoid resource exhaustion
// - Additional puppeteer args and safer defaults for scale
// - Admin endpoints to fetch QR text or subscribe to events
// - Only allows known bot routes, blocks unknown routes
// ==========================================================
require("dotenv").config();
const express = require("express");
const fs = require("fs");
const path = require("path");
const qrcode = require("qrcode");
const { Client, LocalAuth } = require("whatsapp-web.js");

const app = express();
app.use(express.json());

// ---------- Config ----------
const PORT = process.env.PORT || 8080;
const DATA_ROOT = process.env.DATA_ROOT || "/mnt/data";
const AUTH_ROOT = `${DATA_ROOT}/.wwebjs_auth`;
const ADMIN_TOKEN = process.env.ADMIN_TOKEN || "change-me";
const MAX_CONCURRENT_SPAWNS = parseInt(
  process.env.MAX_CONCURRENT_SPAWNS || "6",
  10
);
const MAX_BOTS = parseInt(process.env.MAX_BOTS || "150", 10);

const ensureDir = (p) => {
  try {
    fs.mkdirSync(p, { recursive: true });
  } catch (e) {
    console.error("Failed to create dir:", p, e);
  }
};
ensureDir(DATA_ROOT);
ensureDir(AUTH_ROOT);

function cleanChromeLocks(profileDir) {
  const patterns = [
    /^Singleton(Lock|Cookie|Socket|Tabs)$/i,
    /^DevToolsActivePort$/i,
    /^BrowserMetrics-spare-file$/i,
  ];
  try {
    const files = fs.readdirSync(profileDir, { withFileTypes: true });
    for (const f of files) {
      if (!f.isFile()) continue;
      if (patterns.some((rx) => rx.test(f.name))) {
        try {
          fs.unlinkSync(path.join(profileDir, f.name));
        } catch {}
      }
    }
  } catch {}
}

const REG_FILE = `${DATA_ROOT}/bots_registry.json`;
function loadRegistry() {
  try {
    const raw = fs.readFileSync(REG_FILE, "utf8");
    const arr = JSON.parse(raw);
    return Array.isArray(arr) ? arr : [];
  } catch {
    return [];
  }
}
function saveRegistry(list) {
  try {
    fs.writeFileSync(REG_FILE, JSON.stringify(list, null, 2));
  } catch (e) {
    console.error("Registry save failed:", e);
  }
}
let botRegistry = loadRegistry();

const bots = new Map();
const spawnQueue = [];
let activeSpawns = 0;
function scheduleSpawn(botId) {
  return new Promise((resolve, reject) => {
    spawnQueue.push({ botId, resolve, reject });
    processQueue();
  });
}
async function processQueue() {
  if (activeSpawns >= MAX_CONCURRENT_SPAWNS) return;
  const job = spawnQueue.shift();
  if (!job) return;
  activeSpawns++;
  try {
    const created = await createBotInternal(job.botId);
    job.resolve(created);
  } catch (e) {
    job.reject(e);
  } finally {
    activeSpawns--;
    setImmediate(processQueue);
  }
}

async function createBotInternal(botId) {
  if (bots.has(botId)) return bots.get(botId);
  const dataPath = `${AUTH_ROOT}/${botId}`;
  ensureDir(dataPath);
  let latestQRCode = null;
  let latestQRDataUrl = null;
  let readyFlag = false;
  let spawning = false;
  let restarting = false;
  const sseClients = new Set();
  function broadcastSSE(event, payload) {
    const body = `event: ${event}\ndata: ${JSON.stringify(payload)}\n\n`;
    for (const res of sseClients) {
      try {
        res.write(body);
      } catch {
        sseClients.delete(res);
      }
    }
  }
  const entry = {
    client: null,
    isReady: () => readyFlag,
    getQR: () => ({ raw: latestQRCode, dataUrl: latestQRDataUrl }),
    addSseClient(res) {
      sseClients.add(res);
      res.write(
        `event: status\ndata: ${JSON.stringify({ ready: readyFlag })}\n\n`
      );
    },
    async restart(reason = "unknown") {
      if (restarting) return;
      restarting = true;
      try {
        if (entry.client) {
          try {
            await entry.client.destroy();
          } catch (e) {
            console.warn(`[${botId}] destroy error:`, e);
          }
          entry.client = null;
        }
      } finally {
        setTimeout(() => {
          scheduleSpawn(botId)
            .catch((e) => console.error(`[${botId}] spawn error`, e))
            .finally(() => {
              restarting = false;
            });
        }, 3000);
      }
    },
    closeSseClients() {
      for (const res of sseClients) {
        try {
          res.end();
        } catch {}
      }
      sseClients.clear();
    },
  };
  async function spawnClient() {
    if (spawning) return;
    spawning = true;
    readyFlag = false;
    latestQRCode = null;
    latestQRDataUrl = null;
    cleanChromeLocks(dataPath);
    const puppeteerArgs = [
      "--no-sandbox",
      "--disable-setuid-sandbox",
      "--disable-dev-shm-usage",
      "--disable-gpu",
      "--disable-extensions",
      "--no-first-run",
      "--no-zygote",
      "--single-process",
      "--disable-background-networking",
      "--disable-background-timer-throttling",
      "--disable-client-side-phishing-detection",
      "--disable-default-apps",
      "--disable-hang-monitor",
      "--disable-popup-blocking",
      "--disable-prompt-on-repost",
      "--disable-web-security",
      "--disable-sync",
      "--metrics-recording-only",
      "--no-sandbox",
    ];
    const client = new Client({
      authStrategy: new LocalAuth({ clientId: botId, dataPath }),
      takeoverOnConflict: true,
      takeoverTimeoutMs: 2000,
      restartOnAuthFail: true,
      puppeteer: {
        headless: true,
        executablePath: process.env.CHROMIUM_PATH || undefined,
        args: puppeteerArgs,
        defaultViewport: { width: 800, height: 600 },
      },
    });

    client.on("qr", async (qr) => {
      latestQRCode = qr;
      try {
        latestQRDataUrl = await qrcode.toDataURL(qr);
      } catch {
        latestQRDataUrl = null;
      }
      readyFlag = false;
      broadcastSSE("qr", { raw: latestQRCode });
      console.log(`[${botId}] QR generated`);
    });
    client.on("authenticated", () => {
      readyFlag = true;
      latestQRCode = null;
      latestQRDataUrl = null;
      broadcastSSE("status", { ready: true });
      console.log(`[${botId}] Authenticated`);
    });
    client.on("ready", () => {
      readyFlag = true;
      broadcastSSE("status", { ready: true });
      console.log(`[${botId}] Ready`);
    });
    client.on("auth_failure", (msg) => {
      readyFlag = false;
      broadcastSSE("status", { ready: false, reason: "auth_failure" });
      setTimeout(() => entry.restart("auth_failure"), 500);
    });
    client.on("disconnected", (reason) => {
      readyFlag = false;
      broadcastSSE("status", { ready: false, reason });
      setTimeout(() => entry.restart(`disconnected:${reason}`), 500);
    });
    client.on("message", (msg) => {
      if (!msg.from.endsWith("@g.us"))
        console.log(`[${botId}] ${msg.from}: ${msg.body}`);
    });

    entry.client = client;
    try {
      await client.initialize();
    } catch (e) {
      broadcastSSE("error", { message: e && (e.message || String(e)) });
      console.error(`[${botId}] initialize error:`, e);
    } finally {
      spawning = false;
    }
  }
  await spawnClient();
  bots.set(botId, entry);
  return entry;
}
async function createBot(botId) {
  if (bots.size >= MAX_BOTS) throw new Error("max bots limit reached");
  return scheduleSpawn(botId);
}

process.setMaxListeners(0);
process.on("unhandledRejection", (err) =>
  console.error("UNHANDLED REJECTION:", err)
);
process.on("uncaughtException", (err) =>
  console.error("UNCAUGHT EXCEPTION:", err)
);

function requireAdmin(req, res, next) {
  const token = req.headers["x-admin-token"] || req.query.token;
  if (!token || token !== ADMIN_TOKEN)
    return res.status(401).json({ ok: false, error: "unauthorized" });
  next();
}

app.get("/healthz", (_req, res) => {
  const total = bots.size;
  const ready = [...bots.values()].filter(
    (b) => b.isReady && b.isReady()
  ).length;
  res.json({ ok: true, total, ready, activeSpawns, queue: spawnQueue.length });
});

// ----- Only allow existing bots routes -----
app.get("/bots/:botId", (req, res) => {
  const { botId } = req.params;
  if (!bots.has(botId)) return res.status(404).send("Bot not found");
  const bot = bots.get(botId);
  const isReady = bot.isReady();
  const qr = bot.getQR().dataUrl;
  const html = `<meta http-equiv="refresh" content="5"><style>body{font-family:Arial;text-align:center;padding-top:40px;}img{width:240px;margin-top:20px}.status{font-size:1.1rem;margin-top:10px;}</style><h2>WhatsApp Bot: ${botId}</h2>${
    !isReady && qr
      ? `<div class="status">📱 Waiting for login...</div><img src="${qr}"/>`
      : isReady
      ? `<div class="status">✅ Connected successfully!</div>`
      : `<div class="status">⏳ Initializing...</div>`
  }<p><a href="/">Back to list</a></p>`;
  res.send(html);
});

app.get("/", (_req, res) => {
  const list = [...bots.entries()]
    .map(
      ([id, b]) =>
        `<li>${b.isReady() ? "🟢" : "🔴"} <a href="/bots/${id}">${id}</a></li>`
    )
    .join("");
  res.send(
    `<h1>WhatsApp Bot Manager</h1><p>Use <code>POST /bots</code> (admin) to add new bots.</p><ul>${
      list || "<li>No bots yet.</li>"
    }</ul><style>body{font-family:Arial;padding:20px;}li{margin:5px 0;}</style>`
  );
});

app.post("/bots", requireAdmin, async (req, res) => {
  const { botId } = req.body || {};
  if (!botId)
    return res.status(400).json({ ok: false, error: "botId required" });
  if (bots.has(botId))
    return res.json({
      ok: true,
      alreadyExists: true,
      statusUrl: `/bots/${botId}`,
    });
  try {
    await createBot(botId);
    if (!botRegistry.includes(botId)) {
      botRegistry.push(botId);
      saveRegistry(botRegistry);
    }
    res.json({ ok: true, statusUrl: `/bots/${botId}` });
  } catch (e) {
    res.status(500).json({ ok: false, error: String(e) });
  }
});
app.get("/admin/bots", requireAdmin, (_req, res) =>
  res.json({ ok: true, bots: [...bots.keys()] })
);
app.delete("/bots/:botId", requireAdmin, async (req, res) => {
  const { botId } = req.params;
  if (!bots.has(botId))
    return res.status(404).json({ ok: false, error: "not_found" });
  const bot = bots.get(botId);
  try {
    if (bot.client) await bot.client.destroy();
  } catch {}
  bot.closeSseClients?.();
  bots.delete(botId);
  botRegistry = botRegistry.filter((id) => id !== botId);
  saveRegistry(botRegistry);
  res.json({ ok: true });
});
app.get("/bots/:botId/qr", requireAdmin, (req, res) => {
  const { botId } = req.params;
  if (!bots.has(botId))
    return res.status(404).json({ ok: false, error: "not_found" });
  const qr = bots.get(botId).getQR();
  res.json({ ok: true, qr });
});
app.get("/bots/:botId/stream", requireAdmin, (req, res) => {
  const { botId } = req.params;
  if (!bots.has(botId))
    return res.status(404).json({ ok: false, error: "not_found" });
  res.set({
    "Content-Type": "text/event-stream",
    "Cache-Control": "no-cache",
    Connection: "keep-alive",
  });
  res.flushHeaders?.();
  bots.get(botId).addSseClient(res);
  req.on("close", () => {
    try {
      bots.get(botId).sseClients?.delete(res);
    } catch {}
  });
});

(async () => {
  const bootList = process.env.BOT_IDS
    ? process.env.BOT_IDS.split(",")
        .map((s) => s.trim())
        .filter(Boolean)
    : botRegistry;
  if (bootList.length > 0)
    console.log("🔁 Boot spawning bots:", bootList.join(", "));
  else console.log("ℹ No bots to auto-spawn (registry empty).");
  for (const id of bootList) {
    try {
      await createBot(id);
    } catch (e) {
      console.error(`Boot spawn ${id} failed:`, e);
    }
    await new Promise((r) => setTimeout(r, 400));
  }
})();

app.listen(PORT, "0.0.0.0", () => {
  console.log(`🌐 Manager listening on :${PORT}`);
  console.log("🔐 Admin: use header X-ADMIN-TOKEN with your token");
});
