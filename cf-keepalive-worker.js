// Cloudflare Worker Cron keepalive (dat Cron Trigger: */10 * * * *)
// Thay <YOUR_APP> bang ten Render Web Service cua ban.
const TARGET = "https://<YOUR_APP>.onrender.com/health/live";

async function ping() {
  const res = await fetch(TARGET, {
    headers: { "User-Agent": "mbbank-keepalive-worker" },
  });
  return { ok: res.ok, status: res.status, ts: new Date().toISOString() };
}

export default {
  async fetch() {
    const result = await ping();
    return Response.json(result, { status: result.ok ? 200 : 502 });
  },
  async scheduled(_controller, _env, ctx) {
    ctx.waitUntil(ping().then((r) => console.info("keepalive", r)));
  },
};
