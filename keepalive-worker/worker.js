async function ping(targetUrl) {
  if (!targetUrl || targetUrl.includes("REPLACE_WITH_YOUR_APP")) {
    return { ok: false, status: 0, error: "TARGET_URL not configured", ts: new Date().toISOString() };
  }
  const res = await fetch(targetUrl, {
    headers: { "User-Agent": "mbbank-keepalive-worker" },
  });
  return { ok: res.ok, status: res.status, ts: new Date().toISOString() };
}

export default {
  async fetch(_request, env) {
    const result = await ping(env.TARGET_URL);
    return Response.json(result, { status: result.ok ? 200 : 502 });
  },
  async scheduled(_controller, env, ctx) {
    ctx.waitUntil(ping(env.TARGET_URL).then((r) => console.info("keepalive", r)));
  },
};
