const CORS = {
  "Access-Control-Allow-Origin": "*",
  "Access-Control-Allow-Methods": "GET, HEAD, OPTIONS",
  "Access-Control-Allow-Headers": "Authorization, Content-Type",
  "Access-Control-Max-Age": "86400",
};

function authorized(request, env) {
  if (!env.PRIVATE_API_KEY) return false;
  const auth = request.headers.get("Authorization") || "";
  return auth === `Bearer ${env.PRIVATE_API_KEY}`;
}

export default {
  async fetch(request, env) {
    const url = new URL(request.url);
    let key = decodeURIComponent(url.pathname.replace(/^\/+/, ""));

    if (request.method === "OPTIONS") {
      return new Response(null, { status: 204, headers: CORS });
    }
    if (request.method !== "GET" && request.method !== "HEAD") {
      return new Response("Method not allowed", { status: 405, headers: CORS });
    }
    if (!key || key.endsWith("/") || key.includes("..") || key.includes("\\") || key.includes("\0")) {
      return new Response("Not found", { status: 404, headers: CORS });
    }

    const isPublic = key.startsWith("public/");
    const isPrivate = key.startsWith("private/");

    if (!isPublic && !isPrivate) {
      return new Response("Not found", { status: 404, headers: CORS });
    }
    if (isPrivate && !authorized(request, env)) {
      return new Response("Unauthorized", { status: 401, headers: CORS });
    }

    const obj = await env.BUCKET.get(key);
    if (!obj) {
      return new Response("Not found", { status: 404, headers: CORS });
    }

    const headers = new Headers(CORS);
    headers.set("Content-Type", obj.httpMetadata?.contentType || "application/json; charset=utf-8");
    headers.set(
      "Cache-Control",
      isPublic ? "public, max-age=300, s-maxage=300" : "private, no-store"
    );
    headers.set("ETag", obj.httpEtag);
    return new Response(obj.body, { status: 200, headers });
  },
};
