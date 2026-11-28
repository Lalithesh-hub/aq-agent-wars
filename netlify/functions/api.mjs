const allowedPaths = new Set(["/api/report", "/api/location"]);

function jsonResponse(body, status) {
  return new Response(JSON.stringify(body), {
    status,
    headers: { "content-type": "application/json; charset=utf-8" },
  });
}

export default async function proxyApi(request) {
  const incomingUrl = new URL(request.url);
  if (!allowedPaths.has(incomingUrl.pathname)) {
    return jsonResponse({ detail: "Not found." }, 404);
  }

  const apiBaseUrl = process.env.API_BASE_URL;
  if (!apiBaseUrl) {
    return jsonResponse({ detail: "The API service is not configured." }, 503);
  }

  let destination;
  try {
    destination = new URL(`${incomingUrl.pathname}${incomingUrl.search}`, apiBaseUrl);
  } catch {
    return jsonResponse({ detail: "The API service URL is invalid." }, 503);
  }

  try {
    const upstream = await fetch(destination, {
      method: "GET",
      headers: { accept: request.headers.get("accept") ?? "application/json" },
    });
    const headers = new Headers();
    for (const name of ["cache-control", "content-type", "retry-after"]) {
      const value = upstream.headers.get(name);
      if (value) headers.set(name, value);
    }
    return new Response(upstream.body, { status: upstream.status, headers });
  } catch {
    return jsonResponse({ detail: "The API service could not be reached." }, 502);
  }
}

export const config = {
  method: ["GET"],
  path: "/api/*",
};