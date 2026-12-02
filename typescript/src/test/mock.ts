// A local stand-in for the SpecStream API: the same replies and cases as python/tests/mock_specstream.py.
// "bad-key" gets 401; a query with "busy" gets one 503 with Retry-After: 0; "nothing" gets no sources;
// "nulls" gets sources with null fields; an extract URL with "blocked" comes back blocked with no text.
import { createServer, type IncomingMessage, type ServerResponse } from "node:http";
import type { AddressInfo } from "node:net";

export interface Call {
  path: string;
  body: Record<string, unknown>;
  headers: IncomingMessage["headers"];
}

export async function startMock() {
  const calls: Call[] = [];
  const busySeen = new Set<string>();
  const send = (res: ServerResponse, status: number, body: unknown, headers: Record<string, string> = {}) => {
    res.writeHead(status, { "Content-Type": "application/json", ...headers });
    res.end(JSON.stringify(body));
  };
  const server = createServer(async (req, res) => {
    let raw = "";
    for await (const chunk of req) raw += chunk;
    const body = raw ? JSON.parse(raw) : {};
    calls.push({ path: req.url ?? "", body, headers: req.headers });
    const auth = req.headers.authorization ?? "";
    if (!auth.startsWith("Bearer ")) return send(res, 401, { error: { code: "missing_api_key", message: "Send your API key." } });
    if (auth === "Bearer bad-key") return send(res, 401, { error: { code: "invalid_token", message: "SpecStream didn't accept this API key or token." } });
    if (req.url === "/v1/web-search") {
      const q = String(body.q ?? "");
      if (q.includes("busy") && !busySeen.has(q)) {
        busySeen.add(q);
        return send(res, 503, { error: { code: "rate_limited", message: "Wait and send it again." } }, { "Retry-After": "0" });
      }
      if (q.includes("nothing")) return send(res, 200, { data: { kind: "fact", answer: null, sources: [], price_usd: 0 } });
      const sources = q.includes("nulls")
        ? [{ url: "https://example.org/a", title: null, site: null, snippet: null, published: null }]
        : [1, 2, 3].map((n) => ({ url: `https://example.com/${n}`, title: `Result ${n}`, site: "example.com", snippet: `Snippet ${n}`, published: n === 1 ? "2026-11-30" : null }));
      return send(res, 200, { data: { kind: "fact", answer: null, sources, request_id: "req_1", price_usd: body.speed === "fast" ? 0.001 : 0.005 } });
    }
    if (req.url === "/v1/extract") {
      const urls = (body.urls as string[]) ?? [];
      const results = urls.map((url) =>
        url.includes("blocked")
          ? { url, status: "blocked", title: null, published: null, text: null }
          : { url, status: "ok", title: `Title of ${url}`, published: null, text: `# Page\n\nMain text of ${url}` },
      );
      const read = results.filter((r) => r.status === "ok").length;
      return send(res, 200, { data: { results, request_id: "req_x", price_usd: Math.round(read * 0.0008 * 1e6) / 1e6 } });
    }
    send(res, 404, { error: { code: "not_found", message: "No such route." } });
  });
  await new Promise<void>((resolve) => server.listen(0, "127.0.0.1", resolve));
  const { port } = server.address() as AddressInfo;
  return { calls, base: `http://127.0.0.1:${port}`, close: () => new Promise<void>((resolve) => server.close(() => resolve())) };
}
