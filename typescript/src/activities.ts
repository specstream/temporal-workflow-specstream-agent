// Temporal activities that call SpecStream. Each is one paid call.
// search: POST /v1/web-search on the fast tier, $1 per 1,000 searches of up to 10 results.
// readPages: POST /v1/extract, $0.80 per 1,000 pages read, up to 20 URLs a call.
// A refused key, an empty balance or a bad request fails for good; a busy API (503 or 429) is
// waited out inside the call, then left to Temporal's retry policy. readPages sends one
// Idempotency-Key per activity, so a retried read replays the paid reply.
import { ApplicationFailure, Context } from "@temporalio/activity";

export interface Source {
  url: string;
  title: string;
  snippet: string;
  published: string | null;
}

export interface Page {
  url: string;
  status: string;
  title: string;
  published: string | null;
  text: string;
}

interface ApiError {
  error?: { code?: string; message?: string };
}

const base = () => (process.env.SPECSTREAM_API_BASE ?? "https://api.specstream.ai").replace(/\/$/, "");
const pause = (seconds: number) => new Promise((resolve) => setTimeout(resolve, seconds * 1000));

async function post(path: string, body: unknown, headers: Record<string, string> = {}, retries = 4): Promise<any> {
  const key = process.env.SPECSTREAM_API_KEY;
  if (!key) throw ApplicationFailure.nonRetryable("Set SPECSTREAM_API_KEY: https://specstream.ai/workspace", "missing_api_key");
  for (let attempt = 0; ; attempt++) {
    const reply = await fetch(base() + path, {
      method: "POST",
      headers: { Authorization: `Bearer ${key}`, "Content-Type": "application/json", Accept: "application/json", ...headers },
      body: JSON.stringify(body),
    });
    if (reply.ok) return ((await reply.json()) as { data?: unknown }).data ?? {};
    const busy = reply.status === 429 || reply.status === 503;
    if (busy && attempt < retries) {
      const wait = Number(reply.headers.get("Retry-After") ?? 2 ** attempt);
      await pause(Math.min(Number.isFinite(wait) ? wait : 1, 30));
      continue;
    }
    const error = ((await reply.json().catch(() => ({}))) as ApiError).error ?? {};
    const message = `SpecStream ${reply.status} ${error.code ?? "error"}: ${error.message ?? reply.statusText}`;
    throw busy || reply.status >= 500
      ? ApplicationFailure.retryable(message, error.code ?? "busy")
      : ApplicationFailure.nonRetryable(message, error.code ?? "refused");
  }
}

export async function search(q: string, num = 10): Promise<{ q: string; sources: Source[]; priceUsd: number }> {
  const data = await post("/v1/web-search", { q: q.slice(0, 2000), speed: "fast", num });
  const sources: Source[] = (data.sources ?? [])
    .filter((s: Partial<Source> | null) => s && s.url)
    .map((s: Partial<Source>) => ({ url: s.url as string, title: s.title ?? "", snippet: s.snippet ?? "", published: s.published ?? null }));
  return { q, sources, priceUsd: Number(data.price_usd ?? 0) };
}

export async function readPages(urls: string[], question = ""): Promise<{ pages: Page[]; priceUsd: number }> {
  const info = Context.current().info;
  const body: Record<string, unknown> = { urls: urls.slice(0, 20), format: "markdown" };
  if (question) Object.assign(body, { query: question.slice(0, 2000), max_chars: 4000 });
  const key = `${info.workflowExecution?.workflowId ?? "activity"}:${info.activityId}`.slice(0, 128);
  const data = await post("/v1/extract", body, { "Idempotency-Key": key });
  const pages: Page[] = (data.results ?? []).map((p: Partial<Page>) => ({
    url: p.url ?? "",
    status: p.status ?? "error",
    title: p.title ?? "",
    published: p.published ?? null,
    text: p.status === "ok" ? (p.text ?? "") : "",
  }));
  return { pages, priceUsd: Number(data.price_usd ?? 0) };
}
