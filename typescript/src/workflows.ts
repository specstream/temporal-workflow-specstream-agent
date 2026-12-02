// ResearchWorkflow: search several angles of a question at once, read the best pages, return them
// with their sources. Durable: a finished search or read is never paid again after a restart.
import { proxyActivities } from "@temporalio/workflow";
import type * as activities from "./activities";
import type { Page, Source } from "./activities";

const { search, readPages } = proxyActivities<typeof activities>({
  startToCloseTimeout: "90 seconds",
  retry: { initialInterval: "2 seconds", backoffCoefficient: 2, maximumAttempts: 5 },
});

export interface ResearchInput {
  question: string;
  queries?: string[];
  maxPages?: number;
}

export interface ResearchResult {
  question: string;
  sources: Source[];
  pages: Page[];
  searches: number;
  costUsd: number;
}

export async function researchWorkflow({ question, queries = [], maxPages = 5 }: ResearchInput): Promise<ResearchResult> {
  const angles = [...new Set((queries.length ? queries : [question]).map((q) => q.trim()).filter(Boolean))];
  const found = await Promise.all(angles.map((q) => search(q)));
  let costUsd = found.reduce((sum, f) => sum + f.priceUsd, 0);
  // Interleave the angles, best of each first.
  const sources = new Map<string, Source>();
  for (let rank = 0; rank < 10; rank++) {
    for (const f of found) {
      const source = f.sources[rank];
      if (source && !sources.has(source.url)) sources.set(source.url, source);
    }
  }
  const urls = [...sources.keys()].slice(0, Math.max(0, Math.min(maxPages, 20)));
  let pages: Page[] = [];
  if (urls.length) {
    const read = await readPages(urls, question);
    pages = read.pages;
    costUsd += read.priceUsd;
  }
  return { question, sources: [...sources.values()], pages, searches: angles.length, costUsd: Math.round(costUsd * 1e6) / 1e6 };
}
