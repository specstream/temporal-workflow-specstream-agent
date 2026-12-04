# Durable web research with Temporal and SpecStream

A Temporal workflow, in Python and in TypeScript, that researches a question on the live web: it searches several angles at once with [SpecStream](https://specstream.ai/search-api?src=gh-temporal), reads the best pages as Markdown, and returns them with their sources. Temporal makes it durable: when a worker stops between steps the workflow resumes where it was, and a search or a page read that finished is never paid again.

```
ResearchWorkflow(question, queries, max_pages)
  search(angle) x N, in parallel     POST /v1/web-search, fast tier    $1 per 1,000 searches
  read_pages(best URLs, question)    POST /v1/extract, up to 20 URLs  $0.80 per 1,000 pages read
  -> sources (url, title, snippet, published), pages (status, title, text), searches, cost_usd
```

A three angle question that reads five pages costs $0.003 for the searches and $0.004 for the pages.

## Retries that never pay twice

| SpecStream answers | The activity | Temporal |
|---|---|---|
| 503 or 429 with `Retry-After` (calls for the minute used) | waits as told and sends again, up to 4 times | retries the activity after that, up to 5 attempts |
| 401, 402, 403, 422 (refused key, empty balance, bad request) | fails as non retryable, with SpecStream's code | fails the workflow at once |
| a page read that times out after it was paid | `read_pages` sends `Idempotency-Key: <workflow id>:<activity id>` on every attempt | the retry gets the paid reply back from SpecStream |

## Python

```bash
cd python
pip install -r requirements.txt
temporal server start-dev                     # in another terminal, or point TEMPORAL_ADDRESS at Temporal Cloud
export SPECSTREAM_API_KEY=...                 # https://specstream.ai/workspace, $2 of credit with no card
python worker.py
python starter.py "What changed in the EU AI Act timeline?" "EU AI Act delay 2026" "AI Act GPAI obligations date"
```

[`activities.py`](python/activities.py), [`workflows.py`](python/workflows.py), [`worker.py`](python/worker.py) and [`starter.py`](python/starter.py), with the standard library SpecStream client in [`specstream_client.py`](python/specstream_client.py).

## TypeScript

```bash
cd typescript
npm install && npm run build
npm run worker
npm start "What changed in the EU AI Act timeline?" "EU AI Act delay 2026"
```

[`src/activities.ts`](typescript/src/activities.ts) calls SpecStream with `fetch` only; [`src/workflows.ts`](typescript/src/workflows.ts) is the same workflow.

## Test

```bash
cd python && python -m unittest discover -s tests -v
cd typescript && npm test                      # tsc, then node --test
```

Both run the workflow on Temporal's time skipping test server (downloaded on the first run; set `TEMPORAL_TEST_SERVER_PATH` to a downloaded binary to run offline) against a local stand-in for the SpecStream API. They check that each angle is searched once on the fast tier, that the best sources of each angle are interleaved and read in one call with the question as the query and a per activity `Idempotency-Key`, that sources with null title, snippet and date come through, that no sources means no read, that a 503 is waited out, that a blocked page comes back with no text, and that a refused key fails the workflow after one call. They need no key and spend nothing. Passed with temporalio 1.37.0 on Python 3.12 and the TypeScript SDK 1.27.0 on Node 22, with no network.

## Prices

| | Price |
|---|---|
| Fast search (`speed: "fast"`), up to 10 results | $1 per 1,000 searches, 937 ms median over 6,548 live calls in the 7 days to December 1, 2026 |
| Default search, with a cited answer when the question has one | $5 per 1,000 searches |
| Extract, a page read as Markdown | $0.80 per 1,000 pages read |
| Free credit on sign up | $2, which is 2,000 fast searches or 2,500 pages read, no card |
| [Monthly Pro Pass](https://specstream.ai/v1/billing/credit-plans/checkout?plan=starter) | $49 a month: 5,000 ready list rows a month and $49 of API credit |

SpecStream is the live web data engine: first on WideSearch and 99 on SimpleQA Verified ([benchmarks](https://specstream.ai/benchmarks)).

## Links

* Temporal: [docs.temporal.io](https://docs.temporal.io/)
* Search API: [specstream.ai/search-api](https://specstream.ai/search-api)
* Extract API: [specstream.ai/extract-api](https://specstream.ai/extract-api)
* API reference: [specstream.ai/docs/api](https://specstream.ai/docs/api)
* Prices: [specstream.ai/pricing](https://specstream.ai/pricing)
* Get a key: [specstream.ai/workspace](https://specstream.ai/workspace)

## Related data and plans

* Side by side: [SerpApi alternative](https://specstream.ai/alternatives/serpapi), [Exa alternative](https://specstream.ai/alternatives/exa), [Tavily alternative](https://specstream.ai/alternatives/tavily), [Firecrawl alternative](https://specstream.ai/alternatives/firecrawl)
* Open samples with DOIs: [SpecStream tools](https://zenodo.org/records/23904369) and [Open Web Authority 100K](https://zenodo.org/records/24798026)
* API reference, quickstarts and the MCP server: [specstream.ai/docs](https://specstream.ai/docs)
* Every request ready to run in Postman: [SpecStream API collection](https://www.postman.com/specstream-9463290/specstream/collection/b1o0cmn/specstream-api)
* Ready datasets searched in plain words: [dataset finder](https://specstream.ai/tools/dataset-finder)
* Current offers: [specstream.ai/deals](https://specstream.ai/deals)
* Monthly plans: Starter $49, Growth $199 and Scale $499, each fee paid back as API credit; Enterprise from $2,500 a month. Every new account starts with $2 of credit, no card: [specstream.ai/pricing](https://specstream.ai/pricing)

## License

MIT
