# Social Media Site Crawl and RAG Integration

## Backups

- Original Business Discovery snapshot: `/tmp/business-discovery-pre-social-crawl-20261130.tar.gz`
- Current pre-change Business Discovery snapshot: `/tmp/business-discovery-pre-site-rag-20261201.tar.gz`
- Pre-final Business Discovery source and Git snapshot: `/opt/business-discovery/backups/pre-site-crawl-final-20261201-070454.tar.gz`
- Pre-final live SQLite snapshot: `/opt/business-discovery/backups/jobs-pre-site-crawl-final-20261201-070454.sqlite3`
- Tejrun Social Media Chatbot snapshot: `/tmp/social-media-chatbot-pre-site-rag-20261201.tar.gz`
- Protected Social Media app env backup: `/tmp/social-media-chatbot-env-pre-site-rag-20261201`
- Live SQLite/PostgreSQL data and service state were not migrated or modified.

## Target flow

```text
Social bot created
  ├─ no website → index uploaded file if present → activate → show ready status
  └─ website → suspend bot → submit crawl request with a stable bot/request ID
                 → durable FIFO queue in Business Discovery
                 → crawl all pages, preserving existing discovery jobs
                 → return crawl result for that request only
                 → build/replace bot-scoped RAG (site + uploaded files)
                 → activate → notify user

Bot refresh → suspend bot → enqueue a new crawl → replace that bot's RAG on success
             → activate → notify user
Bot pause/resume → only change bot runtime state; never crawl again
```

Isolation requirements: queue records and results are keyed by a unique request ID; vector chunks are keyed by bot ID and revision; refresh publishes a completed replacement atomically and retains the prior index if crawling/indexing fails.

## Task board

- [x] T0 — Create a source backup and record repository boundaries.
- [x] T1 — Document the end-to-end flow, isolation rules, and contract requirements.
- [x] T2 — Add a durable FIFO crawl request queue without changing the existing `/v1/discover` job schema or behavior.
- [x] T3 — Provide authenticated create/status/result endpoints with request idempotency and per-request results.
- [x] T4 — Serialize queued site crawls with existing discovery crawls, recover queued work after restart, and define retries/failure results.
- [x] T5 — Document the API contract and operational configuration for the Social Media service.
- [x] T6 — Wire bot create/refresh, uploaded-file RAG, bot-scoped vector storage, activate/pause/resume, and user-visible status in the Social Media repository.
- [x] T7 — Complete compatibility review, publish the caller integration guide, and restart Business Discovery. Python syntax and route registration were checked; the service health endpoint returned `200` and the durable queue was empty after restart. Automated/unit and live crawl checks were not run.

## Integration contract (implemented)

- `POST /v1/site-crawls` accepts `request_id`, `bot_id`, and `url`; `Idempotency-Key` must make retries safe. It returns `202` and status/result links.
- `GET /v1/site-crawls/{job_id}` reports `queued`, `running`, `completed`, or `failed`, with request and bot IDs.
- `GET /v1/site-crawls/{job_id}/result` returns page URL, title, description, and Markdown only after completion. Results are stored under that job ID and cannot include another request's pages.
- Queue execution is globally serialized with current Firecrawl work. Existing discovery routes and result payloads remain compatible.
- The caller owns bot isolation and atomically indexes content under that bot's namespace. Files are ingested by the Social Media service alongside site content.

## Implementation notes

The Social Media project is `/root/energy_project`, under `apps/social_media_chatbot/`. Business Discovery uses the existing SQLite job table and single worker, so Info and Social Media URL crawls share the same FIFO. Social Media uses Tejrun PostgreSQL/pgvector with strict chatbot/revision filters and swaps knowledge revisions transactionally. Both source apps and the ignored app-specific Social Media env file have pre-change backups. This update did not modify or deploy Tejrun. The Business Discovery service was restarted on 2026-12-01 UTC after the API and worker changes; `/health` returned `200`, no job was queued or running, and the site-crawl result table was present. Python compilation and route registration were checked. No automated unit suite or live crawl was run. See `docs/social-media-chatbot/OPERATIONS.md` in Tejrun for its separate rollout prerequisites.
