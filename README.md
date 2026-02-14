# job-runner-go

An HTTP service that accepts jobs, queues them, and processes them
asynchronously with a bounded worker pool.

## What it does

You submit a job over HTTP, get back an ID, and poll for the result.
Jobs run in the background on a fixed-size worker pool. If the queue
is full, you get a 429. If the server shuts down, in-flight jobs get
a grace period before cancellation.

Right now there's one job type: `fetch_url` — it fetches a URL and
returns the HTTP status code, body size, and SHA-256 hash.

## Endpoints

| Method | Path | Description |
|--------|------|-------------|
| POST | `/v1/jobs` | Submit a job |
| GET | `/v1/jobs/{id}` | Get job status and result |
| POST | `/v1/jobs/{id}/cancel` | Cancel a pending or running job |
| GET | `/healthz` | Liveness check |
| GET | `/readyz` | Readiness check |

## Quick start

```bash
go build -o jobrunner ./cmd/jobrunner
./jobrunner
```

Submit a job:

```bash
curl -X POST http://localhost:8080/v1/jobs \
  -H "Content-Type: application/json" \
  -d '{"type": "fetch_url", "payload": {"url": "https://example.com"}}'
```

Check the result:

```bash
curl http://localhost:8080/v1/jobs/<id>
```

## Configuration

All via environment variables:

| Variable | Default | Description |
|----------|---------|-------------|
| `PORT` | `8080` | HTTP listen port |
| `WORKER_COUNT` | `4` | Number of concurrent workers |
| `QUEUE_SIZE` | `100` | Maximum queued jobs (429 when full) |
| `JOB_TIMEOUT` | `30s` | Per-job execution timeout |
| `SHUTDOWN_GRACE` | `15s` | Grace period for in-flight jobs on shutdown |

## Project structure

```
cmd/jobrunner/         → entrypoint and wiring
internal/domain/       → core types and errors
internal/httpapi/      → HTTP handlers, routes, middleware
internal/service/      → job orchestration and worker pool
internal/queue/        → bounded job queue
internal/executors/    → job type implementations
internal/repo/memory/  → in-memory job storage
```
