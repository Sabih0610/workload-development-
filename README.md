# Power BI Report Telemetry Collector

Minimal local collector and live dashboard for Power BI report telemetry
experiments.

The service records image/pixel hits in SQLite, returns a 1x1 transparent GIF,
exposes recent events as JSON, streams events with Server-Sent Events, and serves
a polished local dashboard for demoing live interactions.

## Features

- FastAPI backend on port 8000
- SQLite storage with duplicate detection in 10-second buckets
- Transparent GIF pixel endpoint with no-cache headers
- Server-Sent Events live event stream
- Dark analytics dashboard at `/dashboard`
- KPI cards, live event table, activity feed, duplicate badges, and engagement status

## Run

```powershell
python -m venv .venv
.\.venv\Scripts\Activate.ps1
pip install -r requirements.txt
uvicorn main:app --host 127.0.0.1 --port 8000 --reload
```

The SQLite database defaults to `telemetry.db` in this directory. To override it:

```powershell
$env:TELEMETRY_DB = "C:\temp\telemetry.db"
```

## Test URLs

Health:

```text
http://127.0.0.1:8000/health
```

Dashboard:

```text
http://127.0.0.1:8000/dashboard
```

Pixel:

```text
http://127.0.0.1:8000/pixel?v=0&tenant_id=t1&workspace_id=w1&report_id=r1&page=Page1&event_type=view&user=alice&ctx=visual-a&nonce=123&sig=ignored
```

Recent events:

```text
http://127.0.0.1:8000/events?limit=50
```

Live stream:

```powershell
curl.exe -N http://127.0.0.1:8000/events/stream
```

Duplicate check:

```powershell
$url = "http://127.0.0.1:8000/pixel?v=0&tenant_id=t1&workspace_id=w1&report_id=r1&page=Page1&event_type=view&user=alice&ctx=dup-test&nonce=1&sig=ignored"
curl.exe -i $url
curl.exe -i $url
curl.exe http://127.0.0.1:8000/events?limit=2
```

The two duplicate-check hits are both stored. The second hit within the same
10-second bucket is marked with `is_duplicate: true`. Change `ctx` to verify that
two hits are both non-duplicates.

## Endpoints

- `GET /health`
- `GET /pixel`
- `GET /events`
- `GET /events/stream`
- `GET /dashboard`
- `GET /dashboard/stats`

The `sig` query parameter is accepted for the telemetry experiment but is not
enforced in this local spike.
