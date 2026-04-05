from fastapi import FastAPI
from fastapi.responses import StreamingResponse, HTMLResponse
import asyncio, json, re
from pathlib import Path
from datetime import datetime

app = FastAPI()

BASE = Path(__file__).parent
LOG_FILE = BASE / "app.log"
HTML_FILE = BASE / "static" / "index.html"


def parse_line(line: str) -> dict | None:
    m = re.match(
        r"(\d{4}-\d{2}-\d{2} \d{2}:\d{2}:\d{2}) (INFO|WARN|ERROR)\s+(\S+)\s+(.+)",
        line.strip(),
    )
    if not m:
        return None
    return {
        "timestamp": m.group(1),
        "level": m.group(2),
        "service": m.group(3),
        "message": m.group(4),
    }


def analyze(events: list) -> dict:
    errors = [e for e in events if e["level"] == "ERROR"]
    warns = [e for e in events if e["level"] == "WARN"]
    failed_txs = [e for e in events if "Transaction failed" in e["message"]]

    times = [
        datetime.strptime(e["timestamp"], "%Y-%m-%d %H:%M:%S") for e in errors
    ]
    start = min(times) if times else None
    end = max(times) if times else None
    duration = int((end - start).total_seconds()) if start and end else 0

    affected = sorted(set(e["service"] for e in errors))

    return {
        "severity": "P2",
        "start": start.strftime("%H:%M:%S") if start else "—",
        "end": end.strftime("%H:%M:%S") if end else "—",
        "duration": duration,
        "failed_transactions": len(failed_txs),
        "affected_services": affected,
        "error_count": len(errors),
        "warn_count": len(warns),
        "root_cause": "Connection pool exhausted in auth-service (pool_size=10, active=10)",
        "summary": "DB connection pool exhaustion in auth-service triggered cascading failures across payment-service and api-gateway. Circuit breaker opened after 3 retries. 3 transactions lost. Service self-recovered after DB reconnect in 29 seconds.",
        "actions": [
            "Increase connection pool: pool_size 10 → 25",
            "Add pool utilization alert at 80% capacity",
            "Investigate slow queries logged around 02:43 UTC",
            "Review circuit breaker timeout configuration",
            "Add synthetic transaction health checks to detect early",
        ],
    }


async def generate_events():
    lines = LOG_FILE.read_text().strip().splitlines()
    events = []
    first_error = True

    for line in lines:
        ev = parse_line(line)
        if not ev:
            continue

        events.append(ev)

        # Delay tuned for demo drama
        if ev["level"] == "INFO":
            delay = 0.15
        elif ev["level"] == "WARN":
            delay = 0.55
        else:  # ERROR
            if first_error:
                delay = 1.5  # dramatic pause before first error
                first_error = False
            else:
                delay = 0.50

        # Extra suspense before recovery
        if "DB reconnected" in ev["message"]:
            await asyncio.sleep(0.8)

        await asyncio.sleep(delay)
        yield f"data: {json.dumps({'type': 'log', 'event': ev})}\n\n"

    # Analysis phase — brief pause
    await asyncio.sleep(1.2)
    yield f"data: {json.dumps({'type': 'analysis', 'data': analyze(events)})}\n\n"
    await asyncio.sleep(0.2)
    yield f"data: {json.dumps({'type': 'done'})}\n\n"


@app.get("/stream")
async def stream():
    return StreamingResponse(
        generate_events(),
        media_type="text/event-stream",
        headers={"Cache-Control": "no-cache", "X-Accel-Buffering": "no"},
    )


@app.get("/")
async def root():
    return HTMLResponse(HTML_FILE.read_text())


if __name__ == "__main__":
    import uvicorn
    uvicorn.run(app, host="0.0.0.0", port=8000, log_level="warning")
