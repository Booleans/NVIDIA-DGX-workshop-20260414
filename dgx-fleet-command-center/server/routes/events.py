"""Health events endpoints: list, detail, summary."""

from fastapi import APIRouter, Query

from server.db import fetch_all, fetch_one, is_demo_mode, load_demo

router = APIRouter(prefix="/api/events", tags=["events"])


@router.get("")
async def list_events(
    severity: str | None = Query(None),
    event_type: str | None = Query(None),
    limit: int = Query(50, le=200),
):
    if is_demo_mode():
        data = load_demo("events")
        if severity:
            data = [e for e in data if e["severity"] == severity]
        if event_type:
            data = [e for e in data if e["event_type"] == event_type]
        return data[:limit]

    conditions = []
    args = []
    idx = 1

    if severity:
        conditions.append(f"severity = ${idx}")
        args.append(severity)
        idx += 1
    if event_type:
        conditions.append(f"event_type = ${idx}")
        args.append(event_type)
        idx += 1

    where = f"WHERE {' AND '.join(conditions)}" if conditions else ""
    args.append(limit)

    rows = await fetch_all(
        f"""
        SELECT event_id, timestamp::text AS timestamp, gpu_id, node_id,
               cluster_id, cloud_provider, event_type, severity,
               resolved_at::text AS resolved_at, root_cause
        FROM gpu_health_events
        {where}
        ORDER BY timestamp DESC
        LIMIT ${idx}
        """,
        *args,
    )
    return rows


@router.get("/summary")
async def event_summary():
    if is_demo_mode():
        return load_demo("events_summary")

    rows = await fetch_all(
        """
        SELECT severity, event_type, COUNT(*)::int AS count
        FROM gpu_health_events
        GROUP BY severity, event_type
        ORDER BY severity, event_type
        """
    )
    return rows


@router.get("/{event_id}")
async def get_event(event_id: str):
    if is_demo_mode():
        data = load_demo("events")
        for e in data:
            if e["event_id"] == event_id:
                return e
        return None

    row = await fetch_one(
        """
        SELECT event_id, timestamp::text AS timestamp, gpu_id, node_id,
               cluster_id, cloud_provider, event_type, severity,
               resolved_at::text AS resolved_at, root_cause
        FROM gpu_health_events
        WHERE event_id = $1
        """,
        event_id,
    )
    return row
