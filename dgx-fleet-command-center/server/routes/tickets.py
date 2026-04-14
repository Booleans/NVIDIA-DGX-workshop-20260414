"""Maintenance ticket CRUD — demonstrates Lakebase write-back pattern."""

import uuid
from datetime import datetime, timezone

from fastapi import APIRouter

from server.db import execute, fetch_all, fetch_one, is_demo_mode, load_demo
from server.models import TicketCreate, TicketUpdate

router = APIRouter(prefix="/api/tickets", tags=["tickets"])

# In-memory store for demo mode
_demo_tickets: list[dict] | None = None


def _get_demo_tickets() -> list[dict]:
    global _demo_tickets
    if _demo_tickets is None:
        _demo_tickets = load_demo("tickets")
    return _demo_tickets


@router.get("")
async def list_tickets(status: str | None = None):
    if is_demo_mode():
        tickets = _get_demo_tickets()
        if status:
            return [t for t in tickets if t["status"] == status]
        return tickets

    conditions = ""
    args = []
    if status:
        conditions = "WHERE status = $1"
        args.append(status)

    rows = await fetch_all(
        f"""
        SELECT ticket_id, gpu_id, cluster_id, priority, description,
               assigned_to, status, created_at::text AS created_at,
               resolved_at::text AS resolved_at
        FROM gpu_maintenance_tickets
        {conditions}
        ORDER BY created_at DESC
        """,
        *args,
    )
    return rows


@router.post("")
async def create_ticket(body: TicketCreate):
    ticket_id = f"TKT-{uuid.uuid4().hex[:8].upper()}"
    now = datetime.now(timezone.utc).isoformat(timespec="seconds")

    if is_demo_mode():
        ticket = {
            "ticket_id": ticket_id,
            "gpu_id": body.gpu_id,
            "cluster_id": body.cluster_id,
            "priority": body.priority,
            "description": body.description,
            "assigned_to": body.assigned_to,
            "status": "open",
            "created_at": now,
            "resolved_at": None,
        }
        _get_demo_tickets().insert(0, ticket)
        return ticket

    await execute(
        """
        INSERT INTO gpu_maintenance_tickets
            (ticket_id, gpu_id, cluster_id, priority, description, assigned_to, status, created_at)
        VALUES ($1, $2, $3, $4, $5, $6, 'open', $7)
        """,
        ticket_id,
        body.gpu_id,
        body.cluster_id,
        body.priority,
        body.description,
        body.assigned_to,
        now,
    )
    return {"ticket_id": ticket_id, "status": "open", "created_at": now}


@router.patch("/{ticket_id}")
async def update_ticket(ticket_id: str, body: TicketUpdate):
    now = datetime.now(timezone.utc).isoformat(timespec="seconds")

    if is_demo_mode():
        for t in _get_demo_tickets():
            if t["ticket_id"] == ticket_id:
                if body.status:
                    t["status"] = body.status
                    if body.status == "resolved":
                        t["resolved_at"] = now
                if body.assigned_to:
                    t["assigned_to"] = body.assigned_to
                return t
        return {"error": "not found"}

    sets = []
    args = []
    idx = 1
    if body.status:
        sets.append(f"status = ${idx}")
        args.append(body.status)
        idx += 1
        if body.status == "resolved":
            sets.append(f"resolved_at = ${idx}")
            args.append(now)
            idx += 1
    if body.assigned_to:
        sets.append(f"assigned_to = ${idx}")
        args.append(body.assigned_to)
        idx += 1

    args.append(ticket_id)
    await execute(
        f"UPDATE gpu_maintenance_tickets SET {', '.join(sets)} WHERE ticket_id = ${idx}",
        *args,
    )
    row = await fetch_one(
        "SELECT * FROM gpu_maintenance_tickets WHERE ticket_id = $1", ticket_id
    )
    return row
