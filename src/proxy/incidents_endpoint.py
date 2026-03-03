"""GET /v1/incidents — paginated incident listing with filters."""

from __future__ import annotations

from typing import Any, Optional

from fastapi import Query, Request
from fastapi.responses import JSONResponse

from proxy.incident_store import IncidentStore


async def list_incidents(
    request: Request,
    type: Optional[str] = Query(None, description="Filter by incident type"),
    severity: Optional[str] = Query(None, description="Filter by severity"),
    since: Optional[str] = Query(None, description="ISO8601 timestamp lower bound"),
    page: int = Query(1, ge=1, description="Page number"),
    page_size: int = Query(50, ge=1, le=200, description="Items per page"),
) -> JSONResponse:
    """Return paginated list of incidents."""
    store: IncidentStore = request.app.state.incident_store
    incidents, total = store.query(
        incident_type=type,
        severity=severity,
        since=since,
        page=page,
        page_size=page_size,
    )

    body: dict[str, Any] = {
        "incidents": [inc.to_dict() for inc in incidents],
        "total": total,
        "page": page,
        "page_size": page_size,
        "buffer": {
            "used": store.used,
            "capacity": store.capacity,
            "utilization_pct": round(store.utilization_pct, 2),
        },
    }
    return JSONResponse(content=body)
