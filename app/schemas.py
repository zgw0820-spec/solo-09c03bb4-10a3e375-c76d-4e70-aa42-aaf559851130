"""Pydantic request models."""
from __future__ import annotations

from pydantic import BaseModel, Field


class OrderCreateRequest(BaseModel):
    """Create a preservation order anchored at one recorded segment number.

    The duty officer reads ``latest_seq`` from ``GET /api/segments/latest``
    after the emergency stop and submits it as ``anchor_seq``; the server then
    reserves ``[anchor_seq-2, anchor_seq+2]``.

    Submitting the same ``anchor_seq`` again returns the original order
    (idempotent). Omitting the field falls back to the current latest segment.
    """

    anchor_seq: int | None = Field(
        default=None,
        ge=1,
        description="Center/trigger segment number of the +/-2 preservation window.",
    )
