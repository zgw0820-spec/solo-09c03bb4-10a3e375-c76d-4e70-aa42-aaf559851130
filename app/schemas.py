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


class OrderReviseRequest(BaseModel):
    """Correct a wrong anchor on an already accepted preservation order.

    The duty officer keeps the original order id but supplies the correct
    segment number as ``new_anchor_seq``; the server replaces the order's
    window with ``[new_anchor-2, new_anchor+2]``. The new anchor must point at
    an already recorded segment and must not be used as another order's anchor.
    """

    new_anchor_seq: int = Field(
        ...,
        ge=1,
        description="Correct center/trigger segment number of the replacement window.",
    )
