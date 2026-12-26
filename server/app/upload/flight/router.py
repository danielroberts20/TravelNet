"""
upload/flight/router.py
~~~~~~~~~~~~~~~~~~~~~~~
Manual flight entry endpoint.
Duration and distance are computed server-side from timestamps and
airportsdata. City/country are auto-populated from the library unless
the caller explicitly provides them.

Timestamps may be supplied as:
  - UTC-aware ISO 8601:  "2026-09-12T23:55:00Z" or "2026-09-12T23:55:00+05:30"
  - Naive local time:    "2026-09-12T23:55" or "2026-09-12T23:55:00"
    departed_at is interpreted as local time at the origin airport.
    arrived_at  is interpreted as local time at the destination airport.
    Timezone is determined from the airport's coordinates via timezonefinder.
"""

import logging

from fastapi import APIRouter, Depends, HTTPException  # type: ignore
from pydantic import BaseModel, field_validator  # type: ignore

from auth import require_upload_token
from database.connection import get_conn
from database.flights.airports import airport, build_record
from database.flights.table import table as flights_table

router = APIRouter()
logger = logging.getLogger(__name__)

class FlightUpload(BaseModel):
    origin_iata: str
    destination_iata: str
    departed_at: str            # UTC or naive local at origin,  e.g. "2026-09-12T23:55"
    arrived_at: str             # UTC or naive local at destination
    origin_city: str | None = None
    destination_city: str | None = None
    origin_country: str | None = None
    destination_country: str | None = None
    airline: str | None = None
    flight_number: str | None = None
    seat_class: str | None = None
    notes: str | None = None

    @field_validator("origin_iata", "destination_iata")
    @classmethod
    def upper_iata(cls, v: str) -> str:
        return v.upper().strip()

    @field_validator("seat_class")
    @classmethod
    def validate_seat_class(cls, v: str | None) -> str | None:
        if v is not None and v not in ("economy", "premium_economy", "business"):
            raise ValueError("seat_class must be economy, premium_economy, or business")
        return v


@router.post("", dependencies=[Depends(require_upload_token)])
def upload_flight(payload: FlightUpload):
    try:
        record = build_record(**payload.model_dump(), source="manual")
    except ValueError as e:
        raise HTTPException(status_code=422, detail=str(e))

    inserted = flights_table.insert(record)
    try:
        from database.review import detected_flight
        with get_conn() as conn:
            detected_flight.close_matched(conn)      # a waiting card for this flight has been answered
    except Exception:
        logger.warning("Could not close matching flight cards", exc_info=True)

    o, d = airport(record.origin_iata), airport(record.destination_iata)
    return {
        "status": "success",
        "inserted": inserted,
        "origin": {"iata": record.origin_iata, "city": o["city"], "country": o["country"]},
        "destination": {"iata": record.destination_iata, "city": d["city"], "country": d["country"]},
        "duration_mins": record.duration_mins,
        "distance_km": record.distance_km,
    }
