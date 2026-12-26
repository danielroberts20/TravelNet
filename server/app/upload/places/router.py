import logging
from typing import Optional

from auth import require_upload_token
from config import general
from database.connection import get_conn
from database.location.geocoding import insert_geocode, reverse_geocode
from pydantic import BaseModel #type: ignore
from fastapi import APIRouter, Depends, HTTPException  # type: ignore
from database.location.known_places.table import table as known_places_table
from database.connection import to_iso_str
from datetime import datetime, timezone
from database.location.sub_places.table import (
    table as sub_places_table,
    SubPlaceRecord,
    DEFAULT_RADIUS_M,
)
from database.location.known_places.merge import merge_places, MergeError
from database.location.sub_places.stops import place_stops
from database.location.visit_sub_places.table import (
    table as visit_sub_places_table,
    VisitSubPlaceRecord,
)
from triggers.location_change import (
    add_known_place_now,
    add_known_place_at,
    effective_radius_m,
    AlreadyKnownPlaceError,
    NoRecentLocationError,
    AirborneError,
)

router = APIRouter()
logger = logging.getLogger(__name__)

class PlaceRequest(BaseModel):
    place_id: int
    label: str
    notes: str

PLACE_RADIUS_MIN_M = 25
PLACE_RADIUS_MAX_M = 3000

class PlaceUpdateRequest(BaseModel):
    label: Optional[str] = None
    notes: Optional[str] = None
    latitude: Optional[float] = None     # move the centre (future detection only)
    longitude: Optional[float] = None
    radius_m: Optional[int] = None       # null resets to the global default

class AddPlaceAtRequest(BaseModel):
    latitude: float
    longitude: float
    label: Optional[str] = None
    notes: Optional[str] = None
    radius_m: Optional[int] = None
    force: bool = False                  # add even inside another place's radius

class MergePlacesRequest(BaseModel):
    place_ids: list[int]
    label: str
    latitude: float
    longitude: float
    radius_m: int
    notes: Optional[str] = None
    sub_place_radii: Optional[dict[int, int]] = None   # per merged place, for its new sub-place
    dry_run: bool = False

class VisitSubPlaceRequest(BaseModel):
    sub_place_id: int
    arrived_at: Optional[str] = None
    departed_at: Optional[str] = None

class DeletePlaceRequest(BaseModel):
    confirm_id: int   # must equal the place id in the URL

class AddCurrentPlaceRequest(BaseModel):
    label: Optional[str] = None
    notes: Optional[str] = None

class SubPlaceCreateRequest(BaseModel):
    name: str
    type: Optional[str] = None          # free entry; created in sub_place_types if new
    notes: Optional[str] = None
    latitude: Optional[float] = None
    longitude: Optional[float] = None
    radius_m: int = DEFAULT_RADIUS_M
    wifi_ssid: Optional[str] = None

class SubPlaceUpdateRequest(BaseModel):
    name: Optional[str] = None
    type: Optional[str] = None
    notes: Optional[str] = None
    latitude: Optional[float] = None
    longitude: Optional[float] = None
    radius_m: Optional[int] = None
    wifi_ssid: Optional[str] = None

class VisitUpdateRequest(BaseModel):
    notes: Optional[str] = None


def _place_row_to_dict(row) -> dict:
    d = dict(row)
    return {
        "id": d["id"],
        "label": d["label"],
        "notes": d["notes"],
        "latitude": d["latitude"],
        "longitude": d["longitude"],
        "display_name": d.get("display_name"),
        "timezone": d.get("timezone"),
        "first_seen": d["first_seen"],
        "last_visited": d.get("last_visited"),
        "visit_count": d["visit_count"],
        "total_time_mins": d["total_time_mins"],
        "is_geocoded": bool(d.get("geocoded_at")),
        "radius_m": d.get("radius_m"),
        "effective_radius_m": effective_radius_m(d.get("radius_m")),
    }


def _visit_row_to_dict(row) -> dict:
    d = dict(row)
    return {
        "id": d["id"],
        "arrived_at": d["arrived_at"],
        "departed_at": d.get("departed_at"),
        "duration_mins": d.get("duration_mins"),
        "notes": d.get("notes"),
        "is_ongoing": d.get("departed_at") is None,
    }

@router.get("/list-null", dependencies=[Depends(require_upload_token)])
def list_null_places():
    """List all places with null names"""
    with get_conn() as conn:
        rows = conn.execute("""
            SELECT
                kp.id, kp.latitude, kp.longitude, kp.first_seen,
                p.country, p.city, p.suburb, p.road, p.display_name, p.timezone,
                p.lat_snap, p.lon_snap
            FROM known_places kp
            LEFT JOIN places p
                ON p.lat_snap = ROUND(kp.latitude, 3)
                AND p.lon_snap = ROUND(kp.longitude, 3)
            WHERE kp.label IS NULL AND kp.deleted_at IS NULL
            ORDER BY kp.first_seen DESC
        """).fetchall()
    return {"places": [dict(row) for row in rows]}

@router.post("/update-label", dependencies=[Depends(require_upload_token)])
def update_place_label(request: PlaceRequest):
    """Update the label for a given place_id"""
    notes = None if request.notes == '' else request.notes
    with get_conn() as conn:
        result = conn.execute("""
            UPDATE known_places
            SET label = ?, notes = ?
            WHERE id = ?
        """, (request.label, notes, request.place_id))
        if result.rowcount == 0:
            return {"status": "error", "message": "Place ID not found"}
    return {"status": "success"}


@router.get("/list", dependencies=[Depends(require_upload_token)])
def list_places():
    with get_conn() as conn:
        rows = conn.execute("""
            SELECT
                kp.id, kp.label, kp.notes, kp.latitude, kp.longitude,
                kp.first_seen, kp.last_visited, kp.visit_count, kp.total_time_mins, kp.radius_m,
                p.display_name, p.geocoded_at, p.timezone,
                (SELECT COUNT(*) FROM sub_places sp
                  WHERE sp.known_place_id = kp.id AND sp.archived_at IS NULL) AS sub_place_count,
                (SELECT COUNT(*) FROM sub_places sp
                  WHERE sp.known_place_id = kp.id AND sp.archived_at IS NULL
                    AND (sp.latitude IS NULL OR sp.longitude IS NULL)) AS sub_places_missing_coords
            FROM known_places kp
            LEFT JOIN places p ON p.id = kp.place_id
            WHERE kp.deleted_at IS NULL
            ORDER BY kp.last_visited DESC, kp.first_seen DESC
        """).fetchall()
        sub_names = {}
        for s in conn.execute("SELECT known_place_id, name FROM sub_places WHERE archived_at IS NULL ORDER BY name"):
            sub_names.setdefault(s["known_place_id"], []).append(s["name"])
    return {"places": [{**_place_row_to_dict(r),
                        "sub_place_names": sub_names.get(r["id"], []),
                        "sub_place_count": r["sub_place_count"],
                        "sub_places_missing_coords": r["sub_places_missing_coords"]} for r in rows]}


@router.post("/add-current", dependencies=[Depends(require_upload_token)])
def add_current_place(request: AddCurrentPlaceRequest):
    """Instantly add the current location as a known place, skipping the stay-duration threshold."""
    try:
        place_id = add_known_place_now(label=request.label, notes=request.notes)
    except AlreadyKnownPlaceError as e:
        raise HTTPException(status_code=409, detail={
            "message": "Current location is already within a known place",
            "place_id": e.place_id,
            "label": e.label,
        })
    except (NoRecentLocationError, AirborneError) as e:
        raise HTTPException(status_code=422, detail={"message": str(e)})
    with get_conn() as conn:
        row = conn.execute("""
            SELECT
                kp.id, kp.label, kp.notes, kp.latitude, kp.longitude,
                kp.first_seen, kp.last_visited, kp.visit_count, kp.total_time_mins, kp.radius_m,
                p.display_name, p.geocoded_at, p.timezone
            FROM known_places kp
            LEFT JOIN places p ON p.id = kp.place_id
            WHERE kp.id = ?
        """, (place_id,)).fetchone()
    return _place_row_to_dict(row)


def _place_by_id(place_id: int) -> dict:
    with get_conn() as conn:
        row = conn.execute("""
            SELECT
                kp.id, kp.label, kp.notes, kp.latitude, kp.longitude,
                kp.first_seen, kp.last_visited, kp.visit_count, kp.total_time_mins, kp.radius_m,
                p.display_name, p.geocoded_at, p.timezone
            FROM known_places kp
            LEFT JOIN places p ON p.id = kp.place_id
            WHERE kp.id = ?
        """, (place_id,)).fetchone()
    return _place_row_to_dict(row)


@router.post("/add-at", dependencies=[Depends(require_upload_token)])
def add_place_at(request: AddPlaceAtRequest):
    """Add a known place at given coordinates (no visit is opened)."""
    _validate_geo(request.latitude, request.longitude, None)
    _validate_place_radius(request.radius_m)
    try:
        place_id = add_known_place_at(request.latitude, request.longitude, label=_clean(request.label),
                                      notes=_clean(request.notes), radius_m=request.radius_m, force=request.force)
    except AlreadyKnownPlaceError as e:
        raise HTTPException(status_code=409, detail={
            "message": "That point is already inside a known place",
            "place_id": e.place_id,
            "label": e.label,
        })
    return _place_by_id(place_id)


@router.post("/merge", dependencies=[Depends(require_upload_token)])
def merge(request: MergePlacesRequest):
    """Merge places into a new, larger parent place. ``dry_run`` returns the counts only."""
    label = _clean(request.label)
    if not label:
        raise HTTPException(status_code=422, detail="label is required")
    _validate_geo(request.latitude, request.longitude, None)
    _validate_place_radius(request.radius_m)
    for r in (request.sub_place_radii or {}).values():
        _validate_geo(None, None, r)
    try:
        summary = merge_places(request.place_ids, label, request.latitude, request.longitude, request.radius_m,
                               notes=_clean(request.notes), sub_place_radii=request.sub_place_radii,
                               dry_run=request.dry_run)
    except MergeError as e:
        raise HTTPException(status_code=422, detail=str(e))
    if not request.dry_run:
        logger.warning("Merged known places %s into new place %d (%r): %d visit(s) -> %d",
                       request.place_ids, summary["parent_id"], label,
                       summary["visits_before"], summary["visits_after"])
        summary["place"] = _place_by_id(summary["parent_id"])
    return summary


def _require_visit(visit_id: int) -> dict:
    with get_conn(read_only=True) as conn:
        row = conn.execute(
            "SELECT id, known_place_id, arrived_at, departed_at FROM place_visits WHERE id = ?", (visit_id,)
        ).fetchone()
    if not row:
        raise HTTPException(status_code=404, detail="Visit not found")
    return dict(row)


@router.get("/visits/{visit_id}/sub-places", dependencies=[Depends(require_upload_token)])
def list_visit_sub_places(visit_id: int):
    _require_visit(visit_id)
    return {"sub_places": visit_sub_places_table.list_for_visit(visit_id)}


@router.post("/visits/{visit_id}/sub-places", dependencies=[Depends(require_upload_token)])
def add_visit_sub_place(visit_id: int, request: VisitSubPlaceRequest):
    """Attribute a sub-place to a visit by hand. Times are optional."""
    visit = _require_visit(visit_id)
    sp = sub_places_table.get(request.sub_place_id)
    if not sp or sp["archived_at"] or sp["known_place_id"] != visit["known_place_id"]:
        raise HTTPException(status_code=422, detail="sub-place must be an active sub-place of the visit's place")
    for ts in (request.arrived_at, request.departed_at):
        if ts is not None:
            try:
                datetime.fromisoformat(ts.replace("Z", "+00:00"))
            except ValueError:
                raise HTTPException(status_code=422, detail=f"bad timestamp: {ts}")
    row_id = visit_sub_places_table.insert(VisitSubPlaceRecord(
        visit_id=visit_id, sub_place_id=request.sub_place_id, source="manual",
        arrived_at=request.arrived_at, departed_at=request.departed_at))
    if row_id is None:
        raise HTTPException(status_code=409, detail="that sub-place is already on this visit at that time")
    return visit_sub_places_table.get(row_id)


@router.delete("/visits/{visit_id}/sub-places/{row_id}", dependencies=[Depends(require_upload_token)])
def remove_visit_sub_place(visit_id: int, row_id: int):
    """Soft-remove an attribution (auto, merge or manual)."""
    row = visit_sub_places_table.get(row_id)
    if not row or row["visit_id"] != visit_id or not visit_sub_places_table.remove(row_id):
        raise HTTPException(status_code=404, detail="Attribution not found")
    return {"status": "removed"}


@router.patch("/visits/{visit_id}", dependencies=[Depends(require_upload_token)])
def update_visit(visit_id: int, request: VisitUpdateRequest):
    with get_conn() as conn:
        row = conn.execute("SELECT id FROM place_visits WHERE id = ?", (visit_id,)).fetchone()
        if not row:
            raise HTTPException(status_code=404, detail="Visit not found")
        if "notes" in request.__fields_set__:
            conn.execute("UPDATE place_visits SET notes = ? WHERE id = ?", (request.notes, visit_id))
        updated = conn.execute(
            "SELECT id, arrived_at, departed_at, duration_mins, notes FROM place_visits WHERE id = ?",
            (visit_id,)
        ).fetchone()
    return _visit_row_to_dict(updated)


@router.patch("/{place_id}", dependencies=[Depends(require_upload_token)])
def update_place(place_id: int, request: PlaceUpdateRequest):
    with get_conn() as conn:
        row = conn.execute("SELECT id FROM known_places WHERE id = ? AND deleted_at IS NULL", (place_id,)).fetchone()
        if not row:
            raise HTTPException(status_code=404, detail="Place not found")
        fields = request.__fields_set__
        if fields:
            set_parts = []
            values = []
            if "label" in fields:
                set_parts.append("label = ?")
                values.append(request.label)
            if "notes" in fields:
                set_parts.append("notes = ?")
                values.append(request.notes)
            if "latitude" in fields or "longitude" in fields:
                if request.latitude is None or request.longitude is None:
                    raise HTTPException(status_code=422, detail="latitude and longitude must be set together")
                _validate_geo(request.latitude, request.longitude, None)
                set_parts += ["latitude = ?", "longitude = ?"]
                values += [request.latitude, request.longitude]
            if "radius_m" in fields:
                _validate_place_radius(request.radius_m)
                set_parts.append("radius_m = ?")
                values.append(request.radius_m)
            if set_parts:
                conn.execute(
                    f"UPDATE known_places SET {', '.join(set_parts)} WHERE id = ?",
                    (*values, place_id),
                )
        updated = conn.execute("""
            SELECT
                kp.id, kp.label, kp.notes, kp.latitude, kp.longitude,
                kp.first_seen, kp.last_visited, kp.visit_count, kp.total_time_mins, kp.radius_m,
                p.display_name, p.geocoded_at, p.timezone
            FROM known_places kp
            LEFT JOIN places p ON p.id = kp.place_id
            WHERE kp.id = ?
        """, (place_id,)).fetchone()
    return _place_row_to_dict(updated)


@router.post("/{place_id}/geocode", dependencies=[Depends(require_upload_token)])
def geocode_place(place_id: int):
    """Trigger on-demand Nominatim geocode for a known place. Runs in thread pool (blocking)."""
    with get_conn() as conn:
        kp = conn.execute("SELECT * FROM known_places WHERE id = ? AND deleted_at IS NULL", (place_id,)).fetchone()
        if not kp:
            raise HTTPException(status_code=404, detail="Place not found")
        kp = dict(kp)
        pid = kp["place_id"]
        if pid is None:
            lat_snap = round(kp["latitude"], 3)
            lon_snap = round(kp["longitude"], 3)
            conn.execute(
                "INSERT OR IGNORE INTO places (lat_snap, lon_snap) VALUES (?, ?)",
                (lat_snap, lon_snap),
            )
            row = conn.execute(
                "SELECT id FROM places WHERE lat_snap = ? AND lon_snap = ?",
                (lat_snap, lon_snap),
            ).fetchone()
            pid = row[0]
            conn.execute(
                "UPDATE known_places SET place_id = ? WHERE id = ?",
                (pid, place_id),
            )

    geocode = reverse_geocode(kp["latitude"], kp["longitude"])
    if geocode is None:
        raise HTTPException(status_code=503, detail="Nominatim geocoding failed or is unreachable")

    insert_geocode(pid, geocode)
    return {"display_name": geocode.get("display_name")}


@router.get("/{place_id}/visits", dependencies=[Depends(require_upload_token)])
def list_place_visits(place_id: int):
    with get_conn() as conn:
        kp = conn.execute("""
            SELECT kp.id, p.timezone
            FROM known_places kp
            LEFT JOIN places p ON p.id = kp.place_id
            WHERE kp.id = ? AND kp.deleted_at IS NULL
        """, (place_id,)).fetchone()
        if not kp:
            raise HTTPException(status_code=404, detail="Place not found")
        rows = conn.execute("""
            SELECT id, arrived_at, departed_at, duration_mins, notes
            FROM place_visits_cleaned
            WHERE known_place_id = ?
            ORDER BY arrived_at DESC
        """, (place_id,)).fetchall()
        # Visits the rescan could not place, unless a sub-place has been added to them since.
        unknown = {r[0] for r in conn.execute("""
            SELECT s.visit_id FROM visit_sub_place_status s
            JOIN place_visits v ON v.id = s.visit_id AND v.known_place_id = ?
            WHERE s.status IN ('unsure', 'unknown')
              AND NOT EXISTS (SELECT 1 FROM visit_sub_places x WHERE x.visit_id = s.visit_id AND x.removed_at IS NULL)
        """, (place_id,))}
    return {
        "timezone": dict(kp).get("timezone"),
        "visits": [{**_visit_row_to_dict(r), "sub_place_unknown": r["id"] in unknown} for r in rows],
    }

@router.get("/{place_id}/stops", dependencies=[Depends(require_upload_token)])
def list_place_stops(place_id: int):
    with get_conn(read_only=True) as conn:
        if not conn.execute("SELECT 1 FROM known_places WHERE id = ? AND deleted_at IS NULL", (place_id,)).fetchone():
            raise HTTPException(status_code=404, detail="Place not found")
        return {"stops": place_stops(conn, place_id)}

# ---------------------------------------------------------------------------
# Delete / restore (soft)
# ---------------------------------------------------------------------------

@router.delete("/{place_id}", dependencies=[Depends(require_upload_token)])
def delete_place(place_id: int, request: DeletePlaceRequest):
    """Soft-delete a known place. The body must repeat the id (``confirm_id``) so a
    stray or blind DELETE cannot remove a place. Rows are kept and can be restored."""
    if request.confirm_id != place_id:
        raise HTTPException(status_code=400, detail="confirm_id does not match place id")
    with get_conn(read_only=True) as conn:
        row = conn.execute("""
            SELECT kp.id, kp.label, kp.visit_count, kp.total_time_mins,
                   (SELECT COUNT(*) FROM sub_places sp
                     WHERE sp.known_place_id = kp.id AND sp.archived_at IS NULL) AS sub_places
            FROM known_places kp WHERE kp.id = ? AND kp.deleted_at IS NULL
        """, (place_id,)).fetchone()
    if not row:
        raise HTTPException(status_code=404, detail="Place not found")
    if not known_places_table.soft_delete_place(place_id, to_iso_str(datetime.now(timezone.utc))):
        raise HTTPException(status_code=404, detail="Place not found")
    logger.warning("Known place %d (%r) deleted via API: %d visit(s), %d sub-place(s) hidden",
                   place_id, row["label"], row["visit_count"], row["sub_places"])
    return {
        "status": "deleted", "id": place_id, "label": row["label"],
        "visits_hidden": row["visit_count"], "sub_places_hidden": row["sub_places"],
    }


@router.post("/{place_id}/restore", dependencies=[Depends(require_upload_token)])
def restore_place(place_id: int):
    if not known_places_table.restore_place(place_id):
        raise HTTPException(status_code=404, detail="No deleted place with that id")
    return {"status": "restored", "id": place_id}


# ---------------------------------------------------------------------------
# Sub-places
# ---------------------------------------------------------------------------

def _clean(value: Optional[str]) -> Optional[str]:
    """Strip a string; empty becomes None."""
    if value is None:
        return None
    value = value.strip()
    return value or None


def _validate_geo(lat, lon, radius) -> None:
    if (lat is None) != (lon is None):
        raise HTTPException(status_code=422, detail="latitude and longitude must be set together")
    if lat is not None and not (-90 <= lat <= 90 and -180 <= lon <= 180):
        raise HTTPException(status_code=422, detail="latitude/longitude out of range")
    if radius is not None and not (5 <= radius <= 500):
        raise HTTPException(status_code=422, detail="radius_m must be between 5 and 500")


def _validate_place_radius(radius) -> None:
    if radius is not None and not (PLACE_RADIUS_MIN_M <= radius <= PLACE_RADIUS_MAX_M):
        raise HTTPException(status_code=422,
                            detail=f"radius_m must be between {PLACE_RADIUS_MIN_M} and {PLACE_RADIUS_MAX_M}")


def _require_place(place_id: int) -> None:
    with get_conn(read_only=True) as conn:
        if not conn.execute("SELECT 1 FROM known_places WHERE id = ? AND deleted_at IS NULL", (place_id,)).fetchone():
            raise HTTPException(status_code=404, detail="Place not found")


def _place_radius(place_id: int) -> float:
    with get_conn(read_only=True) as conn:
        row = conn.execute("SELECT radius_m FROM known_places WHERE id = ?", (place_id,)).fetchone()
    return effective_radius_m(row["radius_m"] if row else None)


@router.get("/sub-place-types", dependencies=[Depends(require_upload_token)])
def list_sub_place_types():
    return {"types": sub_places_table.list_types()}


@router.get("/{place_id}/sub-places", dependencies=[Depends(require_upload_token)])
def list_sub_places(place_id: int):
    _require_place(place_id)
    return {
        "sub_places": sub_places_table.list_for_place(place_id),
        # Source of truth for the UI's "pin is outside the parent place" warning.
        "parent_radius_m": _place_radius(place_id),
    }


@router.post("/{place_id}/sub-places", dependencies=[Depends(require_upload_token)])
def create_sub_place(place_id: int, request: SubPlaceCreateRequest):
    _require_place(place_id)
    name = _clean(request.name)
    if not name:
        raise HTTPException(status_code=422, detail="name is required")
    _validate_geo(request.latitude, request.longitude, request.radius_m)
    type_name = _clean(request.type)
    sub_id = sub_places_table.insert(SubPlaceRecord(
        known_place_id=place_id,
        name=name,
        type_id=sub_places_table.get_or_create_type(type_name) if type_name else None,
        notes=_clean(request.notes),
        latitude=request.latitude,
        longitude=request.longitude,
        radius_m=request.radius_m,
        wifi_ssid=_clean(request.wifi_ssid),
    ))
    return sub_places_table.get(sub_id)


@router.patch("/sub-places/{sub_place_id}", dependencies=[Depends(require_upload_token)])
def update_sub_place(sub_place_id: int, request: SubPlaceUpdateRequest):
    current = sub_places_table.get(sub_place_id)
    if not current or current["archived_at"]:
        raise HTTPException(status_code=404, detail="Sub-place not found")
    sent = request.model_fields_set
    fields = {}
    if "name" in sent:
        name = _clean(request.name)
        if not name:
            raise HTTPException(status_code=422, detail="name cannot be empty")
        fields["name"] = name
    if "type" in sent:
        type_name = _clean(request.type)
        fields["type_id"] = sub_places_table.get_or_create_type(type_name) if type_name else None
    if "notes" in sent:
        fields["notes"] = _clean(request.notes)
    if "wifi_ssid" in sent:
        fields["wifi_ssid"] = _clean(request.wifi_ssid)
    if "radius_m" in sent:
        if request.radius_m is None:
            raise HTTPException(status_code=422, detail="radius_m cannot be null")
        fields["radius_m"] = request.radius_m
    if "latitude" in sent or "longitude" in sent:
        fields["latitude"] = request.latitude if "latitude" in sent else current["latitude"]
        fields["longitude"] = request.longitude if "longitude" in sent else current["longitude"]
    _validate_geo(fields.get("latitude", current["latitude"]),
                  fields.get("longitude", current["longitude"]),
                  fields.get("radius_m"))
    sub_places_table.update(sub_place_id, **fields)
    return sub_places_table.get(sub_place_id)


@router.delete("/sub-places/{sub_place_id}", dependencies=[Depends(require_upload_token)])
def archive_sub_place(sub_place_id: int):
    """Soft-delete: history is retained, the sub-place is hidden from listings."""
    if not sub_places_table.archive_sub_place(sub_place_id):
        raise HTTPException(status_code=404, detail="Sub-place not found")
    return {"status": "archived"}
