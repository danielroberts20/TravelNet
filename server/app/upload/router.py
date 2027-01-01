"""
upload/router.py
~~~~~~~~~~~~~~~~
Aggregates the upload sub-routers (location, transaction, health, journal, periods, places, flight, watchdog, photos,
cost of living, shortcut) under the /upload prefix.  Each domain manages its own authentication and validation.
"""
from fastapi import APIRouter  # type: ignore
import logging

from upload.location.router import router as location_router
from upload.transaction.router import router as transaction_router
from upload.transaction.review import router as review_router
from upload.transaction.aliases import router as aliases_router
from upload.transaction.merchants import router as merchants_router
from upload.transaction.spend_notes import router as spend_notes_edit_router
from upload.review_queue import router as review_queue_router
from upload.health.router import router as health_router
from upload.journal.router import router as journal_router
from upload.periods.router import router as periods_router
from upload.places.router import router as places_router
from upload.flight.router import router as flight_router
from upload.watchdog.router import router as watchdog_router
from upload.photos.router import router as photos_router
from upload.cost_of_living.router import router as col_router
from upload.shortcut.router import router as shortcut_router

router = APIRouter()
logger = logging.getLogger(__name__)

router.include_router(location_router, prefix="/location")
router.include_router(transaction_router, prefix="/transaction")
router.include_router(review_router, prefix="/transaction/review")
router.include_router(aliases_router, prefix="/transaction/aliases")
router.include_router(merchants_router, prefix="/transaction/merchants")
router.include_router(spend_notes_edit_router, prefix="/transaction/spend-notes")
router.include_router(review_queue_router, prefix="/review-queue")
router.include_router(health_router, prefix="/health")
router.include_router(journal_router, prefix="/journal")
router.include_router(periods_router, prefix="/periods")
router.include_router(places_router, prefix="/places")
router.include_router(flight_router, prefix="/flight")
router.include_router(watchdog_router, prefix="/watchdog")
router.include_router(photos_router, prefix="/photos")
router.include_router(col_router, prefix="/cost-of-living")
router.include_router(shortcut_router, prefix="/shortcut")
