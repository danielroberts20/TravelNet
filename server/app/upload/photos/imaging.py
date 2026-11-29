"""
upload/photos/imaging.py
~~~~~~~~~~~~~~~~~~~~~~~~
Turn an uploaded image into what is stored: a compressed copy and a thumbnail with all metadata stripped,
plus the facts worth keeping from its EXIF (read BEFORE it is stripped).

The Shortcut sends JPEG (HEIC cannot be decoded here, so it is rejected with a clear error). EXIF is the
authoritative source for the capture time with its UTC offset, GPS and camera, so it is preferred over the
fields the Shortcut sends alongside; the Shortcut's fields are the fallback if its conversion dropped EXIF.
"""

import io
import logging
from dataclasses import dataclass, field
from datetime import datetime
from typing import Optional

from PIL import Image, ImageCms, ImageOps, UnidentifiedImageError

logger = logging.getLogger(__name__)

EXIF_IFD, GPS_IFD = 0x8769, 0x8825
TAG_MAKE, TAG_MODEL = 0x010F, 0x0110
TAG_DT_ORIGINAL, TAG_DT_DIGITIZED, TAG_OFFSET_ORIGINAL, TAG_OFFSET = 0x9003, 0x9004, 0x9011, 0x9010


class UnsupportedImage(Exception):
    """The bytes are not an image Pillow can open (for example HEIC)."""


@dataclass
class Processed:
    full: bytes
    thumb: bytes
    width: int                  # stored copy
    height: int
    original_width: int
    original_height: int
    exif: dict = field(default_factory=dict)       # DateTimeOriginal, OffsetTimeOriginal, Make, Model
    latitude: Optional[float] = None
    longitude: Optional[float] = None


def _dms(value, ref) -> Optional[float]:
    try:
        d, m, s = (float(x) for x in value)
        deg = d + m / 60 + s / 3600
        return -deg if ref in ("S", "W") else deg
    except Exception:
        return None


def read_exif(im: Image.Image) -> tuple[dict, Optional[float], Optional[float]]:
    out: dict = {}
    lat = lon = None
    try:
        exif = im.getexif()
        if exif.get(TAG_MAKE):
            out["Make"] = str(exif[TAG_MAKE]).strip()
        if exif.get(TAG_MODEL):
            out["Model"] = str(exif[TAG_MODEL]).strip()
        ifd = exif.get_ifd(EXIF_IFD)
        dt = ifd.get(TAG_DT_ORIGINAL) or ifd.get(TAG_DT_DIGITIZED)
        if dt:
            out["DateTimeOriginal"] = str(dt)
        off = ifd.get(TAG_OFFSET_ORIGINAL) or ifd.get(TAG_OFFSET)
        if off:
            out["OffsetTimeOriginal"] = str(off)
        gps = exif.get_ifd(GPS_IFD)
        if gps.get(2) and gps.get(4):
            lat, lon = _dms(gps[2], gps.get(1)), _dms(gps[4], gps.get(3))
    except Exception as e:                      # damaged EXIF must never block storing the picture
        logger.debug("EXIF unreadable: %s", e)
    return out, lat, lon


def _to_srgb(im: Image.Image) -> Image.Image:
    """Phone photos are Display P3; dropping the profile without converting would wash the colours out."""
    icc = im.info.get("icc_profile")
    if icc:
        try:
            src = ImageCms.ImageCmsProfile(io.BytesIO(icc))
            return ImageCms.profileToProfile(im, src, ImageCms.createProfile("sRGB"), outputMode="RGB")
        except Exception as e:
            logger.debug("Colour profile conversion skipped: %s", e)
    return im.convert("RGB")


def _jpeg(im: Image.Image, edge: int, quality: int) -> tuple[bytes, tuple[int, int]]:
    copy = im.copy()
    copy.thumbnail((edge, edge), Image.LANCZOS)      # never enlarges
    buf = io.BytesIO()
    copy.save(buf, "JPEG", quality=quality, optimize=True, progressive=True)   # no exif=, no icc: stripped
    return buf.getvalue(), copy.size


def process_image(data: bytes, max_edge: int, thumb_edge: int, quality: int) -> Processed:
    try:
        im = Image.open(io.BytesIO(data))
        im.load()
    except (UnidentifiedImageError, OSError, SyntaxError, ValueError) as e:
        raise UnsupportedImage(f"{type(e).__name__}: {e}") from e

    exif, lat, lon = read_exif(im)
    original = im.size
    im = ImageOps.exif_transpose(im)                 # bake the rotation in before the orientation tag is dropped
    im = _to_srgb(im)
    full, size = _jpeg(im, max_edge, quality)
    thumb, _ = _jpeg(im, thumb_edge, quality)
    return Processed(full=full, thumb=thumb, width=size[0], height=size[1],
                     original_width=original[0], original_height=original[1], exif=exif, latitude=lat, longitude=lon)


def exif_taken_at_is_plausible(exif: dict) -> bool:
    try:
        datetime.strptime(exif["DateTimeOriginal"], "%Y:%m:%d %H:%M:%S")
        return True
    except Exception:
        return False
