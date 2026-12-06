"""
test_auth.py — Unit tests for auth.py dependency functions.

Covers require_upload_token():
  - UPLOAD_TOKEN not configured → HTTPException(500)
  - Correct "Bearer <token>" header → passes
  - Wrong token value → HTTPException(401)
  - Missing header (None) → HTTPException(401)
  - Header without "Bearer" prefix → HTTPException(401)

Covers verify_overland_token():
  - Correct "Bearer <token>" header → passes
  - Wrong token value → HTTPException(401)
  - Non-Bearer scheme → HTTPException(401)
  - Empty token part → HTTPException(401)
"""

import pytest
from unittest.mock import patch, MagicMock
from fastapi import HTTPException

from auth import require_upload_token, verify_overland_token


def _settings(upload_token="", overland_token=""):
    s = MagicMock()
    s.upload_token = upload_token
    s.overland_token = overland_token
    return s


# ---------------------------------------------------------------------------
# require_upload_token
# ---------------------------------------------------------------------------

class TestRequireUploadToken:

    def test_empty_token_raises_500(self):
        """No token configured → HTTP 500 (fail-closed, not fail-open)."""
        with patch("auth.settings", _settings(upload_token="")):
            with pytest.raises(HTTPException) as exc_info:
                require_upload_token(authorization=None)
        assert exc_info.value.status_code == 500

    def test_none_token_raises_500(self):
        with patch("auth.settings", _settings(upload_token=None)):
            with pytest.raises(HTTPException) as exc_info:
                require_upload_token(authorization=None)
        assert exc_info.value.status_code == 500

    def test_correct_bearer_token_passes(self):
        with patch("auth.settings", _settings(upload_token="secret")):
            require_upload_token(authorization="Bearer secret")  # no exception

    def test_wrong_token_raises_401(self):
        with patch("auth.settings", _settings(upload_token="secret")):
            with pytest.raises(HTTPException) as exc_info:
                require_upload_token(authorization="Bearer wrong")
        assert exc_info.value.status_code == 401

    def test_missing_header_raises_401(self):
        with patch("auth.settings", _settings(upload_token="secret")):
            with pytest.raises(HTTPException) as exc_info:
                require_upload_token(authorization=None)
        assert exc_info.value.status_code == 401

    def test_no_bearer_prefix_raises_401(self):
        with patch("auth.settings", _settings(upload_token="secret")):
            with pytest.raises(HTTPException) as exc_info:
                require_upload_token(authorization="secret")  # missing "Bearer "
        assert exc_info.value.status_code == 401

    def test_different_scheme_raises_401(self):
        with patch("auth.settings", _settings(upload_token="secret")):
            with pytest.raises(HTTPException) as exc_info:
                require_upload_token(authorization="Token secret")
        assert exc_info.value.status_code == 401


# ---------------------------------------------------------------------------
# verify_overland_token
# ---------------------------------------------------------------------------

class TestVerifyOverlandToken:

    def test_correct_bearer_token_passes(self):
        with patch("auth.settings", _settings(overland_token="gps-token")):
            verify_overland_token(authorization="Bearer gps-token")  # no exception

    def test_wrong_token_raises_401(self):
        with patch("auth.settings", _settings(overland_token="gps-token")):
            with pytest.raises(HTTPException) as exc_info:
                verify_overland_token(authorization="Bearer wrong")
        assert exc_info.value.status_code == 401

    def test_non_bearer_scheme_raises_401(self):
        with patch("auth.settings", _settings(overland_token="gps-token")):
            with pytest.raises(HTTPException) as exc_info:
                verify_overland_token(authorization="Token gps-token")
        assert exc_info.value.status_code == 401

    def test_empty_token_part_raises_401(self):
        with patch("auth.settings", _settings(overland_token="gps-token")):
            with pytest.raises(HTTPException) as exc_info:
                verify_overland_token(authorization="Bearer ")
        assert exc_info.value.status_code == 401

    def test_case_insensitive_bearer_scheme(self):
        """Scheme matching is case-insensitive (bearer vs Bearer)."""
        with patch("auth.settings", _settings(overland_token="gps-token")):
            verify_overland_token(authorization="bearer gps-token")  # no exception


# ---- remediation 3.1: constant-time comparisons, fail closed (2026-12-06) -----------------------------------------

import auth as _auth


def test_token_checks_use_constant_time_comparison():
    """No token check compares with != or == any more (timing leak)."""
    src = open(_auth.__file__).read()
    assert "authorization != " not in src and "token != settings" not in src
    assert src.count("compare_digest") >= 3


def test_watchdog_token_fails_closed_when_unset():
    s = MagicMock(watchdog_token="")
    with patch("auth.settings", s):
        with pytest.raises(HTTPException) as e:
            _auth.require_watchdog_token("Bearer anything")
    assert e.value.status_code == 503


def test_watchdog_token_accepts_the_right_bearer_only():
    s = MagicMock(watchdog_token="w-secret")
    with patch("auth.settings", s):
        _auth.require_watchdog_token("Bearer w-secret")
        for bad in ("Bearer nope", "w-secret", None, ""):
            with pytest.raises(HTTPException) as e:
                _auth.require_watchdog_token(bad)
            assert e.value.status_code == 401


def test_overland_fails_closed_on_an_empty_token():
    """An empty OVERLAND_TOKEN used to accept a bare 'Bearer ' header."""
    with patch("auth.settings", _settings(overland_token="")):
        for header in ("Bearer ", "Bearer x"):
            with pytest.raises(HTTPException):
                verify_overland_token(header)
