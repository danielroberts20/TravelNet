"""The cash and cost-of-living upload routes require the upload token (they are reachable from the internet)."""
from unittest.mock import patch

import pytest
from fastapi import FastAPI
from fastapi.testclient import TestClient

from upload.cost_of_living.router import router as col_router
from upload.transaction.router import router as tx_router

CASH = {"amount": -5.0, "currency": "AUD", "description": "Coffee"}


@pytest.fixture
def client():
    app = FastAPI()
    app.include_router(tx_router, prefix="/upload/transaction")
    app.include_router(col_router, prefix="/upload/cost-of-living")
    with patch("auth.settings") as s:
        s.upload_token = "right-token"
        with TestClient(app) as c:
            yield c


@pytest.mark.parametrize("path,body", [("/upload/transaction/cash", CASH), ("/upload/cost-of-living", {})])
def test_no_token_is_rejected(client, path, body):
    assert client.post(path, json=body).status_code == 401


@pytest.mark.parametrize("path,body", [("/upload/transaction/cash", CASH), ("/upload/cost-of-living", {})])
def test_wrong_token_is_rejected(client, path, body):
    assert client.post(path, json=body, headers={"Authorization": "Bearer nope"}).status_code == 401


@pytest.mark.parametrize("path", ["/upload/transaction/cash", "/upload/cost-of-living"])
def test_right_token_gets_past_auth(client, path):
    # An empty body fails validation (422): proof the request got past the auth check without touching the database.
    r = client.post(path, json={}, headers={"Authorization": "Bearer right-token"})
    assert r.status_code == 422
