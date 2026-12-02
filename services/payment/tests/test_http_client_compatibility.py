"""The web framework must use the same HTTPX2 objects as our async adapters."""

import warnings

import httpx2
from fastapi import FastAPI
from starlette import testclient


def test_starlette_client_uses_httpx2_without_deprecation_warnings():
    app = FastAPI()

    @app.get("/probe")
    def probe():
        return {"ok": True}

    with warnings.catch_warnings(record=True) as found:
        warnings.simplefilter("always")
        with testclient.TestClient(app) as client:
            assert isinstance(client, httpx2.Client)
            assert client.get("/probe").json() == {"ok": True}
    assert not found, [(w.category.__name__, str(w.message), w.filename) for w in found]
