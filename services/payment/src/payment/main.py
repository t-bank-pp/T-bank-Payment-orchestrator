import logging
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from pathlib import Path

from fastapi import FastAPI, Request
from fastapi.responses import JSONResponse
from fastapi.staticfiles import StaticFiles

from payment.api.panel import router as panel_router
from payment.api.payments import router as payments_router
from payment.api.schemas import ErrorDetail, ErrorResponse
from payment.api.stand import router as stand_router
from payment.config import Settings, get_settings
from payment.db.session import Database

logger = logging.getLogger(__name__)


def create_app(settings: Settings | None = None) -> FastAPI:
    settings = settings or get_settings()

    @asynccontextmanager
    async def lifespan(app: FastAPI) -> AsyncIterator[None]:
        database = Database(settings)
        app.state.database = database
        app.state.settings = settings
        try:
            yield
        finally:
            await database.close()

    app = FastAPI(title=settings.app_name, version="0.1.0", lifespan=lifespan)
    app.include_router(payments_router)
    app.mount(
        "/panel/static",
        StaticFiles(directory=Path(__file__).parent / "static"),
        name="panel_static",
    )
    app.include_router(panel_router)
    app.include_router(stand_router)

    @app.exception_handler(Exception)
    async def internal_error(request: Request, exc: Exception) -> JSONResponse:
        logger.error("Unhandled payment service error: %s", type(exc).__name__)
        error = ErrorResponse(
            error=ErrorDetail(code="INTERNAL_ERROR", message="Внутренняя ошибка сервиса")
        )
        return JSONResponse(status_code=500, content=error.model_dump())

    @app.get("/health/live", tags=["Health"])
    async def live() -> dict[str, str]:
        return {"status": "ok"}

    @app.get(
        "/health/ready", tags=["Health"], responses={503: {"description": "Database unavailable"}}
    )
    async def ready(request: Request) -> JSONResponse:
        database: Database = request.app.state.database
        try:
            await database.check_connection()
        except Exception:
            # Do not include a connection URL or credentials in a public response/log.
            logger.warning("Database readiness check failed")
            return JSONResponse(status_code=503, content={"status": "unavailable"})
        return JSONResponse(content={"status": "ok"})

    return app
