import logging
from typing import Any, cast

from fastapi import APIRouter, Depends, HTTPException, Query
from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncSession

from metrics_service.api.routes_metrics import cache
from metrics_service.db import engine, get_session
from metrics_service.sql import read_sql

logger = logging.getLogger("metrics_service")
router = APIRouter(tags=["health & admin"])


@router.get("/health")
async def health_check(session: AsyncSession = Depends(get_session)):
    try:
        await session.execute(text("SELECT 1"))
        pool = cast(Any, engine.pool)
        pool_stats = {
            "size": pool.size(),
            "checkedin": pool.checkedin(),
            "checkedout": pool.checkedout(),
            "overflow": pool.overflow(),
        }
        return {"status": "healthy", "database": "connected", "pool": pool_stats}
    except Exception as error:
        # The reason goes to the log. It can contain host names.
        logger.exception("database_unhealthy")
        raise HTTPException(status_code=503, detail="Database unreachable") from error


@router.get("/health/pipelines")
async def pipeline_health(
    stale_threshold_seconds: int = Query(
        86400, description="Stale after this long without a successful load"
    ),
    session: AsyncSession = Depends(get_session),
):
    """When each table last loaded, and how many captured changes still wait.

    Looks at runs, not at the age of the data: a quiet shop is not a broken pipeline.
    """
    result = await session.execute(text(read_sql("pipeline_health.sql")))
    return {
        "pipelines": [
            {
                **row,
                "stale": row["seconds_since_success"] is None
                or row["seconds_since_success"] > stale_threshold_seconds
                or row["last_run_status"] == "failed",
            }
            for row in result.mappings()
        ]
    }


@router.get("/admin/cache/stats")
async def cache_stats():
    return cache.stats()


@router.post("/admin/cache/invalidate")
async def invalidate_cache(
    prefix: str = Query(None, description="Optional cache key prefix to invalidate"),
):
    count = cache.invalidate(prefix)
    return {"status": "success", "invalidated_keys_count": count}
