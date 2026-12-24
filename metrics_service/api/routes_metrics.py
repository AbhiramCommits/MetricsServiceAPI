from datetime import date

from fastapi import APIRouter, Query
from pydantic import BaseModel, Field
from sqlalchemy import text

from metrics_service.cache import TTLCache
from metrics_service.config import settings
from metrics_service.db import AsyncSessionLocal
from metrics_service.sql import read_sql

router = APIRouter(prefix="/metrics", tags=["metrics"])
cache = TTLCache(ttl_seconds=settings.CACHE_TTL_SECONDS)


class DailyRevenueResponse(BaseModel):
    order_date: date = Field(
        description="Source SQL: revenue_daily.sql, column: order_date"
    )
    order_count: int = Field(
        description="Source SQL: revenue_daily.sql, column: order_count"
    )
    total_revenue_cents: int = Field(
        description="Source SQL: revenue_daily.sql, column: total_revenue_cents"
    )
    moving_avg_revenue_7d: float = Field(
        description="Source SQL: revenue_daily.sql, column: moving_avg_revenue_7d (net revenue of the last 7 calendar days, per day)"
    )


class RegionalRevenueResponse(BaseModel):
    region: str = Field(description="Source SQL: revenue_by_region.sql, column: region")
    order_count: int = Field(
        description="Source SQL: revenue_by_region.sql, column: order_count"
    )
    total_revenue_cents: int = Field(
        description="Source SQL: revenue_by_region.sql, column: total_revenue_cents"
    )
    share_of_total_pct: float = Field(
        description="Source SQL: revenue_by_region.sql, column: share_of_total_pct"
    )
    revenue_rank: int = Field(
        description="Source SQL: revenue_by_region.sql, column: revenue_rank (RANK window function)"
    )


class CohortResponse(BaseModel):
    cohort_month: date = Field(
        description="Source SQL: customer_cohorts.sql, column: cohort_month"
    )
    order_month: date = Field(
        description="Source SQL: customer_cohorts.sql, column: order_month"
    )
    cohort_size: int = Field(
        description="Source SQL: customer_cohorts.sql, column: cohort_size"
    )
    active_customers: int = Field(
        description="Source SQL: customer_cohorts.sql, column: active_customers"
    )
    retention_rate_pct: float = Field(
        description="Source SQL: customer_cohorts.sql, column: retention_rate_pct"
    )


class TopCustomerResponse(BaseModel):
    segment: str = Field(description="Source SQL: top_customers.sql, column: segment")
    customer_id: str = Field(
        description="Source SQL: top_customers.sql, column: customer_id"
    )
    region: str = Field(description="Source SQL: top_customers.sql, column: region")
    total_spent_cents: int = Field(
        description="Source SQL: top_customers.sql, column: total_spent_cents"
    )
    order_count: int = Field(
        description="Source SQL: top_customers.sql, column: order_count"
    )
    rank_in_segment: int = Field(
        description="Source SQL: top_customers.sql, column: rank_in_segment"
    )


async def _rows(key: str, sql_file: str, params: dict | None = None) -> list[dict]:
    async def query() -> list[dict]:
        # A session of its own, so cached answers need no database connection.
        async with AsyncSessionLocal() as session:
            result = await session.execute(text(read_sql(sql_file)), params or {})
            return [dict(row) for row in result.mappings()]

    return await cache.get_or_run(key, query)


@router.get("/revenue/daily", response_model=list[DailyRevenueResponse])
async def get_daily_revenue(
    start_date: date | None = Query(
        None, description="Inclusive lower bound on order_date"
    ),
    end_date: date | None = Query(
        None, description="Inclusive upper bound on order_date"
    ),
    limit: int = Query(100, ge=1, le=1000),
):
    return await _rows(
        f"revenue:daily:{start_date}:{end_date}:{limit}",
        "metrics/revenue_daily.sql",
        {"start_date": start_date, "end_date": end_date, "limit": limit},
    )


@router.get("/revenue/by-region", response_model=list[RegionalRevenueResponse])
async def get_revenue_by_region():
    return await _rows("revenue:by_region", "metrics/revenue_by_region.sql")


@router.get("/cohorts", response_model=list[CohortResponse])
async def get_cohorts():
    return await _rows("cohorts", "metrics/customer_cohorts.sql")


@router.get("/top-customers", response_model=list[TopCustomerResponse])
async def get_top_customers(top_n: int = Query(5, ge=1, le=100)):
    return await _rows(
        f"top_customers:{top_n}", "metrics/top_customers.sql", {"top_n": top_n}
    )
