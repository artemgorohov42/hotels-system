from typing import Annotated, Literal

from fastapi import APIRouter, Depends, Query

from ...application.dpc import occupancy_report, stay_panel
from ...config import settings
from .dependencies import require_token
from .schemas import BatchPanelOut, JobOut, PanelOut, ReferenceOut, ReportOut, ReportRefreshIn

router = APIRouter(prefix="/v1", tags=["analytics"], dependencies=[Depends(require_token)])


@router.post("/reports/main/refresh", status_code=202, response_model=JobOut)
async def refresh_report(body: ReportRefreshIn | None = None) -> dict:
    options = body or ReportRefreshIn()
    return await occupancy_report.refresh(
        options.dataset, broadcast=options.broadcast, skew_join=options.skew_join
    )


@router.get("/reports/main", response_model=ReportOut)
async def get_report() -> dict:
    return await occupancy_report.get_current()


@router.get("/reports/main/reference", response_model=ReferenceOut)
def get_reference(dataset: Literal["small", "large"] = "small") -> dict:
    return {"dataset": dataset, "rows": occupancy_report.compute_reference(dataset)}


@router.get("/panel", response_model=PanelOut)
async def get_panel(panel: str = "main") -> dict:
    return {"windows": await stay_panel.get_stream_windows(panel)}


@router.get("/panel/batch", response_model=BatchPanelOut)
async def get_batch_panel(
    topic: str = settings.events_topic,
    watermark_minutes: Annotated[int | None, Query(ge=0, le=1440)] = None,
) -> dict:
    return {"windows": await stay_panel.compute_batch_windows(topic, watermark_minutes)}
