from fastapi import APIRouter, Depends

from ...application.integration import ComputeIsBusy, IntegrationTask, integrate
from ..common.problems import Problem
from .dependencies import require_token
from .schemas import ComputeIn, ComputeOut

router = APIRouter(prefix="/v1", tags=["compute"], dependencies=[Depends(require_token)])


@router.post("/compute", response_model=ComputeOut)
def compute(body: ComputeIn) -> dict:
    """A plain `def`: waiting for the processes takes a thread, not the event loop."""
    try:
        return integrate(IntegrationTask(**body.model_dump()))
    except ComputeIsBusy:
        raise Problem(
            429, "compute-is-busy", "Too many computations are waiting", headers={"Retry-After": "5"}
        ) from None
