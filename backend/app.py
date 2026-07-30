from __future__ import annotations

import asyncio
import json
import logging
from datetime import datetime
from contextlib import asynccontextmanager
from pathlib import Path
from uuid import UUID

import yaml
from fastapi import FastAPI, HTTPException, Query, Request
from fastapi.middleware.cors import CORSMiddleware
from fastapi.responses import StreamingResponse
from pydantic import BaseModel

from .cassandra_client import connect as connect_cassandra
from .config import Settings
from .inference.model_loader import load_llm
from .inference.engine import GenerationEngine
from .inference.prompt_builder import load_env_yaml

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(name)s — %(message)s",
)
log = logging.getLogger(__name__)

settings = Settings()


# ---------------------------------------------------------------------------
# Lifespan — load model and env once, attach to app.state
# ---------------------------------------------------------------------------


@asynccontextmanager
async def lifespan(app: FastAPI):
    log.info("Loading environment metadata from %s", settings.ENV_YAML_GDELT_PATH)
    gdelt_env_yaml = load_env_yaml(Path(settings.ENV_YAML_GDELT_PATH))
    log.info("Loading environment metadata from %s", settings.ENV_YAML_AMAZON_PATH)
    amazon_env_yaml = load_env_yaml(Path(settings.ENV_YAML_AMAZON_PATH))
    env_yaml_map = {"gdelt": gdelt_env_yaml, "amazon": amazon_env_yaml}
    log.info(
        "environment metadata loaded (gdelt=%d chars, amazon=%d chars)",
        len(gdelt_env_yaml), len(amazon_env_yaml),
    )

    if settings.MOCK_LLM:
        log.warning("MOCK_LLM=true — skipping model load, returning canned responses")
        llm = None
    else:
        log.info("Connecting to Ollama model: %s", settings.OLLAMA_MODEL)
        llm = await asyncio.to_thread(
            load_llm,
            settings.OLLAMA_BASE_URL,
            settings.OLLAMA_MODEL,
            settings.MAX_NEW_TOKENS,
            settings.OLLAMA_NUM_CTX,
            settings.OLLAMA_API_TOKEN,
        )
        log.info("Ollama client ready")

    cassandra_session = await asyncio.to_thread(
        connect_cassandra,
        settings.CASSANDRA_HOST,
        settings.CASSANDRA_PORT,
        settings.CASSANDRA_USERNAME,
        settings.CASSANDRA_PASSWORD,
        settings.CASSANDRA_KEYSPACE,
    )

    app.state.engine = GenerationEngine(
        llm=llm,
        env_yaml_map=env_yaml_map,
        max_attempts=settings.MAX_ATTEMPTS,
        mock=settings.MOCK_LLM,
        cassandra_session=cassandra_session,
    )
    app.state.env_yaml_paths = {
        "gdelt": settings.ENV_YAML_GDELT_PATH,
        "amazon": settings.ENV_YAML_AMAZON_PATH,
    }
    app.state.cassandra_session = cassandra_session

    yield

    if cassandra_session is not None:
        cassandra_session.cluster.shutdown()


# ---------------------------------------------------------------------------
# App
# ---------------------------------------------------------------------------

app = FastAPI(title="NL2Pipeline API", version="0.1.0", lifespan=lifespan)

app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],
    allow_methods=["*"],
    allow_headers=["*"],
)


# ---------------------------------------------------------------------------
# Request models
# ---------------------------------------------------------------------------


class GenerateRequest(BaseModel):
    prompt: str
    environment_override: str | None = None


# ---------------------------------------------------------------------------
# Routes
# ---------------------------------------------------------------------------


def _sse(event: str, data: dict) -> str:
    return f"event: {event}\ndata: {json.dumps(data)}\n\n"


def _serialise_run(row) -> dict:
    created_at = getattr(row, "created_at", None)
    if isinstance(created_at, datetime):
        created_at = created_at.isoformat()

    return {
        "run_id": str(getattr(row, "run_id", "")),
        "prompt": getattr(row, "nl_prompt", "") or "",
        "generated_code": getattr(row, "generated_code", "") or "",
        "status": getattr(row, "status", "") or "unknown",
        "error_msg": getattr(row, "error_msg", None),
        "attempts": getattr(row, "attempt_number", None),
        "model_used": getattr(row, "model_used", "") or "",
        "latency_ms": getattr(row, "latency_ms", None),
        "created_at": created_at,
    }


def _list_runs(session, limit: int) -> list[dict]:
    # pipeline_runs is an observability table keyed by run_id, so list queries
    # are intentionally small and sorted in the API for the demo history panel.
    fetch_limit = min(max(limit * 3, limit), 300)
    rows = session.execute(
        f"""
        SELECT run_id, nl_prompt, generated_code, status, error_msg,
               attempt_number, model_used, latency_ms, created_at
        FROM pipeline_runs
        LIMIT {fetch_limit}
        """
    )
    runs = [_serialise_run(row) for row in rows]
    runs.sort(key=lambda item: item.get("created_at") or "", reverse=True)
    return runs[:limit]


def _get_run(session, run_id: UUID) -> dict | None:
    row = session.execute(
        """
        SELECT run_id, nl_prompt, generated_code, status, error_msg,
               attempt_number, model_used, latency_ms, created_at
        FROM pipeline_runs
        WHERE run_id = %s
        """,
        (run_id,),
    ).one()
    return _serialise_run(row) if row else None


@app.post("/generate")
async def generate(req: GenerateRequest, request: Request):
    engine: GenerationEngine = request.app.state.engine

    async def stream():
        async for item in engine.run(req.prompt, req.environment_override):
            yield _sse(item["event"], item["data"])

    return StreamingResponse(
        stream(),
        media_type="text/event-stream",
        headers={"Cache-Control": "no-cache", "X-Accel-Buffering": "no"},
    )


@app.get("/environments")
async def get_environments(
    request: Request,
    dataset: str = Query("gdelt", pattern="^(gdelt|amazon)$"),
):
    """Return the requested dataset's environment metadata as parsed JSON for the React UI."""
    path = request.app.state.env_yaml_paths[dataset]
    with open(path, "r", encoding="utf-8") as fh:
        return yaml.safe_load(fh)


@app.get("/runs")
async def list_runs(request: Request, limit: int = Query(20, ge=1, le=100)):
    session = getattr(request.app.state, "cassandra_session", None)
    if session is None:
        return {"storage": "unavailable", "runs": []}

    try:
        runs = await asyncio.to_thread(_list_runs, session, limit)
        return {"storage": "cassandra", "runs": runs}
    except Exception as exc:
        log.warning("Failed to list pipeline runs: %s", exc)
        raise HTTPException(status_code=503, detail="Run history is unavailable.") from exc


@app.get("/runs/{run_id}")
async def get_run(run_id: UUID, request: Request):
    session = getattr(request.app.state, "cassandra_session", None)
    if session is None:
        raise HTTPException(status_code=503, detail="Run history storage is unavailable.")

    try:
        run = await asyncio.to_thread(_get_run, session, run_id)
    except Exception as exc:
        log.warning("Failed to load pipeline run %s: %s", run_id, exc)
        raise HTTPException(status_code=503, detail="Run history is unavailable.") from exc

    if run is None:
        raise HTTPException(status_code=404, detail="Run not found.")

    return run


@app.get("/health")
async def health():
    return {"status": "ok"}
