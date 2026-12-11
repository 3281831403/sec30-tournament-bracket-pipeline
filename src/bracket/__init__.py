"""sec30-tournament-bracket-pipeline: a game-server pipeline with exactness, work, size, agreement,
refusal and determinism targets."""

from . import cache, index, ingest, query, report
from .pipeline import Pipeline, run

__all__ = ["Pipeline", "run", "cache", "index", "ingest", "query", "report"]
