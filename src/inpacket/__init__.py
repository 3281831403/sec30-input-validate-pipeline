"""输入校验.

Records are 输入校验 events over one server run.  A probe asks how many
records share one family value and which leading identifiers come back.""";

from . import cache, index, ingest, pipeline, query, report
from .pipeline import Pipeline, run

__all__ = ["Pipeline", "run", "cache", "index", "ingest", "pipeline", "query", "report"]
