import json
import logging
import os
import sys
from contextlib import contextmanager
from math import isfinite
from pathlib import Path


DEFAULT_LOG_PATH = Path(__file__).resolve().parents[1] / "logs" / "integration.log"
EVENT_FIELDS = (
    "timestamp", "event", "request_id", "operation_id", "service", "method",
    "path", "request", "response", "status_code", "duration_ms", "outcome",
    "error", "phase", "previous_phase", "retry",
)


def safe_json_value(value):
    if isinstance(value, dict):
        return {key: safe_json_value(item) for key, item in value.items()}
    if isinstance(value, list):
        return [safe_json_value(item) for item in value]
    if isinstance(value, float) and not isfinite(value):
        return None
    return value


class JsonLinesFormatter(logging.Formatter):
    def format(self, record: logging.LogRecord) -> str:
        fields = vars(record)
        event = {key: fields[key] for key in EVENT_FIELDS if key in fields}
        return json.dumps(safe_json_value(event), ensure_ascii=False, allow_nan=False)


class IntegrationFileHandler(logging.FileHandler):
    def handleError(self, record: logging.LogRecord) -> None:
        # Keep I/O failures visible without interrupting an order in progress.
        error = sys.exc_info()[1]
        reason = error.strerror if isinstance(error, OSError) else type(error).__name__
        logging.getLogger("uvicorn.error").error(
            "Не удалось записать лог интегратора в %s (%s).", self.baseFilename, reason,
        )


@contextmanager
def integration_logging():
    path = Path(os.environ.get("LOG_PATH", str(DEFAULT_LOG_PATH)))
    try:
        path.parent.mkdir(parents=True, exist_ok=True)
        handler = IntegrationFileHandler(path, mode="a", encoding="utf-8", errors="replace")
    except (OSError, ValueError) as exc:
        raise RuntimeError(f"Не удалось открыть LOG_PATH ({path}): {exc}") from exc

    handler.setFormatter(JsonLinesFormatter())
    handler.addFilter(lambda record: hasattr(record, "event"))
    logger = logging.getLogger("integrator")
    previous_level, previous_propagate = logger.level, logger.propagate
    logger.setLevel(logging.INFO)
    logger.propagate = False
    logger.addHandler(handler)
    try:
        yield
    finally:
        logger.removeHandler(handler)
        logger.setLevel(previous_level)
        logger.propagate = previous_propagate
        handler.close()
