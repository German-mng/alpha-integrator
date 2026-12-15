import asyncio
import json
import logging
from uuid import uuid4

import pytest

from conftest import ServerStartupError
from integrator.app import app
from integrator.clients import CallContext
from integrator.logging_config import IntegrationFileHandler, integration_logging


def test_t17_file_is_created_and_appended_after_restart(start_stack, tmp_path):
    path = tmp_path / "logs" / "integration.log"
    assert not path.parent.exists()
    first = start_stack(log_path=path)
    assert first.log_path == path
    assert path.is_file()
    assert path.read_bytes() == b""
    assert first.integrator.http.get("/api/products").status_code == 200
    first_records = first.log()
    assert [row["event"] for row in first_records] == [
        "request_started", "upstream_call", "request_finished",
    ]
    first.integrator.stop()
    original = path.read_bytes()

    second = start_stack(log_path=path)
    assert second.log_path == path
    assert path.read_bytes() == original
    assert second.integrator.http.get("/api/products").status_code == 200
    all_records = second.log()
    assert path.read_bytes().startswith(original)
    assert all_records[:3] == first_records
    assert [row["event"] for row in all_records[3:]] == [
        "request_started", "upstream_call", "request_finished",
    ]
    assert all_records[0]["request_id"] != all_records[3]["request_id"]


@pytest.mark.parametrize("parent_is_file", [True, False])
def test_t17_unusable_log_path_prevents_startup(start_server, tmp_path, parent_is_file):
    path = tmp_path
    if parent_is_file:
        blocked_parent = tmp_path / "file"
        blocked_parent.write_text("test", encoding="utf-8")
        path = blocked_parent / "integration.log"
    with pytest.raises(ServerStartupError) as failure:
        start_server("integrator.app:app", env={"LOG_PATH": str(path)})
    message = str(failure.value)
    assert "Application startup failed" in message
    assert f"Не удалось открыть LOG_PATH ({path})" in message


def test_t17_repeated_lifespan_closes_handler_and_formats_strict_json(monkeypatch, tmp_path):
    log_path = tmp_path / "integration.log"
    monkeypatch.setenv("LOG_PATH", str(log_path))
    parent = logging.getLogger("integrator")
    child = logging.getLogger("integrator.clients")
    initial_handlers = parent.handlers.copy()
    initial_level, initial_propagate = parent.level, parent.propagate
    contexts = [CallContext(str(uuid4())), CallContext(str(uuid4()))]
    payload = {"name": "Клавиатура", "values": [float("nan"), float("inf"), float("-inf"), None]}

    async def restart():
        for context in contexts:
            async with app.router.lifespan_context(app):
                handler, = [h for h in parent.handlers if isinstance(h, IntegrationFileHandler)]
                assert handler.stream is not None
                context.log(child, "test_event", response=payload)
            assert handler.stream is None
            assert parent.handlers == initial_handlers
            assert (parent.level, parent.propagate) == (initial_level, initial_propagate)

    asyncio.run(restart())
    raw = log_path.read_text(encoding="utf-8")
    lines = raw.splitlines()
    assert len(lines) == len(contexts)
    assert "Клавиатура" in raw
    for line, context in zip(lines, contexts, strict=True):
        row = json.loads(line)
        assert row["request_id"] == context.request_id
        assert row["response"] == {"name": "Клавиатура", "values": [None, None, None, None]}


def test_t17_write_error_is_reported(monkeypatch, tmp_path, caplog):
    log_path = tmp_path / "integration.log"
    monkeypatch.setenv("LOG_PATH", str(log_path))

    def fail_write(_):
        raise OSError(28, "Test disk is full")

    with integration_logging():
        parent = logging.getLogger("integrator")
        handler, = [h for h in parent.handlers if isinstance(h, IntegrationFileHandler)]
        monkeypatch.setattr(handler.stream, "write", fail_write)
        CallContext(str(uuid4())).log(logging.getLogger("integrator.clients"), "test_event")

    assert "Не удалось записать лог интегратора" in caplog.text
    assert str(log_path) in caplog.text
    assert "Test disk is full" in caplog.text
