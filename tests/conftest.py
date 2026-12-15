import asyncio
import json
import os
import re
import subprocess
import sys
from collections import Counter
from contextlib import ExitStack
from dataclasses import dataclass
from importlib import import_module
from itertools import count
from pathlib import Path
from queue import Empty, Queue
from threading import Thread
from time import monotonic

import httpx
import pytest
from fastapi import FastAPI, Request
from fastapi.responses import JSONResponse, PlainTextResponse, Response


ROOT = Path(__file__).resolve().parents[1]
UPSTREAM_TIMEOUT = 0.6


def reject_nonfinite_json(value):
    raise ValueError(f"Недопустимая константа JSON: {value}")


def fault_service():
    """Exercise the real service behind an HTTP fault injector in its own process."""
    service = os.environ["ALPHA_TEST_SERVICE"]
    fault = os.environ["ALPHA_TEST_FAULT"]
    target = import_module(f"{service}.app").app
    app = FastAPI()
    seen = Counter()
    release_create = asyncio.Event()
    delayed_create_finished = asyncio.Event()
    delayed_status = None
    both_preflights = asyncio.Event()
    preflights = 0

    def rejected():
        return JSONResponse(
            {"error": {"code": "ORDER_REJECTED", "message": "Test refusal before write"}},
            status_code=503,
        )

    @app.post("/__test/release-create")
    async def release():
        release_create.set()
        await asyncio.wait_for(delayed_create_finished.wait(), timeout=3)
        return {"status": delayed_status}

    @app.middleware("http")
    async def inject(request: Request, call_next):
        nonlocal preflights, delayed_status
        path = request.url.path
        method = request.method
        seen[method, path] += 1
        attempt = seen[method, path]

        if method == "GET" and path in {"/products", "/products/P001"}:
            if fault == "catalog_non_json_all_reads":
                return PlainTextResponse("not JSON")
            if fault == "catalog_invalid_text":
                content = "Ошибка каталога\r\n".encode() + b"\xff\x01" + b"x" * 5000
                return Response(content, media_type="text/plain")
            if fault == "catalog_nonfinite_json":
                return Response(b'{"stock":[NaN,Infinity,-Infinity]}', media_type="application/json")

        if method == "GET" and path == "/products/P001":
            if fault == "catalog_timeout":
                await asyncio.sleep(UPSTREAM_TIMEOUT * 3)
            if fault == "catalog_non_json":
                return PlainTextResponse("not JSON")
            if fault == "catalog_invalid_encoding":
                return Response(
                    b"not gzip", media_type="application/json", headers={"Content-Encoding": "gzip"}
                )
            if fault == "catalog_invalid_stock":
                return JSONResponse({"id": "P001", "name": "Keyboard", "stock": True})
            if fault == "catalog_wrong_product":
                return JSONResponse({"id": "P002", "name": "Mouse", "stock": 5})

        if fault == "parallel_preflights" and method == "GET" and path.startswith("/orders/by-operation/"):
            preflights += 1
            if preflights == 2:
                both_preflights.set()
            await both_preflights.wait()

        if (
            fault in {"order_rejection_invalid_json", "order_rejection_invalid_media"}
            and method == "GET" and path.startswith("/orders/by-operation/") and attempt == 2
        ):
            return PlainTextResponse("order lookup unavailable", status_code=503)

        if method == "POST" and path == "/orders":
            if fault == "reject_order":
                return rejected()
            if fault == "lose_create_response" and attempt == 1:
                result = await call_next(request)
                if result.status_code == 201:
                    await asyncio.sleep(UPSTREAM_TIMEOUT * 3)
                return result
            if fault in {"order_rejection_invalid_json", "order_rejection_invalid_media"} and attempt == 1:
                result = await call_next(request)
                if result.status_code != 201:
                    return result
                payload = {"error": {"code": "ORDER_REJECTED", "message": "Test refusal"}}
                if fault == "order_rejection_invalid_media":
                    return PlainTextResponse(json.dumps(payload), status_code=503)
                payload.update(padding="x" * 5000, bad_number=float("nan"))
                return Response(json.dumps(payload), status_code=503, media_type="application/json")
            if fault == "wrong_order_response" and attempt == 1:
                result = await call_next(request)
                if result.status_code == 201:
                    parts = [part async for part in result.body_iterator]
                    order = json.loads(b"".join(parts))
                    return JSONResponse({**order, "quantity": order["quantity"] + 1}, status_code=201)
                return result
            if fault == "retry_create" and attempt == 1:
                return PlainTextResponse("malformed creation response", status_code=201)
            if fault == "late_create":
                if attempt == 1:
                    await request.body()
                    await release_create.wait()
                    result = await call_next(request)
                    delayed_status = result.status_code
                    delayed_create_finished.set()
                    return result
                return rejected()

        if method == "POST" and path == "/stock/restore" and attempt == 1:
            if fault == "fail_restore":
                return PlainTextResponse("restore result unavailable", status_code=503)
            if fault == "lose_restore_response":
                result = await call_next(request)
                if result.status_code == 200:
                    return PlainTextResponse("malformed restore response")
                return result

        if method == "POST" and path == "/stock/debit" and attempt == 1:
            if fault == "lose_debit_response":
                result = await call_next(request)
                if result.status_code == 200:
                    return PlainTextResponse("malformed debit response")
                return result
            if fault == "retry_debit":
                return PlainTextResponse("malformed debit response")
        if (
            fault == "lose_debit_response" and method == "GET"
            and path.startswith("/stock/operations/") and attempt == 1
        ):
            return PlainTextResponse("stock lookup unavailable", status_code=503)
        return await call_next(request)

    app.mount("/", target)
    return app


@dataclass
class Server:
    url: str
    http: httpx.Client
    process: subprocess.Popen

    @property
    def port(self):
        return self.http.base_url.port

    def stop(self):
        if self.process.poll() is None:
            self.process.terminate()
            try:
                self.process.wait(timeout=5)
            except subprocess.TimeoutExpired:
                self.process.kill()
                self.process.wait(timeout=5)


@dataclass
class Stack:
    catalog: Server
    orders: Server
    integrator: Server
    log_path: Path

    def log(self):
        with self.log_path.open(encoding="utf-8") as log:
            return [json.loads(line, parse_constant=reject_nonfinite_json) for line in log]


class ServerStartupError(RuntimeError):
    pass


@pytest.fixture
def start_server():
    with ExitStack() as stack:
        def start(target, *, factory=False, port=0, env=None):
            command = [
                sys.executable, "-B", "-m", "uvicorn", target,
                "--app-dir", str(ROOT / "tests"), "--host", "127.0.0.1",
                "--port", str(port), "--workers", "1", "--no-access-log", "--no-use-colors",
            ]
            if factory:
                command.append("--factory")
            process = subprocess.Popen(
                command, cwd=ROOT, env={**os.environ, "PYTHONIOENCODING": "utf-8", **(env or {})},
                stdout=subprocess.PIPE, stderr=subprocess.STDOUT,
                text=True, encoding="utf-8", errors="replace",
            )
            lines = Queue()
            output = []

            def read_output():
                for line in process.stdout:
                    lines.put(line)
                lines.put(None)

            reader = Thread(target=read_output, daemon=True)
            server = Server("", None, process)
            stack.callback(process.stdout.close)
            stack.callback(reader.join, 5)
            stack.callback(server.stop)
            reader.start()
            deadline = monotonic() + 10
            while True:
                try:
                    line = lines.get(timeout=max(0, deadline - monotonic()))
                except Empty:
                    pytest.fail(f"{target}: startup timed out\n{''.join(output)}")
                if line is None:
                    raise ServerStartupError(f"{target}: exited before startup\n{''.join(output)}")
                output.append(line)
                address = re.search(r"Uvicorn running on (http://127\.0\.0\.1:\d+)", line)
                if address:
                    server.url = address[1]
                    server.http = stack.enter_context(httpx.Client(
                        base_url=server.url, timeout=6, trust_env=False,
                    ))
                    return server

        yield start


@pytest.fixture
def start_stack(start_server, tmp_path):
    stack_numbers = count(1)

    def start(*, catalog_fault=None, orders_fault=None, log_path=None):
        def external(service, fault):
            if fault is None:
                return start_server(f"{service}.app:app")
            return start_server("conftest:fault_service", factory=True, env={
                "ALPHA_TEST_SERVICE": service,
                "ALPHA_TEST_FAULT": fault,
            })

        catalog = external("catalog", catalog_fault)
        orders = external("orders", orders_fault)
        if log_path is None:
            log_path = tmp_path / f"stack-{next(stack_numbers)}" / "logs" / "integration.log"
        integrator = start_server("integrator.app:app", env={
            "CATALOG_URL": catalog.url,
            "ORDERS_URL": orders.url,
            "HTTP_TIMEOUT_SECONDS": str(UPSTREAM_TIMEOUT),
            "LOG_PATH": str(log_path),
        })
        return Stack(catalog, orders, integrator, log_path)

    return start


@pytest.fixture
def services(start_stack):
    return start_stack()
