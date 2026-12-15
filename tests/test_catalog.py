import re
import subprocess
import sys
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from queue import Empty, Queue
from threading import Barrier, Thread
from time import monotonic
from urllib.parse import quote

import httpx
import pytest


@pytest.fixture
def catalog():
    # Uvicorn получает свободный порт напрямую от ОС, без окна между выбором и привязкой.
    command = [
        sys.executable, "-B", "-m", "uvicorn", "catalog.app:app",
        "--host", "127.0.0.1", "--port", "0", "--workers", "1",
        "--no-access-log", "--no-use-colors",
    ]
    with subprocess.Popen(
        command, cwd=Path(__file__).resolve().parents[1], stdout=subprocess.PIPE,
        stderr=subprocess.STDOUT, text=True, encoding="utf-8", errors="replace",
    ) as process:
        lines: Queue[str | None] = Queue()

        def read_output():
            assert process.stdout is not None
            for line in process.stdout:
                lines.put(line)
            lines.put(None)

        reader = Thread(target=read_output, daemon=True)
        reader.start()
        startup_log = []
        deadline = monotonic() + 10
        try:
            while True:
                try:
                    line = lines.get(timeout=max(0, deadline - monotonic()))
                except Empty:
                    pytest.fail("Истекло время запуска каталога:\n" + "".join(startup_log))
                if line is None:
                    pytest.fail("Каталог завершился при запуске:\n" + "".join(startup_log))
                startup_log.append(line)
                address = re.search(r"Uvicorn running on (http://127\.0\.0\.1:\d+)", line)
                if address:
                    break

            with httpx.Client(base_url=address[1], timeout=5, trust_env=False) as client:
                yield client
        finally:
            if process.poll() is None:
                process.terminate()
            try:
                process.wait(timeout=5)
            except subprocess.TimeoutExpired:
                process.kill()
                process.wait(timeout=5)
            reader.join(timeout=5)


def stock_change(operation_id="op-1", product_id="P001", quantity=2):
    return {"operation_id": operation_id, "product_id": product_id, "quantity": quantity}


def assert_error(response, status, code):
    assert response.status_code == status, response.text
    error = response.json()["error"]
    assert error["code"] == code
    assert error["message"]


def assert_stock(catalog, expected, product_id="P001"):
    response = catalog.get(f"/products/{product_id}")
    assert response.status_code == 200
    assert response.json()["stock"] == expected


def assert_operation(response, change, state):
    assert response.status_code == 200, response.text
    assert response.json() == {**change, "state": state}


def test_list_products(catalog):
    response = catalog.get("/products")
    assert response.status_code == 200
    assert response.json() == {"products": [
        {"id": "P001", "name": "Клавиатура", "stock": 10},
        {"id": "P002", "name": "Мышь", "stock": 5},
        {"id": "P003", "name": "Кабель", "stock": 0},
    ]}


def test_get_existing_and_unknown_product(catalog):
    response = catalog.get("/products/P002")
    assert response.status_code == 200
    assert response.json() == {"id": "P002", "name": "Мышь", "stock": 5}
    assert_error(catalog.get("/products/P999"), 404, "PRODUCT_NOT_FOUND")


@pytest.mark.parametrize("quantity,remaining", [(2, 8), (10, 0)])
def test_debit(catalog, quantity, remaining):
    change = stock_change(quantity=quantity)
    assert_operation(catalog.post("/stock/debit", json=change), change, "debited")
    assert_stock(catalog, remaining)


@pytest.mark.parametrize("product_id,quantity,stock", [("P001", 11, 10), ("P003", 1, 0)])
def test_debit_insufficient_stock(catalog, product_id, quantity, stock):
    change = stock_change(product_id=product_id, quantity=quantity)
    assert_error(catalog.post("/stock/debit", json=change), 409, "INSUFFICIENT_STOCK")
    assert_error(catalog.get("/stock/operations/op-1"), 404, "OPERATION_NOT_FOUND")
    assert_stock(catalog, stock, product_id)


def test_debit_unknown_product(catalog):
    change = stock_change(product_id="P999")
    assert_error(catalog.post("/stock/debit", json=change), 404, "PRODUCT_NOT_FOUND")
    assert_error(catalog.get("/stock/operations/op-1"), 404, "OPERATION_NOT_FOUND")
    assert_stock(catalog, 10)


@pytest.mark.parametrize("path", ["/stock/debit", "/stock/restore"])
def test_reject_invalid_request_bodies(catalog, path):
    change = stock_change()
    invalid_bodies = [
        {**change, "quantity": quantity}
        for quantity in (0, -1, 1.5, 2.0, True, False, "2", None)
    ]
    invalid_bodies.extend([
        {**change, "operation_id": ""},
        {**change, "operation_id": "  "},
        {**change, "operation_id": 1},
        {**change, "product_id": ""},
        {**change, "product_id": 1},
        {**change, "extra": "value"},
        {"operation_id": "op-1", "product_id": "P001"},
    ])
    for body in invalid_bodies:
        assert_error(catalog.post(path, json=body), 422, "VALIDATION_ERROR")
    assert_error(
        catalog.post(path, content="{", headers={"Content-Type": "application/json"}),
        422, "VALIDATION_ERROR",
    )
    assert_error(
        catalog.post(path, content=b'{"product_id":"\xff"}', headers={"Content-Type": "application/json"}),
        422, "VALIDATION_ERROR",
    )
    assert_error(catalog.get("/stock/operations/op-1"), 404, "OPERATION_NOT_FOUND")
    assert_stock(catalog, 10)


def test_repeat_debit(catalog):
    change = stock_change(quantity=10)
    assert_operation(catalog.post("/stock/debit", json=change), change, "debited")
    assert_operation(catalog.post("/stock/debit", json=change), change, "debited")
    assert_stock(catalog, 0)


@pytest.mark.parametrize("path", ["/stock/debit", "/stock/restore"])
def test_conflicting_operation_parameters(catalog, path):
    change = stock_change()
    assert_operation(catalog.post("/stock/debit", json=change), change, "debited")
    for conflicting in (stock_change(quantity=3), stock_change(product_id="P002")):
        assert_error(catalog.post(path, json=conflicting), 409, "IDEMPOTENCY_CONFLICT")
    assert_operation(catalog.get("/stock/operations/op-1"), change, "debited")
    assert_stock(catalog, 8)
    assert_stock(catalog, 5, "P002")


def test_restore_stock(catalog):
    change = stock_change()
    assert_operation(catalog.post("/stock/debit", json=change), change, "debited")
    assert_stock(catalog, 8)
    assert_operation(catalog.post("/stock/restore", json=change), change, "restored")
    assert_stock(catalog, 10)


def test_repeat_restore(catalog):
    change = stock_change()
    assert_operation(catalog.post("/stock/debit", json=change), change, "debited")
    assert_operation(catalog.post("/stock/restore", json=change), change, "restored")
    assert_operation(catalog.post("/stock/restore", json=change), change, "restored")
    assert_stock(catalog, 10)


def test_restore_unknown_operation(catalog):
    change = stock_change()
    assert_error(catalog.post("/stock/restore", json=change), 404, "OPERATION_NOT_FOUND")
    assert_error(catalog.get("/stock/operations/op-1"), 404, "OPERATION_NOT_FOUND")
    assert_stock(catalog, 10)


@pytest.mark.parametrize("operation_id", ["op-1", "batch/op-1"])
def test_get_operation_state(catalog, operation_id):
    path = "/stock/operations/" + quote(operation_id, safe="")
    change = stock_change(operation_id=operation_id)
    assert_error(catalog.get(path), 404, "OPERATION_NOT_FOUND")
    assert_operation(catalog.post("/stock/debit", json=change), change, "debited")
    assert_operation(catalog.get(path), change, "debited")
    assert_operation(catalog.post("/stock/restore", json=change), change, "restored")
    assert_operation(catalog.get(path), change, "restored")


def test_concurrent_debits(catalog):
    start = Barrier(2, timeout=5)

    def debit(change):
        start.wait()
        return catalog.post("/stock/debit", json=change)

    changes = [stock_change(operation_id=key, quantity=6) for key in ("op-1", "op-2")]
    with ThreadPoolExecutor(max_workers=2) as pool:
        responses = list(pool.map(debit, changes))

    assert sorted(response.status_code for response in responses) == [200, 409]
    for change, response in zip(changes, responses, strict=True):
        operation = catalog.get(f"/stock/operations/{change['operation_id']}")
        if response.status_code == 200:
            assert_operation(response, change, "debited")
            assert_operation(operation, change, "debited")
        else:
            assert_error(response, 409, "INSUFFICIENT_STOCK")
            assert_error(operation, 404, "OPERATION_NOT_FOUND")
    assert_stock(catalog, 4)


def test_cannot_debit_restored_operation(catalog):
    change = stock_change()
    assert_operation(catalog.post("/stock/debit", json=change), change, "debited")
    assert_operation(catalog.post("/stock/restore", json=change), change, "restored")
    assert_error(catalog.post("/stock/debit", json=change), 409, "OPERATION_RESTORED")
    assert_operation(catalog.get("/stock/operations/op-1"), change, "restored")
    assert_stock(catalog, 10)
