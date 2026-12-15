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
def orders():
    command = [
        sys.executable, "-B", "-m", "uvicorn", "orders.app:app",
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
                    pytest.fail("Истекло время запуска сервиса заказов:\n" + "".join(startup_log))
                if line is None:
                    pytest.fail("Сервис заказов завершился при запуске:\n" + "".join(startup_log))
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


def order_request(operation_id="op-1", product_id="P001", quantity=2):
    return {"operation_id": operation_id, "product_id": product_id, "quantity": quantity}


def assert_error(response, status, code):
    assert response.status_code == status, response.text
    error = response.json()["error"]
    assert error["code"] == code
    assert isinstance(error["message"], str) and error["message"].strip()


def assert_created(response, request_body):
    assert response.status_code == 201, response.text
    order = response.json()
    assert isinstance(order["order_id"], str) and order["order_id"].strip()
    assert order == {**request_body, "order_id": order["order_id"], "status": "created"}
    return order


def assert_orders(orders, *expected):
    response = orders.get("/orders")
    assert response.status_code == 200, response.text
    assert response.json() == {"orders": list(expected)}


def test_empty_order_list(orders):
    assert_orders(orders)


def test_create_order(orders):
    # The orders service can create a record without the catalog running.
    request_body = order_request(product_id="P999")
    order = assert_created(orders.post("/orders", json=request_body), request_body)
    assert_orders(orders, order)


@pytest.mark.parametrize("operation_id", ["op-1", "batch/op-1"])
def test_find_created_order(orders, operation_id):
    request_body = order_request(operation_id=operation_id)
    order = assert_created(orders.post("/orders", json=request_body), request_body)
    path_key = quote(operation_id, safe="")
    response = orders.get(f"/orders/by-operation/{path_key}")
    assert response.status_code == 200, response.text
    assert response.json() == order


def test_order_not_found(orders):
    assert_error(orders.get("/orders/by-operation/unknown"), 404, "ORDER_NOT_FOUND")
    assert_orders(orders)


def test_repeat_identical_request(orders):
    request_body = order_request()
    first = assert_created(orders.post("/orders", json=request_body), request_body)
    repeat = orders.post("/orders", json=request_body)
    assert repeat.status_code == 200, repeat.text
    assert repeat.json() == first
    assert_orders(orders, first)


@pytest.mark.parametrize("changes", [{"quantity": 3}, {"product_id": "P002"}], ids=["quantity", "product"])
def test_reject_conflicting_request(orders, changes):
    request_body = order_request()
    first = assert_created(orders.post("/orders", json=request_body), request_body)
    conflict = orders.post("/orders", json={**request_body, **changes})
    assert_error(conflict, 409, "IDEMPOTENCY_CONFLICT")
    assert_orders(orders, first)


def test_distinct_operation_keys_create_distinct_orders(orders):
    first_request = order_request(operation_id="op-1")
    second_request = order_request(operation_id="op-2")
    first = assert_created(orders.post("/orders", json=first_request), first_request)
    second = assert_created(orders.post("/orders", json=second_request), second_request)
    assert first["order_id"] != second["order_id"]
    assert_orders(orders, first, second)


def test_reject_invalid_quantities(orders):
    for quantity in (0, -1, 1.5, 2.0, True, False, "2", None):
        response = orders.post("/orders", json=order_request(quantity=quantity))
        assert_error(response, 422, "VALIDATION_ERROR")
    assert_orders(orders)


def test_reject_invalid_required_fields(orders):
    request_body = order_request()
    for field in request_body:
        missing = {key: value for key, value in request_body.items() if key != field}
        assert_error(orders.post("/orders", json=missing), 422, "VALIDATION_ERROR")
    for field in ("operation_id", "product_id"):
        for value in ("", " \t", 1, True, None):
            invalid = {**request_body, field: value}
            assert_error(orders.post("/orders", json=invalid), 422, "VALIDATION_ERROR")
    extra = {**request_body, "status": "created"}
    assert_error(orders.post("/orders", json=extra), 422, "VALIDATION_ERROR")
    assert_error(orders.get("/orders/by-operation/%20"), 422, "VALIDATION_ERROR")
    assert_orders(orders)


def test_reject_malformed_json(orders):
    response = orders.post("/orders", content="{", headers={"Content-Type": "application/json"})
    assert_error(response, 422, "VALIDATION_ERROR")
    response = orders.post(
        "/orders", content=b'{"product_id":"\xff"}', headers={"Content-Type": "application/json"},
    )
    assert_error(response, 422, "VALIDATION_ERROR")
    assert_orders(orders)


def post_concurrently(orders, *request_bodies):
    start = Barrier(len(request_bodies), timeout=5)

    def post(request_body):
        start.wait()
        return orders.post("/orders", json=request_body)

    with ThreadPoolExecutor(max_workers=len(request_bodies)) as pool:
        return list(pool.map(post, request_bodies))


def test_concurrent_identical_requests(orders):
    request_body = order_request()
    responses = post_concurrently(orders, request_body, request_body)
    repeat, created = sorted(responses, key=lambda response: response.status_code)
    order = assert_created(created, request_body)
    assert repeat.status_code == 200, repeat.text
    assert repeat.json() == order
    assert_orders(orders, order)


def test_concurrent_conflicting_requests(orders):
    requests = [order_request(quantity=2), order_request(quantity=3)]
    responses = post_concurrently(orders, *requests)
    assert sorted(response.status_code for response in responses) == [201, 409]
    for request_body, response in zip(requests, responses, strict=True):
        if response.status_code == 201:
            order = assert_created(response, request_body)
            assert_orders(orders, order)
        else:
            assert_error(response, 409, "IDEMPOTENCY_CONFLICT")
