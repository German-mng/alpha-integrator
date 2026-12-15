from concurrent.futures import ThreadPoolExecutor
from threading import Barrier
from uuid import UUID, uuid4

import pytest


INITIAL_STOCK = {"P001": 10, "P002": 5, "P003": 0}
DEFAULT_ORDER = {"product_id": "P001", "quantity": 2}


def place(services, key, *, product_id="P001", quantity=2):
    return services.integrator.http.post(
        "/api/orders", headers={"Idempotency-Key": key},
        json={"product_id": product_id, "quantity": quantity},
    )


def assert_error(response, status, code, operation_id=None):
    assert response.status_code == status, response.text
    result = response.json()
    expected_keys = {"error", "request_id"}
    if operation_id is not None:
        expected_keys.add("operation_id")
        assert result["operation_id"] == operation_id
    assert result.keys() == expected_keys
    assert result["error"].keys() == {"code", "message"}
    assert result["error"]["code"] == code
    assert result["error"]["message"].strip()
    assert UUID(result["request_id"])
    if operation_id is not None:
        assert result["request_id"] != operation_id
    return result


def assert_order(response, key, *, status=201, quantity=2):
    assert response.status_code == status, response.text
    order = response.json()
    assert order == {
        "order_id": order["order_id"], "request_id": order["request_id"],
        "operation_id": key, "product_id": "P001", "quantity": quantity, "status": "created",
    }
    assert UUID(order["request_id"]) != UUID(key)
    assert UUID(order["order_id"])
    return order


def assert_state(services, *, p001=10, orders=()):
    catalog = services.catalog.http.get("/products")
    assert catalog.status_code == 200, catalog.text
    assert {
        item["id"]: item["stock"] for item in catalog.json()["products"]
    } == {**INITIAL_STOCK, "P001": p001}
    stored = services.orders.http.get("/orders")
    assert stored.status_code == 200, stored.text
    assert stored.json() == {"orders": [
        {key: value for key, value in order.items() if key != "request_id"}
        for order in orders
    ]}


def calls_for(services, request_id):
    return [
        record for record in services.log()
        if record["event"] == "upstream_call" and record["request_id"] == request_id
    ]


def paths(calls):
    return [(call["method"], call["path"]) for call in calls]


def parallel_orders(services, keys, quantity):
    start = Barrier(len(keys), timeout=5)

    def send(key):
        start.wait()
        return place(services, key, quantity=quantity)

    with ThreadPoolExecutor(max_workers=len(keys)) as executor:
        return list(executor.map(send, keys))


def test_t01_products(services):
    response = services.integrator.http.get("/api/products")
    assert response.status_code == 200
    assert response.json() == {"products": [
        {"id": "P001", "name": "Клавиатура", "stock": 10},
        {"id": "P002", "name": "Мышь", "stock": 5},
        {"id": "P003", "name": "Кабель", "stock": 0},
    ]}
    assert_state(services)
    statuses = [
        row for row in services.log()
        if row["event"] == "upstream_call" and row["path"] == "/products"
    ]
    assert len(statuses) == 1
    assert statuses[0]["status_code"] == 200
    assert UUID(statuses[0]["request_id"])
    assert statuses[0]["operation_id"] is None


def test_t02_create_order_and_log(services):
    key = str(uuid4())
    order = assert_order(place(services, key), key)
    assert_state(services, p001=8, orders=(order,))
    calls = calls_for(services, order["request_id"])
    assert paths(calls) == [
        ("GET", "/products/P001"), ("GET", f"/orders/by-operation/{key}"),
        ("POST", "/stock/debit"), ("POST", "/orders"),
    ]
    assert [call["service"] for call in calls] == ["catalog", "orders", "catalog", "orders"]
    assert [call["status_code"] for call in calls] == [200, 404, 200, 201]
    for call in calls:
        assert call["operation_id"] == key
        assert call["response"] is not None
        assert call["duration_ms"] >= 0
    assert [call["request"] for call in calls] == [
        None, None, {**DEFAULT_ORDER, "operation_id": key}, {**DEFAULT_ORDER, "operation_id": key},
    ]


def test_t03_debit_full_stock(services):
    key = str(uuid4())
    order = assert_order(place(services, key, quantity=10), key, quantity=10)
    assert_state(services, p001=0, orders=(order,))


@pytest.mark.parametrize(("product", "quantity"), [("P003", 1), ("P001", 11)])
def test_t04_insufficient_stock(services, product, quantity):
    key = str(uuid4())
    result = assert_error(
        place(services, key, product_id=product, quantity=quantity),
        409, "INSUFFICIENT_STOCK", key,
    )
    assert paths(calls_for(services, result["request_id"])) == [("GET", f"/products/{product}")]
    assert_state(services)


def test_t05_unknown_product(services):
    key = str(uuid4())
    error = assert_error(
        place(services, key, product_id="P999"), 404, "PRODUCT_NOT_FOUND", key,
    )
    assert paths(calls_for(services, error["request_id"])) == [("GET", "/products/P999")]
    assert_state(services)


def test_t06_invalid_requests(services):
    client = services.integrator.http
    headers = {"Idempotency-Key": str(uuid4())}
    invalid_bodies = [
        {**DEFAULT_ORDER, "quantity": value}
        for value in (0, -1, 1.5, 2.0, True, False, "2", None)
    ] + [
        {}, {"product_id": "P001"}, {"quantity": 2}, {**DEFAULT_ORDER, "product_id": 1},
        {**DEFAULT_ORDER, "product_id": "  "}, {**DEFAULT_ORDER, "extra": 1},
    ]
    responses = [client.post("/api/orders", headers=headers, json=body) for body in invalid_bodies]
    for content in (b"{", b'{"product_id":"\xff"}'):
        responses.append(client.post(
            "/api/orders", headers={**headers, "Content-Type": "application/json"}, content=content,
        ))
    for bad_header in ({}, {"Idempotency-Key": ""}, {"Idempotency-Key": "not-a-uuid"}):
        responses.append(client.post("/api/orders", headers=bad_header, json=DEFAULT_ORDER))
    ids = {assert_error(response, 422, "VALIDATION_ERROR")["request_id"] for response in responses}
    assert len(ids) == len(responses)
    records = services.log()
    assert not any(row["event"] == "upstream_call" for row in records)
    assert {
        row["request_id"] for row in records
        if row["event"] == "api_error" and row["error"] == "VALIDATION_ERROR"
    } == ids
    assert_state(services)


def test_t07_catalog_unavailable(services):
    services.catalog.stop()
    key = str(uuid4())
    error = assert_error(place(services, key), 503, "CATALOG_UNAVAILABLE", key)
    error_list = assert_error(services.integrator.http.get("/api/products"), 503, "CATALOG_UNAVAILABLE")
    assert error["request_id"] != error_list["request_id"]
    assert paths(calls_for(services, error["request_id"])) == [("GET", "/products/P001")]
    response = services.orders.http.get("/orders")
    assert response.status_code == 200
    assert response.json() == {"orders": []}


def test_t08_orders_unavailable(services, start_server):
    services.orders.stop()
    key = str(uuid4())
    error = assert_error(place(services, key), 503, "ORDERS_UNAVAILABLE", key)
    assert paths(calls_for(services, error["request_id"])) == [
        ("GET", "/products/P001"), ("GET", f"/orders/by-operation/{key}"),
    ]
    services.orders = start_server("orders.app:app", port=services.orders.port)
    assert_state(services)
    repeat = assert_error(place(services, key), 503, "ORDERS_UNAVAILABLE", key)
    assert calls_for(services, repeat["request_id"]) == []
    assert_state(services)


def test_t09_confirmed_refusal_restores_stock(start_stack):
    stack = start_stack(orders_fault="reject_order")
    key = str(uuid4())
    rejected = assert_error(place(stack, key), 503, "ORDER_REJECTED", key)
    assert_state(stack)
    calls = calls_for(stack, rejected["request_id"])
    assert paths(calls)[-3:] == [("POST", "/stock/debit"), ("POST", "/orders"), ("POST", "/stock/restore")]
    assert [call["status_code"] for call in calls[-3:]] == [200, 503, 200]
    assert calls[-1]["response"]["state"] == "restored"
    repeat = assert_error(place(stack, key), 503, "ORDER_REJECTED", key)
    assert repeat["request_id"] != rejected["request_id"]
    assert calls_for(stack, repeat["request_id"]) == []
    assert_state(stack)


def test_t10_competing_orders(start_stack):
    stack = start_stack(orders_fault="parallel_preflights")
    keys = [str(uuid4()), str(uuid4())]
    responses = parallel_orders(stack, keys, quantity=6)
    assert sorted(response.status_code for response in responses) == [201, 409]
    for key, response in zip(keys, responses, strict=True):
        if response.status_code == 201:
            order = assert_order(response, key, quantity=6)
        else:
            error = assert_error(response, 409, "INSUFFICIENT_STOCK", key)
            calls = calls_for(stack, error["request_id"])
            assert paths(calls)[-1] == ("POST", "/stock/debit")
            assert calls[-1]["status_code"] == 409
    assert_state(stack, p001=4, orders=(order,))


def test_t11_concurrent_replay_and_conflict(services):
    key = str(uuid4())
    created, cached = sorted(
        parallel_orders(services, [key, key], quantity=2),
        key=lambda response: response.status_code, reverse=True,
    )
    order = assert_order(created, key)
    repeated = assert_order(cached, key, status=200)
    assert repeated["order_id"] == order["order_id"]
    assert repeated["request_id"] != order["request_id"]
    assert calls_for(services, repeated["request_id"]) == []
    conflict = assert_error(place(services, key, quantity=3), 409, "IDEMPOTENCY_CONFLICT", key)
    assert calls_for(services, conflict["request_id"]) == []
    assert_state(services, p001=8, orders=(order,))


@pytest.mark.parametrize(("fault", "status", "code", "outcome"), [
    ("catalog_timeout", 503, "CATALOG_UNAVAILABLE", "transport"),
    ("catalog_non_json", 502, "UPSTREAM_INVALID_RESPONSE", "invalid"),
    ("catalog_invalid_stock", 502, "UPSTREAM_INVALID_RESPONSE", "invalid"),
    ("catalog_wrong_product", 502, "UPSTREAM_INVALID_RESPONSE", "invalid"),
])
def test_t12_invalid_catalog_read(start_stack, fault, status, code, outcome):
    stack = start_stack(catalog_fault=fault)
    key = str(uuid4())
    error = assert_error(place(stack, key), status, code, key)
    call, = calls_for(stack, error["request_id"])
    assert call["path"] == "/products/P001"
    assert call["outcome"] == outcome
    assert call["duration_ms"] > 0
    assert call["error"]
    if fault == "catalog_timeout":
        assert call["error"] == "ReadTimeout"
        assert call["response"] is None
    assert_state(stack)


@pytest.mark.parametrize("fault", ["lose_create_response", "wrong_order_response"])
def test_t13_confirm_order_after_lost_response(start_stack, fault):
    stack = start_stack(orders_fault=fault)
    key = str(uuid4())
    order = assert_order(place(stack, key), key)
    calls = calls_for(stack, order["request_id"])
    assert paths(calls)[-2:] == [("POST", "/orders"), ("GET", f"/orders/by-operation/{key}")]
    assert calls[-2]["outcome"] == ("transport" if fault == "lose_create_response" else "invalid")
    assert calls[-1]["status_code"] == 200
    repeat = assert_order(place(stack, key), key, status=200)
    assert repeat["order_id"] == order["order_id"]
    assert calls_for(stack, repeat["request_id"]) == []
    assert_state(stack, p001=8, orders=(order,))


def test_t14_retry_unknown_creation(start_stack):
    stack = start_stack(orders_fault="retry_create")
    key = str(uuid4())
    unknown = assert_error(place(stack, key), 202, "OUTCOME_UNKNOWN", key)
    assert paths(calls_for(stack, unknown["request_id"]))[-2:] == [
        ("POST", "/orders"), ("GET", f"/orders/by-operation/{key}"),
    ]
    assert_state(stack, p001=8)
    order = assert_order(place(stack, key), key)
    assert paths(calls_for(stack, order["request_id"])) == [
        ("GET", f"/orders/by-operation/{key}"), ("POST", "/orders"),
    ]
    assert_state(stack, p001=8, orders=(order,))


def test_t14_refused_retry_does_not_cancel_earlier_creation(start_stack):
    stack = start_stack(orders_fault="late_create")
    key = str(uuid4())
    unknown = assert_error(place(stack, key), 202, "OUTCOME_UNKNOWN", key)
    assert calls_for(stack, unknown["request_id"])[-2]["error"] == "ReadTimeout"
    assert calls_for(stack, unknown["request_id"])[-1]["status_code"] == 404
    assert_state(stack, p001=8)
    retry = assert_error(place(stack, key), 202, "OUTCOME_UNKNOWN", key)
    assert [call["status_code"] for call in calls_for(stack, retry["request_id"])] == [404, 503, 404]
    assert_state(stack, p001=8)
    assert stack.orders.http.post("/__test/release-create").json() == {"status": 201}
    order = assert_order(place(stack, key), key, status=200)
    assert paths(calls_for(stack, order["request_id"])) == [("GET", f"/orders/by-operation/{key}")]
    assert_state(stack, p001=8, orders=(order,))


def test_t15_retry_only_compensation(start_stack):
    stack = start_stack(catalog_fault="fail_restore", orders_fault="reject_order")
    key = str(uuid4())
    failed = assert_error(place(stack, key), 503, "COMPENSATION_FAILED", key)
    assert paths(calls_for(stack, failed["request_id"]))[-2:] == [
        ("POST", "/stock/restore"), ("GET", f"/stock/operations/{key}"),
    ]
    assert_state(stack, p001=8)
    conflict = assert_error(place(stack, key, quantity=3), 409, "IDEMPOTENCY_CONFLICT", key)
    assert calls_for(stack, conflict["request_id"]) == []
    repeat = assert_error(place(stack, key), 503, "ORDER_REJECTED", key)
    assert paths(calls_for(stack, repeat["request_id"])) == [("POST", "/stock/restore")]
    assert_state(stack)


def test_t15_restore_confirmed_by_lookup(start_stack):
    stack = start_stack(catalog_fault="lose_restore_response", orders_fault="reject_order")
    key = str(uuid4())
    failed = assert_error(place(stack, key), 503, "ORDER_REJECTED", key)
    calls = calls_for(stack, failed["request_id"])
    assert paths(calls)[-2:] == [("POST", "/stock/restore"), ("GET", f"/stock/operations/{key}")]
    assert calls[-1]["response"]["state"] == "restored"
    assert_state(stack)


@pytest.mark.parametrize("fault", ["lose_debit_response", "retry_debit"])
def test_t16_no_creation_until_debit_confirmed(start_stack, fault):
    stack = start_stack(catalog_fault=fault)
    key = str(uuid4())
    unknown = assert_error(place(stack, key), 202, "OUTCOME_UNKNOWN", key)
    assert paths(calls_for(stack, unknown["request_id"]))[-2:] == [
        ("POST", "/stock/debit"), ("GET", f"/stock/operations/{key}"),
    ]
    assert_state(stack, p001=8 if fault == "lose_debit_response" else 10)
    order = assert_order(place(stack, key), key)
    expected = [("GET", f"/stock/operations/{key}")]
    if fault == "retry_debit":
        expected.append(("POST", "/stock/debit"))
    assert paths(calls_for(stack, order["request_id"])) == [*expected, ("POST", "/orders")]
    assert_state(stack, p001=8, orders=(order,))
