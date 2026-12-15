from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timedelta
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


def events_for(services, request_id):
    return [record for record in services.log() if record["request_id"] == request_id]


def assert_logged_result(events, status, operation_id=None, code=None):
    assert [row["event"] for row in events].count("request_started") == 1
    assert [row["event"] for row in events].count("request_finished") == 1
    started, *middle, finished = events
    assert started["event"] == "request_started"
    assert started["operation_id"] is None
    assert {row["operation_id"] for row in events[1:]} == {operation_id}
    assert finished["event"] == "request_finished"
    assert finished["status_code"] == status
    assert finished["duration_ms"] >= 0
    assert (started["method"], started["path"]) == (finished["method"], finished["path"])
    errors = [row for row in middle if row["event"] == "api_error"]
    if code is None:
        assert errors == []
    else:
        error, = errors
        assert (error["status_code"], error["error"]) == (status, code)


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
    for request_id in ids:
        assert_logged_result(events_for(services, request_id), 422, code="VALIDATION_ERROR")
    assert_state(services)


def test_t07_catalog_unavailable(services):
    services.catalog.stop()
    key = str(uuid4())
    error = assert_error(place(services, key), 503, "CATALOG_UNAVAILABLE", key)
    error_list = assert_error(services.integrator.http.get("/api/products"), 503, "CATALOG_UNAVAILABLE")
    assert error["request_id"] != error_list["request_id"]
    call, = calls_for(services, error["request_id"])
    assert paths([call]) == [("GET", "/products/P001")]
    assert call["operation_id"] == key
    assert call["status_code"] is None
    assert call["request"] is None
    assert call["response"] is None
    assert call["outcome"] == "not_sent"
    assert call["error"] in {"ConnectError", "ConnectTimeout"}
    assert call["duration_ms"] >= 0
    assert_logged_result(events_for(services, error["request_id"]), 503, key, "CATALOG_UNAVAILABLE")
    assert_logged_result(events_for(services, error_list["request_id"]), 503, code="CATALOG_UNAVAILABLE")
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
    ("catalog_invalid_encoding", 502, "UPSTREAM_INVALID_RESPONSE", "invalid"),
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
        assert call["status_code"] is None
    elif fault == "catalog_non_json":
        assert call["error"] == "INVALID_JSON"
        assert call["response"] == "not JSON"
        assert call["status_code"] == 200
    elif fault == "catalog_invalid_encoding":
        assert call["error"] == "INVALID_CONTENT_ENCODING"
        assert call["response"] is None
    assert_logged_result(events_for(stack, error["request_id"]), status, key, code)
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


@pytest.mark.parametrize(("fault", "log_error"), [
    ("order_rejection_invalid_json", "INVALID_JSON"),
    ("order_rejection_invalid_media", "INVALID_CONTENT_TYPE"),
])
def test_t14_malformed_rejection_does_not_restore_committed_order(start_stack, fault, log_error):
    stack = start_stack(orders_fault=fault)
    key = str(uuid4())
    unknown = assert_error(place(stack, key), 202, "OUTCOME_UNKNOWN", key)
    calls = calls_for(stack, unknown["request_id"])
    assert paths(calls)[-2:] == [("POST", "/orders"), ("GET", f"/orders/by-operation/{key}")]
    assert calls[-2]["outcome"] == "invalid"
    assert calls[-2]["error"] == log_error
    stored, = stack.orders.http.get("/orders").json()["orders"]
    assert stored["operation_id"] == key
    assert_state(stack, p001=8, orders=(stored,))

    recovered = assert_order(place(stack, key), key, status=200)
    assert recovered["order_id"] == stored["order_id"]
    assert paths(calls_for(stack, recovered["request_id"])) == [("GET", f"/orders/by-operation/{key}")]
    assert_state(stack, p001=8, orders=(recovered,))


def test_t14_retry_unknown_creation(start_stack):
    stack = start_stack(orders_fault="retry_create")
    key = str(uuid4())
    unknown = assert_error(place(stack, key), 202, "OUTCOME_UNKNOWN", key)
    assert paths(calls_for(stack, unknown["request_id"]))[-2:] == [
        ("POST", "/orders"), ("GET", f"/orders/by-operation/{key}"),
    ]
    before_retry = events_for(stack, unknown["request_id"])
    assert_logged_result(before_retry, 202, key, "OUTCOME_UNKNOWN")
    assert any(row["event"] == "check_pending_order" for row in before_retry)
    assert_state(stack, p001=8)
    order = assert_order(place(stack, key), key)
    assert order["request_id"] != unknown["request_id"]
    assert paths(calls_for(stack, order["request_id"])) == [
        ("GET", f"/orders/by-operation/{key}"), ("POST", "/orders"),
    ]
    retried = events_for(stack, order["request_id"])
    assert_logged_result(retried, 201, key)
    retry_attempt, = [row for row in retried if row["event"] == "order_creation_attempt"]
    assert retry_attempt["retry"] is True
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
    compensation = events_for(stack, failed["request_id"])
    assert_logged_result(compensation, 503, key, "COMPENSATION_FAILED")
    assert [row["event"] for row in compensation if "compensation" in row["event"]] == [
        "compensation_attempt", "check_compensation",
    ]
    assert any(
        row["event"] == "operation_transition" and row["phase"] == "COMPENSATING"
        for row in compensation
    )
    retried = events_for(stack, repeat["request_id"])
    assert_logged_result(retried, 503, key, "ORDER_REJECTED")
    assert [row["event"] for row in retried if "compensation" in row["event"]] == ["compensation_attempt"]
    restore, = calls_for(stack, repeat["request_id"])
    assert paths([restore]) == [("POST", "/stock/restore")]
    assert restore["request"] == {**DEFAULT_ORDER, "operation_id": key}
    assert restore["response"] == {**restore["request"], "state": "restored"}
    assert restore["status_code"] == 200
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


def test_t17_http_log_fields_and_correlation(services):
    assert services.log_path.is_file()
    client = services.integrator.http
    listing = client.get("/api/products", headers={"Authorization": "Bearer synthetic-test-value"})
    assert listing.status_code == 200
    key = str(uuid4())
    order = assert_order(place(services, key), key)
    replay = assert_order(place(services, key), key, status=200)
    assert replay["request_id"] != order["request_id"]

    records = services.log()
    calls = [row for row in records if row["event"] == "upstream_call"]
    assert paths(calls) == [
        ("GET", "/products"), ("GET", "/products/P001"), ("GET", f"/orders/by-operation/{key}"),
        ("POST", "/stock/debit"), ("POST", "/orders"),
    ]
    required = {
        "timestamp", "event", "request_id", "operation_id", "service", "method",
        "path", "request", "response", "status_code", "duration_ms", "outcome", "error",
    }
    for call in calls:
        assert required <= call.keys()
        assert UUID(call["request_id"])
        assert datetime.fromisoformat(call["timestamp"]).utcoffset() == timedelta(0)
        assert call["duration_ms"] >= 0
        assert call["error"] is None

    listing_call, product_call, preflight, debit, creation = calls
    assert listing_call["request"] is None
    assert listing_call["response"] == listing.json()
    assert listing_call["status_code"] == 200
    assert_logged_result(events_for(services, listing_call["request_id"]), 200)
    assert product_call["response"] == {"id": "P001", "name": "Клавиатура", "stock": 10}
    assert preflight["status_code"] == 404
    assert preflight["outcome"] == "not_found"
    data = {**DEFAULT_ORDER, "operation_id": key}
    assert debit["request"] == creation["request"] == data
    assert debit["response"] == {**data, "state": "debited"}
    assert creation["response"] == {k: v for k, v in order.items() if k != "request_id"}
    assert [call["status_code"] for call in calls] == [200, 200, 404, 200, 201]

    created_events = events_for(services, order["request_id"])
    assert_logged_result(created_events, 201, key)
    assert [row["phase"] for row in created_events if row["event"] == "operation_transition"] == [
        "DEBIT_PENDING", "DEBITED", "ORDER_PENDING", "SUCCEEDED",
    ]
    replay_events = events_for(services, replay["request_id"])
    assert_logged_result(replay_events, 200, key)
    repeat, = [row for row in replay_events if row["event"] == "operation_requested"]
    assert repeat["phase"] == "SUCCEEDED"
    assert repeat["request"] == data

    raw = services.log_path.read_bytes()
    assert "Клавиатура".encode() in raw
    assert b"synthetic-test-value" not in raw
    assert len(raw.split(b"\n")) == len(records) + 1
    assert raw.endswith(b"\n")


@pytest.mark.parametrize(("fault", "expected"), [
    ("catalog_invalid_text", "Ошибка каталога\r\n�\x01"),
    ("catalog_nonfinite_json", '{"stock":[NaN,Infinity,-Infinity]}'),
])
def test_t17_log_handles_unsafe_upstream_text(start_stack, fault, expected):
    stack = start_stack(catalog_fault=fault)
    error = assert_error(stack.integrator.http.get("/api/products"), 502, "UPSTREAM_INVALID_RESPONSE")
    call, = calls_for(stack, error["request_id"])
    assert (call["outcome"], call["error"], call["status_code"]) == ("invalid", "INVALID_JSON", 200)
    if fault == "catalog_invalid_text":
        assert call["response"].startswith(expected)
        assert call["response"].endswith("…")
        assert len(call["response"]) < 4200
        assert expected not in stack.log_path.read_text(encoding="utf-8")
    else:
        assert call["response"] == expected
    assert expected not in error["error"]["message"]
    assert_logged_result(events_for(stack, error["request_id"]), 502, code="UPSTREAM_INVALID_RESPONSE")


def test_t17_internal_openapi_documents_error_envelopes(services):
    for server, routes in (
        (services.catalog, {
            ("/products/{product_id}", "get"): {404, 422},
            ("/stock/debit", "post"): {404, 409, 422},
            ("/stock/restore", "post"): {404, 409, 422},
            ("/stock/operations/{operation_id}", "get"): {404, 422},
        }),
        (services.orders, {
            ("/orders", "post"): {200, 409, 422},
            ("/orders/by-operation/{operation_id}", "get"): {404, 422},
        }),
    ):
        spec = server.http.get("/openapi.json").json()
        for (path, method), statuses in routes.items():
            responses = spec["paths"][path][method]["responses"]
            for status in statuses:
                schema = responses[str(status)]["content"]["application/json"]["schema"]
                model = "Order" if status == 200 else "ErrorResponse"
                assert schema["$ref"] == f"#/components/schemas/{model}"
        models = spec["components"]["schemas"]
        assert models["ErrorResponse"]["required"] == ["error"]
        assert models["ErrorResponse"]["properties"]["error"]["$ref"] == "#/components/schemas/ErrorDetails"
        assert set(models["ErrorDetails"]["required"]) == {"code", "message"}


def test_t17_openapi_matches_live_responses(start_stack):
    stack = start_stack(orders_fault="retry_create")
    client = stack.integrator.http
    schema = client.get("/openapi.json").json()
    assert client.get("/docs").status_code == 200
    products = schema["paths"]["/api/products"]["get"]
    orders = schema["paths"]["/api/orders"]["post"]
    assert set(products["responses"]) == {"200", "502", "503"}
    assert set(orders["responses"]) == {"200", "201", "202", "404", "409", "422", "502", "503"}
    for operation in (products, orders):
        for response in operation["responses"].values():
            assert any("а" <= char.lower() <= "я" for char in response["description"])
    contract = orders["requestBody"]["content"]["application/json"]
    assert contract["examples"]["keyboard"]["value"] == DEFAULT_ORDER
    header, = orders["parameters"]
    assert (header["in"], header["name"], header["required"], header["schema"]["format"]) == (
        "header", "Idempotency-Key", True, "uuid",
    )

    components = schema["components"]["schemas"]
    error_schema = components["ApiErrorResult"]
    assert set(error_schema["required"]) == {"error", "request_id"}
    assert error_schema["properties"]["operation_id"]["type"] == "string"
    assert error_schema["properties"]["error"]["$ref"] == "#/components/schemas/ErrorDetails"

    def check_shape(operation, response, status, component):
        assert response.status_code == status, response.text
        documented = operation["responses"][str(status)]["content"]["application/json"]["schema"]
        assert documented["$ref"] == f"#/components/schemas/{component}"
        body = response.json()
        structure = components[component]
        assert set(structure["required"]) <= body.keys() <= structure["properties"].keys()
        if component == "ApiErrorResult":
            assert body["error"].keys() == components["ErrorDetails"]["properties"].keys()

    key = str(uuid4())
    check_shape(products, client.get("/api/products"), 200, "Products")
    check_shape(orders, place(stack, key), 202, "ApiErrorResult")
    check_shape(orders, place(stack, key), 201, "OrderResult")
    check_shape(orders, place(stack, key), 200, "OrderResult")
    check_shape(orders, place(stack, str(uuid4()), product_id="P999"), 404, "ApiErrorResult")
    check_shape(orders, place(stack, key, quantity=3), 409, "ApiErrorResult")
    check_shape(orders, client.post("/api/orders", json=DEFAULT_ORDER), 422, "ApiErrorResult")
    stack.catalog.stop()
    check_shape(products, client.get("/api/products"), 503, "ApiErrorResult")
    check_shape(orders, place(stack, str(uuid4())), 503, "ApiErrorResult")

    invalid = start_stack(catalog_fault="catalog_non_json_all_reads")
    check_shape(products, invalid.integrator.http.get("/api/products"), 502, "ApiErrorResult")
    check_shape(orders, place(invalid, str(uuid4())), 502, "ApiErrorResult")
