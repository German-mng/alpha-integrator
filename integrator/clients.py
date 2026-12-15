import json
import logging
import os
from asyncio import CancelledError
from dataclasses import dataclass
from datetime import datetime, timezone
from math import isfinite
from time import perf_counter
from typing import Annotated, Literal, TypeVar
from urllib.parse import quote

import httpx
from pydantic import BaseModel, ConfigDict, Field, StringConstraints, ValidationError


logger = logging.getLogger(__name__)
Identifier = Annotated[str, StringConstraints(strict=True, pattern=r"\S")]
Quantity = Annotated[int, Field(strict=True, gt=0)]
MAX_LOG_RESPONSE_BYTES = 4096


class OrderBody(BaseModel):
    model_config = ConfigDict(frozen=True, extra="forbid")

    product_id: Identifier
    quantity: Quantity


class OperationBody(OrderBody):
    operation_id: Identifier


class Order(OperationBody):
    order_id: Identifier
    status: Literal["created"]


class StockOperation(OperationBody):
    state: Literal["debited", "restored"]


class Product(BaseModel):
    model_config = ConfigDict(extra="forbid")

    id: Identifier
    name: Identifier
    stock: Annotated[int, Field(strict=True, ge=0)]


class Products(BaseModel):
    model_config = ConfigDict(extra="forbid")

    products: list[Product]


class ErrorDetails(BaseModel):
    code: Identifier
    message: Identifier


class ErrorResponse(BaseModel):
    error: ErrorDetails


@dataclass(frozen=True)
class Settings:
    catalog_url: str
    orders_url: str
    timeout: float

    @classmethod
    def from_env(cls) -> "Settings":
        try:
            timeout = float(os.getenv("HTTP_TIMEOUT_SECONDS", "2"))
            if not isfinite(timeout) or timeout <= 0:
                raise ValueError
        except ValueError:
            raise ValueError(
                "HTTP_TIMEOUT_SECONDS должен быть конечным положительным числом."
            ) from None
        return cls(
            service_url("CATALOG_URL", "http://127.0.0.1:8001"),
            service_url("ORDERS_URL", "http://127.0.0.1:8002"),
            timeout,
        )


def service_url(name: str, default: str) -> str:
    value = os.getenv(name, default)
    try:
        url = httpx.URL(value)
        if (
            url.scheme in {"http", "https"} and url.host
            and 0 < (url.port if url.port is not None else 80) <= 65535
            and not url.userinfo and "@" not in url.netloc.decode("ascii")
            and "?" not in value and "#" not in value
            and not any(char.isspace() for char in value)
        ):
            return str(url)
    except (httpx.InvalidURL, UnicodeError, ValueError):
        pass
    raise ValueError(f"{name} должен содержать абсолютный HTTP(S)-адрес сервиса.")


@dataclass(frozen=True)
class CallContext:
    request_id: str
    operation_id: str | None = None

    def log(self, target: logging.Logger, event: str, *, level: int = logging.INFO, **fields):
        target.log(level, event, extra={
            "timestamp": datetime.now(timezone.utc).isoformat(),
            "request_id": self.request_id,
            "operation_id": self.operation_id,
            "event": event,
            **fields,
        })


class UpstreamError(Exception):
    def __init__(
        self,
        kind: Literal["not_sent", "transport", "invalid", "rejected"],
        code: str | None = None,
    ):
        super().__init__(code or kind)
        self.kind = kind
        self.code = code


Model = TypeVar("Model", bound=BaseModel)


class ServiceClient:
    def __init__(self, http: httpx.AsyncClient, service: Literal["catalog", "orders"]):
        self.http = http
        self.service = service

    async def request(
        self,
        context: CallContext,
        method: Literal["GET", "POST"],
        path: str,
        model: type[Model],
        *,
        body: OperationBody | None = None,
        success: tuple[int, ...] = (200,),
        known_errors: tuple[tuple[int, str], ...] = (),
        missing: str | None = None,
        expected: dict | None = None,
    ) -> tuple[int, Model | None]:
        data = body.model_dump() if body is not None else None
        start = perf_counter()
        status = None
        duration_ms = None
        logged_response = None
        outcome = "ok"
        error = None
        try:
            response = await self.http.request(method, path, json=data)
            status = response.status_code
            duration_ms = (perf_counter() - start) * 1000
            raw = response.content
            logged_response = raw[:MAX_LOG_RESPONSE_BYTES].decode("utf-8", errors="replace")
            if len(raw) > MAX_LOG_RESPONSE_BYTES:
                logged_response += "…"
            try:
                payload = json.loads(raw.decode("utf-8"))
                # Validate the full response before it can confirm an upstream mutation.
                json.dumps(payload, allow_nan=False, ensure_ascii=False).encode("utf-8")
            except (ValueError, RecursionError):
                raise UpstreamError("invalid", "INVALID_JSON") from None

            content_type = response.headers.get("content-type", "").partition(";")[0].strip().lower()
            if content_type != "application/json":
                raise UpstreamError("invalid", "INVALID_CONTENT_TYPE")
            if len(raw) <= MAX_LOG_RESPONSE_BYTES:
                logged_response = payload

            try:
                if status in success:
                    value = model.model_validate(payload)
                    if expected and any(getattr(value, key) != item for key, item in expected.items()):
                        raise UpstreamError("invalid", "RESPONSE_MISMATCH")
                    return status, value
                if status == 404 and missing is not None:
                    if ErrorResponse.model_validate(payload).error.code == missing:
                        outcome = "not_found"
                        return status, None
                if any(status == error_status for error_status, _ in known_errors):
                    code = ErrorResponse.model_validate(payload).error.code
                    if (status, code) in known_errors:
                        raise UpstreamError("rejected", code)
            except ValidationError:
                raise UpstreamError("invalid", "INVALID_SCHEMA") from None
            raise UpstreamError("invalid", "UNEXPECTED_RESPONSE")
        except CancelledError:
            outcome = "cancelled"
            error = "CancelledError"
            raise
        except (httpx.ConnectError, httpx.ConnectTimeout, httpx.PoolTimeout) as exc:
            outcome = "not_sent"
            error = type(exc).__name__
            raise UpstreamError("not_sent", error) from exc
        except httpx.DecodingError as exc:
            outcome = "invalid"
            error = "INVALID_CONTENT_ENCODING"
            raise UpstreamError(outcome, error) from exc
        except httpx.RequestError as exc:
            outcome = "transport"
            error = type(exc).__name__
            raise UpstreamError("transport", error) from exc
        except UpstreamError as exc:
            outcome = exc.kind
            error = exc.code
            raise
        finally:
            if duration_ms is None:
                duration_ms = (perf_counter() - start) * 1000
            context.log(
                logger, "upstream_call",
                service=self.service, method=method, path=path, request=data,
                response=logged_response, status_code=status,
                duration_ms=round(duration_ms, 3),
                outcome=outcome, error=error,
            )


class CatalogClient(ServiceClient):
    def __init__(self, http: httpx.AsyncClient):
        super().__init__(http, "catalog")

    async def products(self, context: CallContext) -> Products:
        _, result = await self.request(context, "GET", "/products", Products)
        assert result is not None
        return result

    async def product(self, context: CallContext, product_id: str) -> Product | None:
        # The catalog route accepts a single path segment.
        if "/" in product_id or product_id in {".", ".."}:
            return None
        _, result = await self.request(
            context, "GET", f"/products/{quote(product_id, safe='')}", Product,
            missing="PRODUCT_NOT_FOUND", expected={"id": product_id},
        )
        return result

    async def debit(self, context: CallContext, body: OperationBody) -> None:
        await self.request(
            context, "POST", "/stock/debit", StockOperation, body=body,
            expected={**body.model_dump(), "state": "debited"},
            known_errors=(
                (404, "PRODUCT_NOT_FOUND"), (409, "INSUFFICIENT_STOCK"),
                (409, "IDEMPOTENCY_CONFLICT"), (409, "OPERATION_RESTORED"),
                (422, "VALIDATION_ERROR"),
            ),
        )

    async def restore(self, context: CallContext, body: OperationBody) -> None:
        await self.request(
            context, "POST", "/stock/restore", StockOperation, body=body,
            expected={**body.model_dump(), "state": "restored"},
            known_errors=(
                (404, "OPERATION_NOT_FOUND"), (409, "IDEMPOTENCY_CONFLICT"),
                (422, "VALIDATION_ERROR"),
            ),
        )

    async def stock_operation(
        self, context: CallContext, body: OperationBody
    ) -> StockOperation | None:
        _, result = await self.request(
            context, "GET", f"/stock/operations/{body.operation_id}", StockOperation,
            expected=body.model_dump(), missing="OPERATION_NOT_FOUND",
        )
        return result


class OrdersClient(ServiceClient):
    def __init__(self, http: httpx.AsyncClient):
        super().__init__(http, "orders")

    async def find(self, context: CallContext, body: OperationBody) -> Order | None:
        _, result = await self.request(
            context, "GET", f"/orders/by-operation/{body.operation_id}", Order,
            expected={"operation_id": body.operation_id}, missing="ORDER_NOT_FOUND",
        )
        return result

    async def create(self, context: CallContext, body: OperationBody) -> tuple[int, Order]:
        status, result = await self.request(
            context, "POST", "/orders", Order, body=body, success=(200, 201),
            expected=body.model_dump(),
            known_errors=(
                (409, "IDEMPOTENCY_CONFLICT"), (422, "VALIDATION_ERROR"),
                (400, "ORDER_REJECTED"), (409, "ORDER_REJECTED"),
                (422, "ORDER_REJECTED"), (503, "ORDER_REJECTED"),
            ),
        )
        assert result is not None
        return status, result
