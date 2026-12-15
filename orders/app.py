from threading import Lock
from typing import Annotated, Literal
from uuid import uuid4

from fastapi import FastAPI, Request, Response
from fastapi.exception_handlers import http_exception_handler
from fastapi.exceptions import RequestValidationError
from fastapi.responses import JSONResponse
from pydantic import BaseModel, ConfigDict, Field, StringConstraints
from starlette.exceptions import HTTPException


Identifier = Annotated[str, StringConstraints(strict=True, pattern=r"\S")]


class OrderRequest(BaseModel):
    model_config = ConfigDict(extra="forbid", frozen=True)

    operation_id: Identifier
    product_id: Identifier
    quantity: Annotated[int, Field(strict=True, gt=0)]


class Order(OrderRequest):
    order_id: str
    status: Literal["created"] = "created"


class OrderList(BaseModel):
    orders: list[Order]


class OrderError(Exception):
    def __init__(self, status_code: int, code: str, message: str) -> None:
        super().__init__(message)
        self.status_code = status_code
        self.code = code


app = FastAPI(title="Заказы")

_orders: dict[str, Order] = {}
_lock = Lock()


class ErrorDetails(BaseModel):
    code: str
    message: str


class ErrorResponse(BaseModel):
    error: ErrorDetails


def error_response(status_code: int, code: str, message: str) -> JSONResponse:
    return JSONResponse(
        status_code=status_code,
        content={"error": {"code": code, "message": message}},
    )


@app.exception_handler(OrderError)
async def handle_order_error(_request: Request, exc: OrderError) -> JSONResponse:
    return error_response(exc.status_code, exc.code, str(exc))


@app.exception_handler(RequestValidationError)
async def handle_validation_error(
    _request: Request, _exc: RequestValidationError
) -> JSONResponse:
    return error_response(422, "VALIDATION_ERROR", "Проверьте параметры запроса.")


@app.exception_handler(HTTPException)
async def handle_http_error(request: Request, exc: HTTPException) -> Response:
    if exc.status_code == 400 and request.method == "POST":
        return error_response(422, "VALIDATION_ERROR", "Проверьте параметры запроса.")
    return await http_exception_handler(request, exc)


@app.post(
    "/orders", status_code=201,
    responses={200: {"model": Order}, 409: {"model": ErrorResponse}, 422: {"model": ErrorResponse}},
)
def create_order(order_request: OrderRequest, response: Response) -> Order:
    with _lock:
        order = _orders.get(order_request.operation_id)
        if order is not None:
            if (
                order.product_id != order_request.product_id
                or order.quantity != order_request.quantity
            ):
                raise OrderError(409, "IDEMPOTENCY_CONFLICT", "Параметры операции не совпадают.")
            response.status_code = 200
            return order

        order = Order(**order_request.model_dump(), order_id=str(uuid4()))
        _orders[order.operation_id] = order
        return order


@app.get(
    "/orders/by-operation/{operation_id:path}",
    responses={404: {"model": ErrorResponse}, 422: {"model": ErrorResponse}},
)
def get_order(operation_id: Identifier) -> Order:
    with _lock:
        order = _orders.get(operation_id)
        if order is None:
            raise OrderError(404, "ORDER_NOT_FOUND", "Заказ не найден.")
        return order


@app.get("/orders")
def list_orders() -> OrderList:
    with _lock:
        return OrderList(orders=list(_orders.values()))
