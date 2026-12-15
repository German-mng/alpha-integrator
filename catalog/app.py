from threading import Lock
from typing import Annotated, Literal

from fastapi import FastAPI, Request
from fastapi.exception_handlers import http_exception_handler
from fastapi.exceptions import RequestValidationError
from fastapi.responses import JSONResponse, Response
from pydantic import BaseModel, ConfigDict, Field, StringConstraints
from starlette.exceptions import HTTPException


Identifier = Annotated[str, StringConstraints(strict=True, pattern=r"\S")]


class Product(BaseModel):
    model_config = ConfigDict(frozen=True)

    id: str
    name: str
    stock: int


class ProductList(BaseModel):
    products: list[Product]


class StockChange(BaseModel):
    model_config = ConfigDict(extra="forbid", frozen=True)

    operation_id: Identifier
    product_id: Identifier
    quantity: Annotated[int, Field(strict=True, gt=0)]


class StockOperation(StockChange):
    state: Literal["debited", "restored"]


class CatalogError(Exception):
    def __init__(self, status_code: int, code: str, message: str) -> None:
        super().__init__(message)
        self.status_code = status_code
        self.code = code


app = FastAPI(title="Каталог")

_products = {
    "P001": Product(id="P001", name="Клавиатура", stock=10),
    "P002": Product(id="P002", name="Мышь", stock=5),
    "P003": Product(id="P003", name="Кабель", stock=0),
}
_operations: dict[str, StockOperation] = {}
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


@app.exception_handler(CatalogError)
async def handle_catalog_error(_request: Request, exc: CatalogError) -> JSONResponse:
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


def matching_operation(change: StockChange) -> StockOperation | None:
    # Вызывается под блокировкой вместе с проверкой и изменением остатка.
    operation = _operations.get(change.operation_id)
    if operation is not None and (
        operation.product_id != change.product_id or operation.quantity != change.quantity
    ):
        raise CatalogError(409, "IDEMPOTENCY_CONFLICT", "Параметры операции не совпадают.")
    return operation


@app.get("/products")
def list_products() -> ProductList:
    with _lock:
        return ProductList(products=list(_products.values()))


@app.get(
    "/products/{product_id}",
    responses={404: {"model": ErrorResponse}, 422: {"model": ErrorResponse}},
)
def get_product(product_id: Identifier) -> Product:
    with _lock:
        product = _products.get(product_id)
        if product is None:
            raise CatalogError(404, "PRODUCT_NOT_FOUND", "Товар не найден.")
        return product


@app.post(
    "/stock/debit",
    responses={404: {"model": ErrorResponse}, 409: {"model": ErrorResponse}, 422: {"model": ErrorResponse}},
)
def debit_stock(change: StockChange) -> StockOperation:
    with _lock:
        operation = matching_operation(change)
        if operation is not None:
            if operation.state == "restored":
                raise CatalogError(409, "OPERATION_RESTORED", "Остаток по операции уже восстановлен.")
            return operation

        product = _products.get(change.product_id)
        if product is None:
            raise CatalogError(404, "PRODUCT_NOT_FOUND", "Товар не найден.")
        if product.stock < change.quantity:
            raise CatalogError(409, "INSUFFICIENT_STOCK", "Недостаточно товара на складе.")

        operation = StockOperation(**change.model_dump(), state="debited")
        _products[product.id] = product.model_copy(update={"stock": product.stock - change.quantity})
        _operations[change.operation_id] = operation
        return operation


@app.post(
    "/stock/restore",
    responses={404: {"model": ErrorResponse}, 409: {"model": ErrorResponse}, 422: {"model": ErrorResponse}},
)
def restore_stock(change: StockChange) -> StockOperation:
    with _lock:
        operation = matching_operation(change)
        if operation is None:
            raise CatalogError(404, "OPERATION_NOT_FOUND", "Операция списания не найдена.")
        if operation.state == "restored":
            return operation

        product = _products[operation.product_id]
        restored = operation.model_copy(update={"state": "restored"})
        _products[product.id] = product.model_copy(update={"stock": product.stock + operation.quantity})
        _operations[operation.operation_id] = restored
        return restored


@app.get(
    "/stock/operations/{operation_id:path}",
    responses={404: {"model": ErrorResponse}, 422: {"model": ErrorResponse}},
)
def get_stock_operation(operation_id: Identifier) -> StockOperation:
    with _lock:
        operation = _operations.get(operation_id)
        if operation is None:
            raise CatalogError(404, "OPERATION_NOT_FOUND", "Операция списания не найдена.")
        return operation
