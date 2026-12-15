import logging
from contextlib import asynccontextmanager
from pathlib import Path
from time import perf_counter
from typing import Annotated
from uuid import UUID, uuid4

import httpx
from fastapi import Body, FastAPI, Header, Request, Response
from fastapi.exceptions import RequestValidationError
from fastapi.responses import FileResponse, JSONResponse
from fastapi.staticfiles import StaticFiles
from starlette.exceptions import HTTPException
from typing_extensions import NotRequired, TypedDict

from .clients import (
    CallContext,
    CatalogClient,
    ErrorDetails,
    OperationBody,
    Order,
    OrderBody,
    OrdersClient,
    Products,
    Settings,
    UpstreamError,
)
from .logging_config import integration_logging
from .workflow import ApiError, ErrorCode, OrderWorkflow, read_error


logger = logging.getLogger(__name__)


@asynccontextmanager
async def lifespan(app: FastAPI):
    settings = Settings.from_env()
    with integration_logging():
        async with (
            httpx.AsyncClient(
                base_url=settings.catalog_url, timeout=settings.timeout, trust_env=False
            ) as catalog_http,
            httpx.AsyncClient(
                base_url=settings.orders_url, timeout=settings.timeout, trust_env=False
            ) as orders_http,
        ):
            app.state.workflow = OrderWorkflow(CatalogClient(catalog_http), OrdersClient(orders_http))
            yield


app = FastAPI(title="Интегратор каталога и заказов", lifespan=lifespan)


STATIC_DIR = Path(__file__).resolve().parent / "static"
app.mount("/static", StaticFiles(directory=STATIC_DIR), name="static")


@app.get("/", include_in_schema=False)
async def order_page() -> FileResponse:
    return FileResponse(STATIC_DIR / "index.html", media_type="text/html")


class OrderResult(Order):
    request_id: str


class ApiErrorResult(TypedDict):
    error: ErrorDetails
    request_id: str
    operation_id: NotRequired[str]


def error_doc(description: str) -> dict:
    return {"model": ApiErrorResult, "description": description}


@app.middleware("http")
async def identify_request(request: Request, call_next):
    started_at = perf_counter()
    request.state.context = CallContext(str(uuid4()))
    request.state.context.log(
        logger, "request_started", method=request.method, path=request.url.path,
    )
    response = await call_next(request)
    request.state.context.log(
        logger, "request_finished", method=request.method, path=request.url.path,
        status_code=response.status_code,
        duration_ms=round((perf_counter() - started_at) * 1000, 3),
    )
    return response


def error_response(
    request: Request, status: int, code: str, message: str, headers=None
) -> JSONResponse:
    context: CallContext = request.state.context
    context.log(logger, "api_error", error=code, status_code=status)
    content = {"error": {"code": code, "message": message}, "request_id": context.request_id}
    if context.operation_id is not None:
        content["operation_id"] = context.operation_id
    return JSONResponse(status_code=status, content=content, headers=headers)


@app.exception_handler(ApiError)
async def handle_api_error(request: Request, exc: ApiError) -> JSONResponse:
    return error_response(request, exc.code.status, exc.code.name, exc.code.message)


@app.exception_handler(RequestValidationError)
async def handle_validation_error(
    request: Request, _exc: RequestValidationError
) -> JSONResponse:
    return await handle_api_error(request, ApiError(ErrorCode.VALIDATION_ERROR))


@app.exception_handler(HTTPException)
async def handle_http_error(request: Request, exc: HTTPException) -> JSONResponse:
    if exc.status_code == 400 and request.method == "POST" and request.url.path == "/api/orders":
        return await handle_api_error(request, ApiError(ErrorCode.VALIDATION_ERROR))
    codes = {
        404: ("NOT_FOUND", "Маршрут не найден."),
        405: ("METHOD_NOT_ALLOWED", "Метод запроса не поддерживается."),
    }
    code, message = codes.get(exc.status_code, ("HTTP_ERROR", "Не удалось обработать запрос."))
    return error_response(request, exc.status_code, code, message, headers=exc.headers)


@app.get(
    "/api/products",
    response_description="Список товаров с текущими остатками.",
    responses={
        502: error_doc("Каталог вернул некорректный ответ."),
        503: error_doc("Сервис каталога недоступен."),
    },
)
async def products(request: Request) -> Products:
    try:
        return await request.app.state.workflow.catalog.products(request.state.context)
    except UpstreamError as exc:
        raise ApiError(read_error(exc, ErrorCode.CATALOG_UNAVAILABLE)) from None


@app.post(
    "/api/orders",
    status_code=201,
    response_description="Заказ создан, остаток уменьшен.",
    responses={
        200: {"model": OrderResult, "description": "Возвращён ранее созданный заказ."},
        202: error_doc(ErrorCode.OUTCOME_UNKNOWN.message),
        404: error_doc(ErrorCode.PRODUCT_NOT_FOUND.message),
        409: error_doc("Недостаточно товара или ключ операции конфликтует с предыдущим запросом."),
        422: error_doc(ErrorCode.VALIDATION_ERROR.message),
        502: error_doc(ErrorCode.UPSTREAM_INVALID_RESPONSE.message),
        503: error_doc(
            "Сервис недоступен, создание заказа отклонено или восстановление остатка не подтверждено."
        ),
    },
)
async def place_order(
    request: Request,
    response: Response,
    order: Annotated[OrderBody, Body(openapi_examples={
        "keyboard": {"summary": "Две клавиатуры", "value": {"product_id": "P001", "quantity": 2}},
    })],
    idempotency_key: Annotated[UUID, Header(alias="Idempotency-Key")],
) -> OrderResult:
    operation_id = str(idempotency_key)
    context = CallContext(request.state.context.request_id, operation_id)
    request.state.context = context
    body = OperationBody(**order.model_dump(), operation_id=operation_id)
    status, created = await request.app.state.workflow.place(context, body)
    response.status_code = status
    return OrderResult(**created.model_dump(), request_id=context.request_id)
