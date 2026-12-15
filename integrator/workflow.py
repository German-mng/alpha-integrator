import asyncio
import logging
from dataclasses import dataclass, field
from enum import Enum, auto
from typing import NoReturn

from .clients import (
    CallContext,
    CatalogClient,
    OperationBody,
    Order,
    OrdersClient,
    UpstreamError,
)


logger = logging.getLogger(__name__)


class ErrorCode(Enum):
    VALIDATION_ERROR = (422, "Проверьте товар, количество, формат JSON и ключ операции.")
    PRODUCT_NOT_FOUND = (404, "Товар не найден.")
    INSUFFICIENT_STOCK = (409, "Недостаточно товара на складе.")
    IDEMPOTENCY_CONFLICT = (409, "Ключ операции уже использован для другого запроса или закрытой операции.")
    CATALOG_UNAVAILABLE = (503, "Сервис каталога недоступен. Попробуйте оформить заказ позже.")
    ORDERS_UNAVAILABLE = (503, "Сервис заказов недоступен. Попробуйте оформить заказ позже.")
    ORDER_REJECTED = (503, "Сервис заказов отклонил создание заказа. Остаток восстановлен.")
    COMPENSATION_FAILED = (
        503, "Восстановление остатка не подтверждено. Повторите запрос с тем же ключом операции."
    )
    UPSTREAM_INVALID_RESPONSE = (502, "Внешний сервис вернул некорректный ответ.")
    OUTCOME_UNKNOWN = (
        202, "Результат оформления пока неизвестен. Повторите запрос с тем же ключом операции."
    )

    @property
    def status(self) -> int:
        return self.value[0]

    @property
    def message(self) -> str:
        return self.value[1]


class ApiError(Exception):
    def __init__(self, code: ErrorCode):
        super().__init__(code.name)
        self.code = code


def read_error(exc: UpstreamError, unavailable: ErrorCode) -> ErrorCode:
    return ErrorCode.UPSTREAM_INVALID_RESPONSE if exc.kind == "invalid" else unavailable


class Phase(Enum):
    NEW = auto()
    DEBIT_PENDING = auto()
    DEBITED = auto()
    ORDER_PENDING = auto()
    COMPENSATING = auto()
    SUCCEEDED = auto()
    FAILED = auto()


@dataclass
class Operation:
    body: OperationBody
    lock: asyncio.Lock = field(default_factory=asyncio.Lock)
    phase: Phase = Phase.NEW
    order: Order | None = None
    failure: ErrorCode | None = None

    def transition(self, context: CallContext, phase: Phase) -> None:
        context.log(logger, "operation_transition", previous_phase=self.phase.name, phase=phase.name)
        self.phase = phase

    def succeed(self, context: CallContext, order: Order, status: int) -> tuple[int, Order]:
        self.order = order
        self.transition(context, Phase.SUCCEEDED)
        return status, order

    def fail(self, context: CallContext, failure: ErrorCode) -> NoReturn:
        self.failure = failure
        self.transition(context, Phase.FAILED)
        raise ApiError(failure)

    def matches(self, order: Order) -> bool:
        return order.product_id == self.body.product_id and order.quantity == self.body.quantity


DEBIT_REJECTIONS = {
    "PRODUCT_NOT_FOUND": ErrorCode.PRODUCT_NOT_FOUND,
    "INSUFFICIENT_STOCK": ErrorCode.INSUFFICIENT_STOCK,
    "IDEMPOTENCY_CONFLICT": ErrorCode.IDEMPOTENCY_CONFLICT,
    "OPERATION_RESTORED": ErrorCode.IDEMPOTENCY_CONFLICT,
    "VALIDATION_ERROR": ErrorCode.UPSTREAM_INVALID_RESPONSE,
}


class OrderWorkflow:
    def __init__(self, catalog: CatalogClient, orders: OrdersClient):
        self.catalog = catalog
        self.orders = orders
        self.operations: dict[str, Operation] = {}

    async def place(self, context: CallContext, body: OperationBody) -> tuple[int, Order]:
        # All handlers run on one worker's event loop. There is no await between
        # reading and inserting a new key. Only the per-key lock spans I/O.
        operation = self.operations.get(body.operation_id)
        if operation is None:
            operation = self.operations[body.operation_id] = Operation(body)
        async with operation.lock:
            context.log(
                logger, "operation_requested", phase=operation.phase.name, request=body.model_dump(),
            )
            if operation.body != body:
                raise ApiError(ErrorCode.IDEMPOTENCY_CONFLICT)
            if operation.phase is Phase.SUCCEEDED:
                assert operation.order is not None
                return 200, operation.order
            if operation.phase is Phase.FAILED:
                assert operation.failure is not None
                raise ApiError(operation.failure)
            if operation.phase is Phase.COMPENSATING:
                await self.compensate(context, operation)
            if operation.phase is Phase.ORDER_PENDING:
                return await self.resume_order(context, operation)
            if operation.phase is Phase.NEW:
                existing = await self.preflight(context, operation)
                if existing is not None:
                    return operation.succeed(context, existing, 200)
                await self.debit(context, operation, retry=False)
            elif operation.phase is Phase.DEBIT_PENDING:
                if not await self.confirm_debit(context, operation):
                    await self.debit(context, operation, retry=True)
            return await self.create_order(context, operation, retry=False)

    async def preflight(self, context: CallContext, operation: Operation) -> Order | None:
        body = operation.body
        try:
            product = await self.catalog.product(context, body.product_id)
        except UpstreamError as exc:
            operation.fail(context, read_error(exc, ErrorCode.CATALOG_UNAVAILABLE))
        if product is None:
            operation.fail(context, ErrorCode.PRODUCT_NOT_FOUND)
        if product.stock < body.quantity:
            operation.fail(context, ErrorCode.INSUFFICIENT_STOCK)
        try:
            order = await self.orders.find(context, body)
        except UpstreamError as exc:
            operation.fail(context, read_error(exc, ErrorCode.ORDERS_UNAVAILABLE))
        if order is not None and not operation.matches(order):
            operation.fail(context, ErrorCode.IDEMPOTENCY_CONFLICT)
        return order

    async def debit(self, context: CallContext, operation: Operation, *, retry: bool) -> None:
        context.log(logger, "debit_attempt", retry=retry)
        if not retry:
            operation.transition(context, Phase.DEBIT_PENDING)
        try:
            await self.catalog.debit(context, operation.body)
        except UpstreamError as exc:
            if not retry and exc.kind == "not_sent":
                operation.fail(context, ErrorCode.CATALOG_UNAVAILABLE)
            if not retry and exc.kind == "rejected":
                operation.fail(context, DEBIT_REJECTIONS[exc.code])
            # A refusal of a retry only establishes the outcome of that attempt.
            if not await self.confirm_debit(context, operation):
                raise ApiError(ErrorCode.OUTCOME_UNKNOWN) from None
        else:
            operation.transition(context, Phase.DEBITED)

    async def confirm_debit(self, context: CallContext, operation: Operation) -> bool:
        context.log(logger, "check_debit")
        try:
            stock = await self.catalog.stock_operation(context, operation.body)
        except UpstreamError:
            raise ApiError(ErrorCode.OUTCOME_UNKNOWN) from None
        if stock is None:
            return False
        if stock.state == "restored":
            operation.fail(context, ErrorCode.IDEMPOTENCY_CONFLICT)
        operation.transition(context, Phase.DEBITED)
        return True

    async def resume_order(self, context: CallContext, operation: Operation) -> tuple[int, Order]:
        existing = await self.find_pending_order(context, operation)
        if existing is not None:
            return operation.succeed(context, existing, 200)
        return await self.create_order(context, operation, retry=True)

    async def find_pending_order(self, context: CallContext, operation: Operation) -> Order | None:
        context.log(logger, "check_pending_order")
        try:
            order = await self.orders.find(context, operation.body)
        except UpstreamError:
            raise ApiError(ErrorCode.OUTCOME_UNKNOWN) from None
        if order is not None and not operation.matches(order):
            raise ApiError(ErrorCode.OUTCOME_UNKNOWN)
        return order

    async def create_order(
        self, context: CallContext, operation: Operation, *, retry: bool
    ) -> tuple[int, Order]:
        context.log(logger, "order_creation_attempt", retry=retry)
        if not retry:
            assert operation.phase is Phase.DEBITED
            operation.transition(context, Phase.ORDER_PENDING)
        try:
            status, order = await self.orders.create(context, operation.body)
        except UpstreamError as exc:
            if not retry and exc.kind in {"not_sent", "rejected"}:
                if exc.kind == "not_sent":
                    operation.failure = ErrorCode.ORDERS_UNAVAILABLE
                elif exc.code == "IDEMPOTENCY_CONFLICT":
                    operation.failure = ErrorCode.IDEMPOTENCY_CONFLICT
                else:
                    operation.failure = ErrorCode.ORDER_REJECTED
                operation.transition(context, Phase.COMPENSATING)
                await self.compensate(context, operation)

            # A 404 or a refusal of a later POST cannot rule out an earlier write.
            existing = await self.find_pending_order(context, operation)
            if existing is None:
                raise ApiError(ErrorCode.OUTCOME_UNKNOWN) from None
            return operation.succeed(context, existing, 200 if retry else 201)
        return operation.succeed(context, order, status)

    async def compensate(self, context: CallContext, operation: Operation) -> NoReturn:
        context.log(logger, "compensation_attempt")
        try:
            await self.catalog.restore(context, operation.body)
        except UpstreamError:
            context.log(logger, "check_compensation")
            try:
                stock = await self.catalog.stock_operation(context, operation.body)
            except UpstreamError:
                stock = None
            if stock is None or stock.state != "restored":
                raise ApiError(ErrorCode.COMPENSATION_FAILED) from None
        assert operation.failure is not None
        operation.fail(context, operation.failure)
