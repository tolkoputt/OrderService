import asyncio
import logging
from uuid import UUID, uuid4

import pytest
from fastapi import Request
from fastapi.exceptions import RequestValidationError
from pydantic import ValidationError

from orderservice.fastapi import request_validation_exception_handler
from orderservice.presentation.api.routes.orders import payment_callback
from orderservice.presentation.api.schemas import PaymentCallbackRequest


@pytest.mark.parametrize(
    ("payment_status", "error_message"),
    [("succeeded", None), ("failed", "Payment processing failed")],
)
def test_payment_callback_validates_documented_payloads(
    payment_status: str,
    error_message: str | None,
) -> None:
    callback = PaymentCallbackRequest.model_validate(
        {
            "payment_id": str(uuid4()),
            "order_id": str(uuid4()),
            "status": payment_status,
            "amount": "200.00",
            "error_message": error_message,
        }
    )

    assert callback.status == payment_status
    assert callback.amount == "200.00"
    assert callback.error_message == error_message


def test_payment_callback_requires_all_documented_fields() -> None:
    with pytest.raises(ValidationError) as raised:
        PaymentCallbackRequest.model_validate(
            {
                "payment_id": str(uuid4()),
                "order_id": str(uuid4()),
                "status": "succeeded",
            }
        )

    missing_fields = {error["loc"][0] for error in raised.value.errors()}
    assert missing_fields == {"amount", "error_message"}


@pytest.mark.parametrize(
    ("payment_status", "error_message"),
    [("succeeded", None), ("failed", "Payment processing failed")],
)
def test_payment_callback_returns_200_and_processes_both_outcomes(
    payment_status: str,
    error_message: str | None,
) -> None:
    async def run() -> None:
        order_id = uuid4()
        callback = PaymentCallbackRequest(
            payment_id=uuid4(),
            order_id=order_id,
            status=payment_status,
            amount="200.00",
            error_message=error_message,
        )

        class FakeUseCase:
            def __init__(self) -> None:
                self.call: tuple[object, str] | None = None

            async def __call__(
                self,
                *,
                order_id: UUID,
                payment_status: str,
                cancellation_reason: str | None = None,
            ) -> None:
                del cancellation_reason
                self.call = (order_id, payment_status)

        use_case = FakeUseCase()
        response = await payment_callback(callback, use_case)

        assert response.status_code == 200
        assert use_case.call == (order_id, payment_status)

    asyncio.run(run())


def test_validation_handler_logs_reason_without_request_values(caplog) -> None:
    async def run() -> None:
        request = Request(
            {
                "type": "http",
                "http_version": "1.1",
                "method": "POST",
                "scheme": "http",
                "path": "/api/orders/payment-callback",
                "raw_path": b"/api/orders/payment-callback",
                "query_string": b"",
                "headers": [],
                "client": ("127.0.0.1", 1),
                "server": ("test", 80),
            }
        )
        error = RequestValidationError(
            [
                {
                    "type": "missing",
                    "loc": ("body", "order_id"),
                    "msg": "Field required",
                    "input": "sensitive-value",
                }
            ]
        )

        response = await request_validation_exception_handler(request, error)

        assert response.status_code == 422

    with caplog.at_level(logging.WARNING, logger="orderservice.fastapi"):
        asyncio.run(run())

    assert "order_id" in caplog.text
    assert "Field required" in caplog.text
    assert "sensitive-value" not in caplog.text
