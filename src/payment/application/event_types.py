"""Стабильные идентификаторы событий уровня приложения для outbox."""

from enum import StrEnum


class OutboxEventType(StrEnum):
    """Типы событий приложения, сохраняемых в outbox."""

    PAYMENT_CREATED = "payment.created"
    PAYMENT_WEBHOOK = "payment.webhook"
