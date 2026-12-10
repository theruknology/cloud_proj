"""Workload 1: order processing. Short steps in a row, most with side effects.

Every side effect goes to the mock service, which counts calls and effects,
so an experiment can prove nothing happened twice.
"""
import os
import time

from durable import step, workflow
from durable.mock_service import ServiceClient

_client = None


def service() -> ServiceClient:
    global _client
    if _client is None:
        _client = ServiceClient(os.environ.get("MOCK_URL", "http://127.0.0.1:8080"))
    return _client


def refund(receipt):
    service().call("refund", {"receipt": receipt})


def release(reservation):
    service().call("release", {"reservation": reservation})


@step
def validate_order(order_id, step_seconds):
    time.sleep(step_seconds)
    return {"order_id": order_id, "valid": True}


@step
def price_order(amount, step_seconds):
    time.sleep(step_seconds)
    return round(amount * 1.05, 2)  # add tax


@step(idempotent=False, compensation=refund, retries=3)
def charge_card(order_id, total, step_seconds):
    time.sleep(step_seconds)
    return service().call("charge", {"order_id": order_id, "total": total})["receipt"]


@step(idempotent=False, compensation=release, retries=3)
def reserve_stock(order_id, step_seconds):
    time.sleep(step_seconds)
    return service().call("reserve", {"order_id": order_id})["receipt"]


@step(idempotent=False, retries=3)
def book_shipping(order_id, step_seconds, fail):
    time.sleep(step_seconds)
    if fail:
        raise ValueError("no courier serves this address")
    return service().call("ship", {"order_id": order_id})["receipt"]


@step(idempotent=False, retries=3)
def send_email(order_id, step_seconds):
    time.sleep(step_seconds)
    return service().call("email", {"order_id": order_id})["receipt"]


@workflow
def place_order(order_id, amount=30.0, step_seconds=0.0, fail_shipping=False):
    """`step_seconds` is how long each step pretends to work. `fail_shipping` forces the undo path."""
    validate_order(order_id, step_seconds)
    total = price_order(amount, step_seconds)
    receipt = charge_card(order_id, total, step_seconds)
    reserve_stock(order_id, step_seconds)
    tracking = book_shipping(order_id, step_seconds, fail_shipping)
    send_email(order_id, step_seconds)
    return {"order_id": order_id, "total": total, "receipt": receipt, "tracking": tracking}
