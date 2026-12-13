
import pytest
from src.data_generator import generate_customer_event


def test_generate_customer_event_returns_dictionary():
    event = generate_customer_event()

    assert isinstance(event, dict)


def test_customer_event_contains_required_fields():
    event = generate_customer_event()

    required_fields = [
        "event_id",
        "customer_id",
        "customer_name",
        "product_category",
        "product_name",
        "purchase_amount",
        "payment_method",
        "city",
        "event_type"
    ]

    for field in required_fields:
        assert field in event


def test_event_id_is_not_empty():
    event = generate_customer_event()

    assert event["event_id"]


def test_purchase_amount_is_positive():
    event = generate_customer_event()

    assert float(event["purchase_amount"]) > 0


def test_customer_id_is_valid():
    event = generate_customer_event()

    assert isinstance(event["customer_id"], int)
    assert event["customer_id"] > 0
