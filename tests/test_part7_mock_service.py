"""Part 7: a mock outside service that counts calls and honours idempotency keys."""
import pytest

from durable import step, workflow
from durable.executor import run_claim, submit_workflow
from durable.mock_service import MockService, ServiceClient, serve


class Crash(BaseException):
    pass


# -- the service itself ------------------------------------------------------

def test_first_call_with_a_key_takes_effect():
    service = MockService()

    response = service.call("charge", "order-1:1", {"amount": 30})

    assert response["operation"] == "charge"
    assert response["payload"] == {"amount": 30}
    assert service.stats() == {"calls": 1, "effects": 1, "duplicate_attempts": 0, "duplicate_effects": 0}


def test_repeat_with_the_same_key_has_no_second_effect():
    service = MockService()
    first = service.call("charge", "order-1:1", {"amount": 30})

    second = service.call("charge", "order-1:1", {"amount": 30})

    assert second == first  # the caller gets the original answer back, receipt included
    assert service.stats() == {"calls": 2, "effects": 1, "duplicate_attempts": 1, "duplicate_effects": 0}


def test_different_keys_are_different_effects():
    service = MockService()

    a = service.call("charge", "order-1:1", {})
    b = service.call("charge", "order-2:1", {})

    assert a["receipt"] != b["receipt"]
    assert service.stats()["effects"] == 2


def test_a_service_that_ignores_keys_repeats_the_effect():
    """What happens without idempotency: the customer is charged twice."""
    service = MockService(dedupe=False)
    first = service.call("charge", "order-1:1", {})

    second = service.call("charge", "order-1:1", {})

    assert second["receipt"] != first["receipt"]
    assert service.stats() == {"calls": 2, "effects": 2, "duplicate_attempts": 1, "duplicate_effects": 1}


def test_stats_can_be_split_by_operation():
    service = MockService()
    service.call("charge", "k1", {})
    service.call("charge", "k1", {})
    service.call("email", "k2", {})

    assert service.stats("charge")["calls"] == 2
    assert service.stats("email") == {"calls": 1, "effects": 1, "duplicate_attempts": 0, "duplicate_effects": 0}


def test_reset_forgets_everything():
    service = MockService()
    service.call("charge", "k1", {})

    service.reset()

    assert service.stats()["calls"] == 0
    assert service.call("charge", "k1", {})["receipt"] == 1


def test_a_call_needs_a_key():
    with pytest.raises(ValueError):
        MockService().call("charge", "", {})


# -- over HTTP ---------------------------------------------------------------

@pytest.fixture
def server():
    service = MockService()
    httpd = serve(service, port=0)  # port 0: let the system pick a free one
    try:
        yield service, f"http://127.0.0.1:{httpd.server_address[1]}"
    finally:
        httpd.shutdown()
        httpd.server_close()


def test_client_calls_the_service_over_http(server):
    service, url = server
    client = ServiceClient(url)

    response = client.call("charge", {"amount": 30}, key="order-1:1")

    assert response["payload"] == {"amount": 30}
    assert client.stats() == service.stats()
    assert client.stats()["effects"] == 1


def test_client_can_reset_the_service(server):
    _, url = server
    client = ServiceClient(url)
    client.call("charge", {}, key="k")

    client.reset()

    assert client.stats()["calls"] == 0


def test_client_outside_a_workflow_needs_an_explicit_key(server):
    _, url = server
    with pytest.raises(ValueError):
        ServiceClient(url).call("charge", {})


# -- the gap from the guide: effect happened, journal write did not ------------

client = None
crash_after_charging = False


@step(idempotent=False)
def charge_card(amount):
    response = client.call("charge", {"amount": amount})  # key is taken from the running step
    if crash_after_charging:
        raise Crash()  # the card is charged, but the journal never hears about it
    return response["receipt"]


@workflow
def pay(amount):
    return charge_card(amount)


def crash_then_recover(store):
    global crash_after_charging
    wf_id = submit_workflow(store, pay, 30)
    claim = store.claim("worker-a", lease_seconds=10)
    crash_after_charging = True
    with pytest.raises(Crash):
        run_claim(store, claim)
    crash_after_charging = False
    assert store.load_journal(wf_id) == {}  # the gap: charged, but not recorded
    assert run_claim(store, claim) == "completed"
    return store.get_workflow(wf_id)["result"]


def test_idempotency_key_closes_the_gap(store, server):
    global client
    service, url = server
    client = ServiceClient(url)

    receipt = crash_then_recover(store)

    stats = service.stats("charge")
    assert stats["calls"] == 2            # the step really did run twice
    assert stats["effects"] == 1          # but the card was charged once
    assert stats["duplicate_effects"] == 0
    assert receipt == 1                   # and the retry got the original receipt


def test_without_idempotency_the_customer_is_charged_twice(store):
    global client
    service = MockService(dedupe=False)
    httpd = serve(service, port=0)
    try:
        client = ServiceClient(f"http://127.0.0.1:{httpd.server_address[1]}")
        crash_then_recover(store)
    finally:
        httpd.shutdown()
        httpd.server_close()

    assert service.stats("charge")["duplicate_effects"] == 1
