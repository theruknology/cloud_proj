"""Part 11c: the workloads the experiments run, and the switch that turns fencing off."""
import pytest

import workloads.order
from durable.errors import FencedError
from durable.executor import run_claim, submit_workflow
from durable.mock_service import MockService, ServiceClient, serve
from workloads.chain import chain
from workloads.order import place_order
from workloads.pipeline import pipeline


def run(store, workflow_fn, *args, **kwargs):
    wf_id = submit_workflow(store, workflow_fn, *args, **kwargs)
    outcome = run_claim(store, store.claim("worker-a", lease_seconds=10))
    return wf_id, outcome


def test_chain_runs_one_step_per_duration(store):
    wf_id, outcome = run(store, chain, [0, 0, 0, 0])

    assert outcome == "completed"
    assert store.get_workflow(wf_id)["result"] == 4
    assert len(store.load_journal(wf_id)) == 4


def test_chain_steps_can_return_large_results(store):
    wf_id, _ = run(store, chain, [0, 0], result_bytes=1000)

    assert len(store.load_journal(wf_id)[1].result) == 1000  # a bigger result makes saving cost more


def test_pipeline_fans_out_and_joins(store):
    wf_id, outcome = run(store, pipeline, branches=4)

    assert outcome == "completed"
    assert store.get_workflow(wf_id)["result"] == {"branches": 4, "total": 0 + 1 + 2 + 3}
    assert len(store.load_journal(wf_id)) == 6  # split, four branches, join


@pytest.fixture
def mock(monkeypatch):
    service = MockService()
    httpd = serve(service, port=0)
    monkeypatch.setattr(workloads.order, "_client", ServiceClient(f"http://127.0.0.1:{httpd.server_address[1]}"))
    yield service
    httpd.shutdown()
    httpd.server_close()


def test_order_touches_each_service_once(store, mock):
    wf_id, outcome = run(store, place_order, "order-1")

    assert outcome == "completed"
    assert store.get_workflow(wf_id)["result"]["total"] == 31.5
    for operation in ("charge", "reserve", "ship", "email"):
        assert mock.stats(operation)["effects"] == 1


def test_order_that_cannot_ship_is_refunded_and_released(store, mock):
    _, outcome = run(store, place_order, "order-1", fail_shipping=True)

    assert outcome == "failed"
    assert mock.stats("refund")["effects"] == 1
    assert mock.stats("release")["effects"] == 1
    assert mock.stats("email")["effects"] == 0


# -- fencing switched off, for the comparison experiment ---------------------

@pytest.fixture
def taken_over(make_store, clock):
    def build(fencing):
        store = make_store(clock, fencing=fencing)
        wf_id = store.submit("job", {})
        old = store.claim("worker-a", lease_seconds=10)
        clock.advance(11)
        new = store.claim("worker-b", lease_seconds=10)
        return store, wf_id, old, new

    return build


def test_fencing_is_on_unless_switched_off(taken_over):
    store, wf_id, old, _ = taken_over(fencing=True)
    with pytest.raises(FencedError):
        store.append_journal(wf_id, old.epoch, 1, "s", "zombie")


def test_without_fencing_a_zombie_can_write_and_renew(taken_over):
    store, wf_id, old, _ = taken_over(fencing=False)

    store.append_journal(wf_id, old.epoch, 1, "s", "zombie")
    assert store.renew_lease(wf_id, old.epoch, lease_seconds=10) is True

    assert store.load_journal(wf_id)[1].result == "zombie"


def test_without_fencing_the_first_write_of_a_step_wins(taken_over):
    store, wf_id, old, new = taken_over(fencing=False)

    store.append_journal(wf_id, new.epoch, 1, "s", "owner")
    store.append_journal(wf_id, old.epoch, 1, "s", "zombie")  # no error, but ignored

    assert store.load_journal(wf_id)[1].result == "owner"


def test_without_fencing_a_zombie_can_complete_the_workflow(taken_over):
    store, wf_id, old, _ = taken_over(fencing=False)

    store.complete(wf_id, old.epoch, "zombie result")

    assert store.get_workflow(wf_id)["result"] == "zombie result"


def test_a_pipeline_with_several_stages_repeats_the_pattern(store):
    from durable.executor import run_claim, submit_workflow
    from workloads.pipeline import pipeline

    workflow_id = submit_workflow(store, pipeline, branches=3, stages=4)
    assert run_claim(store, store.claim("w1", 10)) == "completed"

    assert store.get_workflow(workflow_id)["result"] == {"branches": 3, "total": 3}
    assert len(store.load_journal(workflow_id)) == 4 * (1 + 3 + 1)
