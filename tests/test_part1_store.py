"""Part 1: a workflow can be submitted, claimed, journaled and completed."""


def test_submitted_workflow_is_pending(store):
    wf_id = store.submit("place_order", {"order": 42})

    wf = store.get_workflow(wf_id)
    assert wf["name"] == "place_order"
    assert wf["input"] == {"order": 42}
    assert wf["status"] == "pending"
    assert wf["owner"] is None
    assert wf["epoch"] == 0


def test_submit_accepts_a_chosen_id(store):
    assert store.submit("place_order", {}, workflow_id="order-42") == "order-42"


def test_claim_returns_none_when_there_is_no_work(store):
    assert store.claim("worker-a", lease_seconds=10) is None


def test_claim_hands_the_workflow_to_the_worker(store):
    wf_id = store.submit("place_order", {"order": 42})

    claim = store.claim("worker-a", lease_seconds=10)

    assert claim.workflow_id == wf_id
    assert claim.name == "place_order"
    assert claim.input == {"order": 42}
    assert claim.epoch == 1
    wf = store.get_workflow(wf_id)
    assert wf["status"] == "running"
    assert wf["owner"] == "worker-a"


def test_a_claimed_workflow_is_not_handed_out_again(store):
    store.submit("place_order", {})
    store.claim("worker-a", lease_seconds=10)

    assert store.claim("worker-b", lease_seconds=10) is None


def test_oldest_workflow_is_claimed_first(store):
    first = store.submit("place_order", {"n": 1})
    store.submit("place_order", {"n": 2})

    assert store.claim("worker-a", lease_seconds=10).workflow_id == first


def test_journal_starts_empty(store):
    wf_id = store.submit("place_order", {})
    assert store.load_journal(wf_id) == {}


def test_journal_round_trip(store):
    store.submit("place_order", {})
    claim = store.claim("worker-a", lease_seconds=10)

    store.append_journal(claim.workflow_id, claim.epoch, 1, "charge_card", {"receipt": "r-1"})
    store.append_journal(claim.workflow_id, claim.epoch, 2, "reserve_stock", None)

    journal = store.load_journal(claim.workflow_id)
    assert journal[1].step_name == "charge_card"
    assert journal[1].result == {"receipt": "r-1"}
    assert journal[2].step_name == "reserve_stock"
    assert journal[2].result is None


def test_journals_of_different_workflows_do_not_mix(store):
    store.submit("place_order", {}, workflow_id="a")
    store.submit("place_order", {}, workflow_id="b")
    claim_a = store.claim("worker-a", lease_seconds=10)
    store.append_journal(claim_a.workflow_id, claim_a.epoch, 1, "charge_card", 1)

    assert store.load_journal("b") == {}


def test_complete_records_the_result(store):
    store.submit("place_order", {})
    claim = store.claim("worker-a", lease_seconds=10)

    store.complete(claim.workflow_id, claim.epoch, {"ok": True})

    wf = store.get_workflow(claim.workflow_id)
    assert wf["status"] == "completed"
    assert wf["result"] == {"ok": True}


def test_fail_records_the_error(store):
    store.submit("place_order", {})
    claim = store.claim("worker-a", lease_seconds=10)

    store.fail(claim.workflow_id, claim.epoch, "card declined")

    wf = store.get_workflow(claim.workflow_id)
    assert wf["status"] == "failed"
    assert wf["error"] == "card declined"


def test_finished_workflows_are_not_claimed(store):
    store.submit("place_order", {})
    claim = store.claim("worker-a", lease_seconds=10)
    store.complete(claim.workflow_id, claim.epoch, None)

    assert store.claim("worker-b", lease_seconds=10) is None
