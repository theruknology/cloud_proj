"""Part 11b: turning database rows and traces into the numbers the study reports."""
import pytest

from durable.metrics import compute_metrics, percentile


def wf(id, created, finished, status="completed", epoch=1):
    return {"id": id, "created_at": created, "finished_at": finished, "status": status, "epoch": epoch}


def ev(t, event, wf="a", epoch=1, **fields):
    return {"t": t, "worker": "w", "event": event, "wf": wf, "epoch": epoch, **fields}


# One workflow, killed in the middle of step 2, finished by a second worker.
CRASHED = [
    ev(1.0, "attempt_start"),
    ev(1.0, "step_start", step=1), ev(3.0, "step_end", step=1, seconds=2.0), ev(3.1, "save", count=1, seconds=0.1),
    ev(3.1, "step_start", step=2),                                   # killed during this step
    ev(8.0, "attempt_start", epoch=2), ev(8.0, "replayed", epoch=2, step=1),
    ev(8.2, "step_start", epoch=2, step=2), ev(10.2, "step_end", epoch=2, step=2, seconds=2.0),
    ev(10.3, "save", epoch=2, count=1, seconds=0.1), ev(10.3, "attempt_end", epoch=2, outcome="completed"),
]

# One workflow under 'restart': nothing was saved, so step 1 was done twice.
RESTARTED = [
    ev(0.0, "attempt_start", wf="b"),
    ev(0.0, "step_start", wf="b", step=1), ev(1.0, "step_end", wf="b", step=1, seconds=1.0),
    ev(1.0, "step_start", wf="b", step=2),                           # killed
    ev(5.0, "attempt_start", wf="b", epoch=2),
    ev(5.0, "step_start", wf="b", epoch=2, step=1), ev(6.5, "step_end", wf="b", epoch=2, step=1, seconds=1.5),
    ev(6.5, "step_start", wf="b", epoch=2, step=2), ev(7.5, "step_end", wf="b", epoch=2, step=2, seconds=1.0),
    ev(7.5, "attempt_end", wf="b", epoch=2, outcome="completed"),
]


def test_percentile_uses_the_nearest_rank():
    values = [1, 2, 3, 4, 5, 6, 7, 8, 9, 10]
    assert percentile(values, 50) == 5
    assert percentile(values, 99) == 10
    assert percentile([7], 99) == 7
    assert percentile([], 50) is None


def test_counts_by_outcome():
    rows = [wf("a", 0, 10), wf("b", 0, 12), wf("c", 0, 5, status="failed"), wf("d", 0, None, status="running")]

    m = compute_metrics(rows, [])

    assert (m["submitted"], m["completed"], m["failed"], m["unfinished"]) == (4, 2, 1, 1)


def test_completion_time_covers_only_completed_workflows():
    rows = [wf("a", 0, 10), wf("b", 2, 6), wf("c", 0, 100, status="failed")]

    m = compute_metrics(rows, [])

    assert m["completion_seconds"] == {"mean": 7.0, "p50": 4.0, "p99": 10.0, "max": 10.0}


def test_throughput_is_completed_workflows_over_the_whole_run():
    rows = [wf("a", 0, 10), wf("b", 2, 20)]

    m = compute_metrics(rows, [])

    assert m["makespan_seconds"] == 20.0
    assert m["throughput_per_second"] == pytest.approx(0.1)


def test_takeovers_are_claims_beyond_the_first():
    rows = [wf("a", 0, 10, epoch=3), wf("b", 0, 10, epoch=1), wf("c", 0, None, status="pending", epoch=0)]

    assert compute_metrics(rows, [])["takeovers"] == 2


def test_a_crash_mid_step_is_an_interrupted_step_not_wasted_work():
    m = compute_metrics([wf("a", 0, 10.3, epoch=2)], CRASHED)

    assert m["executed_step_seconds"] == 4.0
    assert m["wasted_step_seconds"] == 0.0   # no finished step was done twice
    assert m["repeated_steps"] == 0
    assert m["interrupted_steps"] == 1


def test_a_finished_step_done_again_is_wasted_work():
    m = compute_metrics([wf("b", 0, 7.5, epoch=2)], RESTARTED)

    assert m["executed_step_seconds"] == 3.5
    assert m["wasted_step_seconds"] == 1.0   # the first run of step 1; the later run is the one that counted
    assert m["repeated_steps"] == 1
    assert m["interrupted_steps"] == 1


def test_recovery_time_runs_from_the_last_sign_of_life_to_the_next_claim():
    m = compute_metrics([wf("a", 0, 10.3, epoch=2), wf("b", 0, 7.5, epoch=2)], CRASHED + RESTARTED)

    # a: last event at 3.1, reclaimed at 8.0. b: last event at 1.0, reclaimed at 5.0.
    assert m["recovery_seconds"]["count"] == 2
    assert m["recovery_seconds"]["mean"] == pytest.approx((4.9 + 4.0) / 2)
    assert m["recovery_seconds"]["max"] == pytest.approx(4.9)


def test_no_recoveries_means_no_recovery_time():
    assert compute_metrics([], [])["recovery_seconds"] == {"count": 0, "mean": None, "max": None}


def test_saves_are_counted_and_timed():
    m = compute_metrics([wf("a", 0, 10.3, epoch=2)], CRASHED)

    assert m["saves"] == 2
    assert m["steps_saved"] == 2
    assert m["save_seconds_total"] == pytest.approx(0.2)
    assert m["save_seconds_mean"] == pytest.approx(0.1)


def test_duplicates_come_from_the_mock_service():
    stats = {"calls": 12, "effects": 10, "duplicate_attempts": 2, "duplicate_effects": 0}

    m = compute_metrics([], [], mock_stats=stats)

    assert m["duplicate_attempts"] == 2
    assert m["duplicate_effects"] == 0


def test_real_timestamps_are_accepted():
    from datetime import datetime, timedelta, timezone

    start = datetime(2026, 1, 1, tzinfo=timezone.utc)
    rows = [wf("a", start, start + timedelta(seconds=10))]

    assert compute_metrics(rows, [])["completion_seconds"]["mean"] == 10.0


def test_recovery_time_ignores_what_a_replaced_worker_does_after_it_wakes_up():
    """A frozen worker goes quiet at t=2, is replaced at t=5, then wakes and writes more events."""
    trace = [
        ev(1.0, "attempt_start"), ev(2.0, "step_start", step=1),
        ev(5.0, "attempt_start", epoch=2),
        ev(6.0, "step_end", step=1, seconds=4.0), ev(6.1, "attempt_end", outcome="fenced"),  # the zombie
        ev(7.0, "attempt_end", epoch=2, outcome="completed"),
    ]

    m = compute_metrics([wf("a", 0, 7.0, epoch=2)], trace)

    assert m["recovery_seconds"]["mean"] == pytest.approx(3.0)  # 2.0 -> 5.0, not measured from 6.1
