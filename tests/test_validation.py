from session import sessions
from tests.helpers import (ACK, call_seq, start, login, salary,
                           internal_transfer)


def test_valid_session_start():
    [(status, body)] = call_seq(start("V1"))
    assert status == 200 and body == ACK


def test_unknown_event_type():
    bad = login("V2", 2)
    bad["type"] = "TELEPORT"
    (_, _), (status, body) = call_seq(start("V2"), bad)
    assert (status, body) == (400, {"error": "UNKNOWN_TYPE"})


def test_missing_required_field_absent_and_null():
    absent = login("V3", 2)
    del absent["success"]
    null = login("V3", 2)
    null["geo"] = None
    results = call_seq(start("V3"), absent, null)
    assert results[1] == (400, {"error": "MISSING_FIELD"})
    assert results[2] == (400, {"error": "MISSING_FIELD"})


def test_malformed_json():
    results = call_seq(b"{not json", b"[1, 2, 3]", b"")
    for r in results:
        assert r == (400, {"error": "MALFORMED_JSON"})


def test_invalid_field_values():
    bad_amount = salary("V4", 2)
    bad_amount["amount"] = 0
    float_amount = salary("V4", 2)
    float_amount["amount"] = 10.5
    bad_ts = login("V4", 2)
    bad_ts["ts"] = "2026-12-10 23:00:00"
    bool_success = login("V4", 2)
    bool_success["success"] = "yes"
    results = call_seq(start("V4"), bad_amount, float_amount, bad_ts, bool_success)
    for r in results[1:]:
        assert r == (400, {"error": "INVALID_FIELD"})


def test_unknown_session():
    [(status, body)] = call_seq(login("NO-SUCH-NIGHT", 2))
    assert (status, body) == (400, {"error": "UNKNOWN_SESSION"})


def test_unknown_account_and_internal_counterparty():
    results = call_seq(start("V5"), salary("V5", 2, account_id="A-999"),
                       internal_transfer("V5", 2, counterparty="A-999"))
    assert results[1] == (400, {"error": "UNKNOWN_ACCOUNT"})
    assert results[2] == (400, {"error": "UNKNOWN_ACCOUNT"})


def test_first_seen_key_required_but_null_allowed():
    ok = internal_transfer("V6", 2)                      # first_seen: None
    missing_key = internal_transfer("V6", 2)
    del missing_key["counterparty"]["first_seen"]
    results = call_seq(start("V6"), missing_key, ok)
    assert results[1] == (400, {"error": "MISSING_FIELD"})
    assert results[2][0] == 200


# ---- timestamp consistency (assumption, see validation.ENFORCE_TIMESTAMP_ORDER)
def test_received_at_earlier_than_ts_is_rejected_and_seq_not_consumed():
    sid = "V7"
    bad = login(sid, 2)                                  # ts = 23:02
    bad["received_at"] = "2026-12-10T23:01:59+06:00"     # one second earlier
    results = call_seq(start(sid), bad, login(sid, 2))
    assert results[1] == (400, {"error": "INVALID_FIELD"})
    assert results[2] == (200, ACK)                      # seq 2 still free
    s = sessions[sid]
    assert s.processing_log == [1, 2]
    assert s.given_up == set()


def test_received_at_equal_or_later_than_ts_is_accepted():
    sid = "V8"
    equal = login(sid, 2)                                # received_at == ts
    later = login(sid, 3)
    later["received_at"] = "2026-12-10T23:30:00+06:00"   # much later than ts
    results = call_seq(start(sid), equal, later)
    assert results[1] == (200, ACK)
    assert results[2] == (200, ACK)