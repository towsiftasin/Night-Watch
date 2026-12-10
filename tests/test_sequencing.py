import asyncio
import time

from session import sessions
from tests.helpers import ACK, make_client, call_seq, start, login


def test_duplicate_identical_returns_same_response_once():
    sid = "Q1"
    r = call_seq(start(sid), login(sid, 2), login(sid, 2))
    assert r[1] == r[2] == (200, ACK)
    assert sessions[sid].processing_log == [1, 2]       # processed once


def test_duplicate_ignores_received_at():
    # ASSUMPTION A1 (our choice, not an official rule): received_at is not
    # part of the payload comparison.
    sid = "Q2"
    first = login(sid, 2)
    again = dict(first, received_at="2026-12-10T23:50:00+06:00")
    r = call_seq(start(sid), first, again)
    assert r[2] == (200, ACK)
    assert sessions[sid].processing_log == [1, 2]


def test_duplicate_seq_different_payload_is_409():
    sid = "Q3"
    changed = login(sid, 2)
    changed["geo"] = "Khulna"
    r = call_seq(start(sid), login(sid, 2), changed)
    assert r[2] == (409, {"error": "PAYLOAD_MISMATCH"})
    assert sessions[sid].processing_log == [1, 2]


def test_out_of_order_is_buffered_then_processed_in_order():
    sid = "Q4"

    async def go():
        async with make_client() as c:
            await c.post("/decide", json=start(sid))
            t3 = asyncio.create_task(c.post("/decide", json=login(sid, 3)))
            await asyncio.sleep(0.05)
            assert not t3.done()                         # waiting for seq 2
            assert sessions[sid].processing_log == [1]
            r2 = await c.post("/decide", json=login(sid, 2))
            r3 = await t3
            assert (r2.status_code, r3.status_code) == (200, 200)
            assert sessions[sid].processing_log == [1, 2, 3]
    asyncio.run(go())


def test_gap_timeout_gives_up_missing_seq():
    sid = "Q5"

    async def go():
        async with make_client() as c:
            await c.post("/decide", json=start(sid, gap_ms=300))
            t0 = time.monotonic()
            r3 = await c.post("/decide", json=login(sid, 3))   # seq 2 never comes
            elapsed = time.monotonic() - t0
            assert r3.status_code == 200
            assert 0.25 <= elapsed < 2.0
            assert sessions[sid].processing_log == [1, 3]
            assert sessions[sid].given_up == {2}
    asyncio.run(go())


def test_stale_seq_after_gap_given_up():
    sid = "Q6"

    async def go():
        async with make_client() as c:
            await c.post("/decide", json=start(sid, gap_ms=200))
            await c.post("/decide", json=login(sid, 3))
            late = await c.post("/decide", json=login(sid, 2))   # too late
            assert (late.status_code, late.json()) == (409, {"error": "STALE_SEQ"})
            assert sessions[sid].processing_log == [1, 3]        # not processed
            dup3 = await c.post("/decide", json=login(sid, 3))   # still a duplicate
            assert (dup3.status_code, dup3.json()) == (200, ACK)
    asyncio.run(go())


def test_two_sessions_progress_independently():
    async def go():
        async with make_client() as c:
            await c.post("/decide", json=start("QA", gap_ms=600))
            await c.post("/decide", json=start("QB"))
            blocked = asyncio.create_task(c.post("/decide", json=login("QA", 3)))
            await asyncio.sleep(0.05)
            for seq in (2, 3, 4):                        # B runs freely
                r = await c.post("/decide", json=login("QB", seq))
                assert r.status_code == 200
            assert not blocked.done()                    # A still waiting for seq 2
            assert sessions["QB"].processing_log == [1, 2, 3, 4]
            assert sessions["QA"].processing_log == [1]
            assert (await blocked).status_code == 200    # A gives up seq 2 later
            assert sessions["QA"].processing_log == [1, 3]
    asyncio.run(go())


def test_invalid_event_does_not_consume_its_seq():
    sid = "Q8"
    bad = login(sid, 2)
    del bad["success"]
    r = call_seq(start(sid), bad, login(sid, 2))
    assert r[1] == (400, {"error": "MISSING_FIELD"})
    assert r[2] == (200, ACK)                            # seq 2 still available
    s = sessions[sid]
    assert s.processing_log == [1, 2] and s.given_up == set()


def test_concurrent_duplicates_processed_once():
    sid = "Q9"

    async def go():
        async with make_client() as c:
            await c.post("/decide", json=start(sid))
            rs = await asyncio.gather(*[c.post("/decide", json=login(sid, 2))
                                        for _ in range(5)])
            assert all((r.status_code, r.json()) == (200, ACK) for r in rs)
            assert sessions[sid].processing_log == [1, 2]
    asyncio.run(go())


def test_duplicates_buffered_behind_a_gap_processed_once():
    sid = "Q10"

    async def go():
        async with make_client() as c:
            await c.post("/decide", json=start(sid))
            a = asyncio.create_task(c.post("/decide", json=login(sid, 3)))
            b = asyncio.create_task(c.post("/decide", json=login(sid, 3)))
            await asyncio.sleep(0.05)
            await c.post("/decide", json=login(sid, 2))
            ra, rb = await a, await b
            assert ra.json() == rb.json() == ACK
            assert sessions[sid].processing_log == [1, 2, 3]
    asyncio.run(go())


# ---- ts must strictly increase with seq (assumption A9) -------------------
def test_non_increasing_ts_is_rejected_and_seq_not_consumed():
    sid = "Q11"
    same_as_start = login(sid, 2)
    same_as_start["ts"] = start(sid)["ts"]               # equal to seq 1's ts
    same_as_start["received_at"] = same_as_start["ts"]
    before_start = login(sid, 2)
    before_start["ts"] = "2026-12-10T22:00:00+06:00"     # earlier than seq 1
    before_start["received_at"] = before_start["ts"]
    r = call_seq(start(sid), same_as_start, before_start, login(sid, 2),
                 login(sid, 3))
    assert r[1] == (400, {"error": "INVALID_FIELD"})
    assert r[2] == (400, {"error": "INVALID_FIELD"})
    assert r[3] == (200, ACK)                            # seq 2 still free
    assert r[4] == (200, ACK)
    s = sessions[sid]
    assert s.processing_log == [1, 2, 3]
    assert s.given_up == set()


def test_ts_checked_in_seq_order_not_arrival_order():
    """seq 3 arrives first and waits. A seq 2 whose ts is LATER than seq 3's
    ts must be rejected, even though seq 2 arrived second."""
    sid = "Q12"

    async def go():
        async with make_client() as c:
            await c.post("/decide", json=start(sid))
            t3 = asyncio.create_task(c.post("/decide", json=login(sid, 3)))
            await asyncio.sleep(0.05)                    # seq 3 buffered (ts 23:03)
            bad2 = login(sid, 2)
            bad2["ts"] = "2026-12-10T23:04:00+06:00"     # later than seq 3
            bad2["received_at"] = bad2["ts"]
            r_bad = await c.post("/decide", json=bad2)
            assert (r_bad.status_code, r_bad.json()) == (400, {"error": "INVALID_FIELD"})
            assert not t3.done()                         # seq 3 still waiting
            assert sessions[sid].processing_log == [1]   # nothing changed
            assert 2 not in sessions[sid].slots          # seq 2 not consumed
            r2 = await c.post("/decide", json=login(sid, 2))   # valid seq 2
            r3 = await t3
            assert (r2.status_code, r3.status_code) == (200, 200)
            assert sessions[sid].processing_log == [1, 2, 3]
    asyncio.run(go())


def test_out_of_order_arrival_with_valid_ts_still_works():
    """Arrival order 4 then 3 is fine when ts follows seq order (Night 0 shape)."""
    sid = "Q13"

    async def go():
        async with make_client() as c:
            await c.post("/decide", json=start(sid))
            await c.post("/decide", json=login(sid, 2))
            t4 = asyncio.create_task(c.post("/decide", json=login(sid, 4)))
            await asyncio.sleep(0.05)
            r3 = await c.post("/decide", json=login(sid, 3))
            r4 = await t4
            assert (r3.status_code, r4.status_code) == (200, 200)
            assert sessions[sid].processing_log == [1, 2, 3, 4]
    asyncio.run(go())