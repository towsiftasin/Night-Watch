"""Replays the official Night 0 file as the grader would (waves[].order).

Phase 1 only checks statuses, the processing ORDER, and that non-money
events get the plain ACK. It does NOT check the transfer decision (HOLD),
because there is no rule engine yet.
"""

import asyncio
import json
import pathlib

import pytest

from session import sessions
from tests.helpers import make_client

NIGHT0 = pathlib.Path(__file__).parent / "data" / "Night_Watch_Night_0.json"


def build_steps(night):
    deliveries = night["deliveries"]
    ooo_waves = [w for w in night["waves"] if w["kind"] == "ooo"]
    steps, emitted = [], set()
    for d in deliveries:
        if d["wave"] == "ooo":
            b = d["block"]
            if b in emitted:
                continue
            emitted.add(b)
            group = [x for x in deliveries if x["wave"] == "ooo" and x["block"] == b]
            order = ooo_waves[b]["order"]                 # e.g. [4, 3]
            group.sort(key=lambda x: order.index(x["event"]["seq"]))
            steps.append(group)
        else:
            steps.append([d])
    return steps


@pytest.mark.skipif(not NIGHT0.exists(), reason="copy Night 0 JSON into tests/data/")
def test_night0_replay():
    night = json.loads(NIGHT0.read_text(encoding="utf-8"))
    sid = night["deliveries"][0]["event"]["session_id"]

    async def go():
        async with make_client() as c:
            for step in build_steps(night):
                tasks = []
                for d in step:
                    tasks.append(asyncio.create_task(c.post("/decide", json=d["event"])))
                    await asyncio.sleep(0.02)             # small stagger inside a wave
                responses = await asyncio.gather(*tasks)
                for d, r in zip(step, responses):
                    assert r.status_code == d["status"]
                    if d["body"]["decision"] == "ACK":    # non-money: exact match
                        assert r.json() == d["body"]
        all_seqs = sorted(d["event"]["seq"] for d in night["deliveries"])
        assert sessions[sid].processing_log == all_seqs   # processed in seq order
    asyncio.run(go())