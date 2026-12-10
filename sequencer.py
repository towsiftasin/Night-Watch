"""Phase 1 - ordering, duplicates, stale events and gap timeouts.

LOCKING: there are no locks on purpose. asyncio runs one thing at a time, and
every function that changes session state below has NO `await` inside, so it
cannot be interrupted halfway. A request that must wait for a missing event
only awaits a Future, which blocks nothing else.

ASSUMPTIONS (the official documents are not confirmed to say these, so they
are our own choices and are documented here on purpose):
  A1. received_at is ignored when deciding whether two events with the same
      seq are "the same payload". Nothing in the rules uses received_at.
  A2. The gap timer starts when an event is first buffered behind a gap.
  A9. ts must strictly increase with seq. It is checked against the nearest
      lower and nearest higher seq already received for that night, in SEQ
      order (never arrival order). A violation is 400 INVALID_FIELD and
      changes no state: no slot is created, so the seq is not consumed.
      Controlled by validation.ENFORCE_TIMESTAMP_ORDER.
"""

import asyncio
import json
import logging

from processor import process_event
from validation import ENFORCE_TIMESTAMP_ORDER, parse_ts

log = logging.getLogger("nightwatch")
_background = set()   # keeps timer tasks alive until they finish


def _canonical(event):
    """Payload fingerprint. received_at is ignored (assumption A1)."""
    body = {k: v for k, v in event.items() if k != "received_at"}
    return json.dumps(body, sort_keys=True, separators=(",", ":"), ensure_ascii=False)


def _ts_in_seq_order(session, seq, ts_text):
    """Assumption A9: is this ts strictly between its seq neighbours' ts values?

    Neighbours are every valid event already received (processed or still
    waiting in the buffer). Events given up as missing have no ts, so they
    are simply not neighbours. No await, no state change.
    """
    ts = parse_ts(ts_text)
    lower = [s for s in session.slots if s < seq]
    higher = [s for s in session.slots if s > seq]
    if lower:
        prev_ts = parse_ts(session.slots[max(lower)].event["ts"])
        if not prev_ts < ts:
            return False
    if higher:
        next_ts = parse_ts(session.slots[min(higher)].event["ts"])
        if not ts < next_ts:
            return False
    return True


async def submit(session, event):
    """Entry point for a VALID event of a known session. Returns (status, body)."""
    from session import Slot  # local import keeps module dependencies obvious

    seq = event["seq"]
    key = _canonical(event)

    slot = session.slots.get(seq)
    if slot is not None:                              # seen this seq before
        if slot.key != key:
            return 409, {"error": "PAYLOAD_MISMATCH"}
        return await _wait(slot)                      # duplicate: same response

    if seq < session.next_seq:                        # slot was given up
        return 409, {"error": "STALE_SEQ"}

    # New seq. Check ts order BEFORE creating the slot so a rejected event
    # leaves the night completely unchanged (assumption A9).
    if ENFORCE_TIMESTAMP_ORDER and not _ts_in_seq_order(session, seq, event["ts"]):
        return 400, {"error": "INVALID_FIELD"}

    slot = Slot(seq, key, event, asyncio.get_running_loop().create_future())
    session.slots[seq] = slot
    _advance(session)
    _ensure_gap_timer(session)
    return await _wait(slot)


async def _wait(slot):
    # shield: if one client disconnects, the shared future must not be cancelled.
    return await asyncio.shield(slot.future)


def _advance(session):
    """Process every consecutive slot starting at next_seq. No awaits inside."""
    while session.next_seq in session.slots:
        slot = session.slots[session.next_seq]
        try:
            response = process_event(session, slot.event)
        except Exception:
            log.exception("processing failed for seq %s", slot.seq)
            response = (500, {"error": "INTERNAL_ERROR"})
        slot.future.set_result(response)
        session.next_seq += 1


def _ensure_gap_timer(session):
    """If events are buffered behind a missing seq, make sure a timer runs for it."""
    waiting = any(s > session.next_seq for s in session.slots)
    if not waiting or session.gap_target == session.next_seq:
        return
    session.gap_target = session.next_seq
    task = asyncio.create_task(_gap_timer(session, session.next_seq))
    _background.add(task)
    task.add_done_callback(_background.discard)


async def _gap_timer(session, missing):
    await asyncio.sleep(session.gap_timeout_ms / 1000)
    if session.next_seq != missing:          # it arrived (or was handled) meanwhile
        return
    later = [s for s in session.slots if s > missing]
    if not later:
        session.gap_target = None
        return
    first_present = min(later)
    # Give up every missing seq below the lowest buffered event (assumption A2).
    session.given_up.update(range(missing, first_present))
    session.next_seq = first_present
    session.gap_target = None
    _advance(session)
    _ensure_gap_timer(session)