"""Phase 1 - per-night state, kept in memory. One Session per session_id."""

import asyncio
from dataclasses import dataclass, field
from typing import Optional


@dataclass
class Slot:
    """One received (valid) event waiting for, or holding, its response."""
    seq: int
    key: str                    # canonical payload (without received_at)
    event: dict
    future: asyncio.Future      # resolves to (status, body)


@dataclass
class Session:
    session_id: str
    config: dict
    gap_timeout_ms: int
    account_ids: set
    next_seq: int = 1                                   # next seq to process
    slots: dict = field(default_factory=dict)           # seq -> Slot
    given_up: set = field(default_factory=set)          # abandoned seqs
    gap_target: Optional[int] = None                    # seq a timer is waiting for
    processing_log: list = field(default_factory=list)  # test aid: order processed


# session_id -> Session. Each night is fully separate.
sessions = {}


def create_session(start_event):
    """Create the night from a valid SESSION_START event."""
    config = start_event["config"]
    s = Session(
        session_id=start_event["session_id"],
        config=config,
        gap_timeout_ms=config["gap_timeout_ms"],
        account_ids={a["account_id"] for a in config["accounts"]},
    )
    sessions[s.session_id] = s
    return s