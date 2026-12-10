"""TEMPORARY Phase 1 stub.

There is NO banking, NO ledger, NO rules here. Every event that reaches its
turn just gets the plain ACK. This is NOT the correct response for money
events; Phase 2+ replaces this file's logic.
"""


def process_event(session, event):
    """Called exactly once per seq, in seq order. Returns (status, body)."""
    session.processing_log.append(event["seq"])   # lets tests see the order
    return 200, {
        "decision": "ACK",
        "reason_codes": ["NONE"],
        "matched_rules": [],
        "actions": [],
    }