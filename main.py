"""Night Watch - Phase 1: validation + session sequencing.

/health is final. /decide validates, sequences, and calls a TEMPORARY
processing stub (processor.py). No banking or rules exist yet.
"""

from fastapi import FastAPI, Request
from fastapi.responses import JSONResponse

from validation import Reject, validate_event, check_known_accounts
from session import sessions, create_session
from sequencer import submit

app = FastAPI(title="Night Watch")


@app.get("/health")
def health():
    return JSONResponse(status_code=200, content={"status": "ok"})


async def handle_decide(raw):
    """Connects the modules. Returns (status, body)."""
    try:
        event = validate_event(raw)                       # 400s, no state touched
        session = sessions.get(event["session_id"])
        if event["type"] == "SESSION_START":
            if session is None:
                session = create_session(event)
        else:
            if session is None:
                raise Reject(400, "UNKNOWN_SESSION")
            check_known_accounts(event, session.account_ids)
    except Reject as r:
        return r.status, {"error": r.code}
    return await submit(session, event)


@app.post("/decide")
async def decide(request: Request):
    # Read the raw body ourselves so FastAPI never sends its own 422.
    status, body = await handle_decide(await request.body())
    return JSONResponse(status_code=status, content=body)