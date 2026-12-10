import asyncio
import httpx

from main import app

CUSTOMER = {
    "id": "C-1", "segment": "SALARIED", "age_band": "26-35",
    "account_age_days": 100, "last_active_days": 1,
    "avg_monthly_out": 30000, "home_geo": "Rajshahi",
}
ACCOUNTS = [
    {"account_id": "A-1", "customer_id": "C-1", "balance": 1000},
    {"account_id": "A-2", "customer_id": "C-2", "balance": 500},
]
ACK = {"decision": "ACK", "reason_codes": ["NONE"], "matched_rules": [], "actions": []}


def make_client():
    return httpx.AsyncClient(transport=httpx.ASGITransport(app=app),
                             base_url="http://test")


def _ts(n):
    return f"2026-12-10T23:{n:02d}:00+06:00"


def _env(sid, seq, typ):
    return {"session_id": sid, "seq": seq, "type": typ, "ts": _ts(seq), "received_at": _ts(seq)}


def start(sid, gap_ms=1500, accounts=None):
    ev = _env(sid, 1, "SESSION_START")
    ev["config"] = {
        "night_start": "2026-12-10T22:30:00+06:00",
        "night_end": "2026-12-11T04:00:00+06:00",
        "hold_capacity_per_hour": 5,
        "gap_timeout_ms": gap_ms,
        "accounts": accounts if accounts is not None else ACCOUNTS,
        "rules": {"version": "R-1", "default": {"decision": "APPROVE", "reason": "NONE"}, "rules": []},
    }
    return ev


def login(sid, seq, success=False):
    ev = _env(sid, seq, "LOGIN")
    ev.update(customer=CUSTOMER, device_id="D-1", geo="Dhaka", success=success)
    return ev


def salary(sid, seq, account_id="A-1", amount=100):
    ev = _env(sid, seq, "SALARY_CREDIT")
    ev.update(customer=CUSTOMER, account_id=account_id, amount=amount, source="ACME")
    return ev


def internal_transfer(sid, seq, counterparty="A-2"):
    ev = _env(sid, seq, "TRANSFER")
    ev.update(customer=CUSTOMER, account_id="A-1", amount=10, rail="INTERNAL",
              device_id="D-1", geo="Dhaka",
              counterparty={"account_id": counterparty, "bank": "Byte City Bank",
                            "name": "X", "first_seen": None})
    return ev


def call_seq(*payloads):
    """Post payloads one after another. dict -> JSON, bytes -> raw body."""
    async def go():
        async with make_client() as c:
            out = []
            for p in payloads:
                if isinstance(p, dict):
                    r = await c.post("/decide", json=p)
                else:
                    r = await c.post("/decide", content=p)
                out.append((r.status_code, r.json()))
            return out
    return asyncio.run(go())