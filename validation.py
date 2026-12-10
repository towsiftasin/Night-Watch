"""Phase 1 - request validation (Problem Statement sections 7 and 8.4).

validate_event(raw_body) either returns the parsed event (a dict) or raises
Reject(status, code). Nothing here touches any session state.
"""

import json
import re
from datetime import datetime


class Reject(Exception):
    """A request that must be answered with an error: status + code."""

    def __init__(self, status, code):
        super().__init__(code)
        self.status = status
        self.code = code


# ASSUMPTION (not confirmed as an official requirement):
# the timestamp consistency rules are enforced as 400 INVALID_FIELD:
#   (1) received_at must not be earlier than ts   (checked here, per event)
#   (2) ts must strictly increase with seq        (checked in sequencer.py)
# Set to False to switch both checks off.
ENFORCE_TIMESTAMP_ORDER = True

EVENT_TYPES = (
    "SESSION_START", "SESSION_END", "RULES_UPDATE",
    "SALARY_CREDIT", "REMITTANCE_IN",
    "TRANSFER", "MFS_CASHOUT", "CARD_TXN", "BILL_PAY",
    "LOGIN", "DEVICE_CHANGE", "SIM_SWAP", "PASSWORD_RESET",
    "BENEFICIARY_ADD", "ANALYST_VERDICT",
)

# Every event type with an account_id (money-in and money-out).
MONEY_TYPES = (
    "SALARY_CREDIT", "REMITTANCE_IN",
    "TRANSFER", "MFS_CASHOUT", "CARD_TXN", "BILL_PAY",
)

# ---------------------------------------------------------------- checkers
TS_RE = re.compile(r"^\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}\+06:00$")


def is_int(v):  # JSON booleans are NOT numbers
    return isinstance(v, int) and not isinstance(v, bool)


def is_pos_int(v):
    return is_int(v) and v > 0


def is_str(v):
    return isinstance(v, str)


def is_bool(v):
    return isinstance(v, bool)


def is_obj(v):
    return isinstance(v, dict)


def is_list(v):
    return isinstance(v, list)


def is_ts(v):
    """YYYY-MM-DDTHH:MM:SS+06:00, and a real date/time."""
    if not isinstance(v, str) or not TS_RE.match(v):
        return False
    try:
        datetime.fromisoformat(v)
        return True
    except ValueError:
        return False


def parse_ts(v):
    """Turn an already-validated timestamp string into a timezone-aware datetime."""
    return datetime.fromisoformat(v)


def is_date(v):
    """YYYY-MM-DD, and a real date."""
    if not isinstance(v, str) or not re.match(r"^\d{4}-\d{2}-\d{2}$", v):
        return False
    try:
        datetime.strptime(v, "%Y-%m-%d")
        return True
    except ValueError:
        return False


def one_of(*values):
    return lambda v: isinstance(v, str) and v in values


# counterparty.first_seen: the KEY is required, the value may be null.
NULLABLE_DATE = object()

# ------------------------------------------------------- field tables
# (name, checker). A checker that is a list means "nested block with
# these fields".
CUSTOMER_FIELDS = [
    ("id", is_str),
    ("segment", one_of("STUDENT", "SALARIED", "BUSINESS", "ELDERLY",
                       "EXPAT_FAMILY", "GENERAL")),
    ("age_band", one_of("18-25", "26-35", "36-45", "46-59", "60+")),
    ("account_age_days", is_int),
    ("last_active_days", is_int),
    ("avg_monthly_out", is_int),
    ("home_geo", is_str),
]
COUNTERPARTY_FIELDS = [
    ("account_id", is_str), ("bank", is_str), ("name", is_str),
    ("first_seen", NULLABLE_DATE),
]
BENEFICIARY_FIELDS = [("account_id", is_str), ("bank", is_str), ("name", is_str)]
MERCHANT_FIELDS = [("id", is_str), ("category", is_str), ("country", is_str)]
ACCOUNT_FIELDS = [("account_id", is_str), ("customer_id", is_str), ("balance", is_int)]
CONFIG_FIELDS = [
    ("night_start", is_ts), ("night_end", is_ts),
    ("hold_capacity_per_hour", is_int), ("gap_timeout_ms", is_int),
    ("accounts", is_list), ("rules", is_obj),
]

EVENT_FIELDS = {
    "ANALYST_VERDICT": [("ref_seq", is_pos_int),
                        ("verdict", one_of("FRAUD", "LEGIT"))],
    "BENEFICIARY_ADD": [("customer", CUSTOMER_FIELDS),
                        ("beneficiary", BENEFICIARY_FIELDS)],
    "BILL_PAY": [("customer", CUSTOMER_FIELDS), ("account_id", is_str),
                 ("amount", is_pos_int), ("biller_category", is_str)],
    "CARD_TXN": [("customer", CUSTOMER_FIELDS), ("account_id", is_str),
                 ("amount", is_pos_int), ("card_id", is_str),
                 ("merchant", MERCHANT_FIELDS),
                 ("entry_mode", one_of("ONLINE", "POS"))],
    "DEVICE_CHANGE": [("customer", CUSTOMER_FIELDS),
                      ("old_device_id", is_str), ("new_device_id", is_str)],
    "LOGIN": [("customer", CUSTOMER_FIELDS), ("device_id", is_str),
              ("geo", is_str), ("success", is_bool)],
    "MFS_CASHOUT": [("customer", CUSTOMER_FIELDS), ("account_id", is_str),
                    ("amount", is_pos_int), ("agent_id", is_str),
                    ("geo", is_str)],                      # memo optional
    "PASSWORD_RESET": [("customer", CUSTOMER_FIELDS),
                       ("device_id", is_str), ("method", is_str)],
    "REMITTANCE_IN": [("customer", CUSTOMER_FIELDS), ("account_id", is_str),
                      ("amount", is_pos_int), ("source_country", is_str)],
    "RULES_UPDATE": [("rules", is_obj)],
    "SALARY_CREDIT": [("customer", CUSTOMER_FIELDS), ("account_id", is_str),
                      ("amount", is_pos_int), ("source", is_str)],
    "SESSION_END": [],
    "SESSION_START": [("config", CONFIG_FIELDS)],
    "SIM_SWAP": [("customer", CUSTOMER_FIELDS)],
    "TRANSFER": [("customer", CUSTOMER_FIELDS), ("account_id", is_str),
                 ("amount", is_pos_int),
                 ("rail", one_of("NPSB", "BEFTN", "RTGS", "INTERNAL")),
                 ("device_id", is_str), ("geo", is_str),
                 ("counterparty", COUNTERPARTY_FIELDS)],  # memo optional
}


# ---------------------------------------------------------------- helpers
def _require(obj, name, check):
    """Field must be present and non-null (MISSING_FIELD) and valid (INVALID_FIELD)."""
    if name not in obj or obj[name] is None:
        raise Reject(400, "MISSING_FIELD")
    if not check(obj[name]):
        raise Reject(400, "INVALID_FIELD")
    return obj[name]


def _check_fields(obj, fields):
    for name, check in fields:
        if check is NULLABLE_DATE:
            if name not in obj:
                raise Reject(400, "MISSING_FIELD")
            if obj[name] is not None and not is_date(obj[name]):
                raise Reject(400, "INVALID_FIELD")
        elif isinstance(check, list):
            _check_fields(_require(obj, name, is_obj), check)
        else:
            _require(obj, name, check)


# ------------------------------------------------------------ main entry
def validate_event(raw):
    """Parse and validate one request body. Returns the event dict or raises Reject."""
    try:
        event = json.loads(raw)
    except (ValueError, UnicodeDecodeError):
        raise Reject(400, "MALFORMED_JSON")
    if not isinstance(event, dict):
        raise Reject(400, "MALFORMED_JSON")

    # Envelope (section 7.2)
    _require(event, "session_id", is_str)
    _require(event, "seq", is_pos_int)
    etype = _require(event, "type", is_str)
    if etype not in EVENT_TYPES:
        raise Reject(400, "UNKNOWN_TYPE")
    _require(event, "ts", is_ts)
    _require(event, "received_at", is_ts)

    # ASSUMPTION: received_at must never be earlier than ts.
    # This looks at this one event only, so it touches no session state.
    if ENFORCE_TIMESTAMP_ORDER:
        if parse_ts(event["received_at"]) < parse_ts(event["ts"]):
            raise Reject(400, "INVALID_FIELD")

    # Fields of this type (section 7.3)
    _check_fields(event, EVENT_FIELDS[etype])

    # memo is optional and may be null, but if it is there it must be text.
    if etype in ("TRANSFER", "MFS_CASHOUT"):
        memo = event.get("memo")
        if memo is not None and not is_str(memo):
            raise Reject(400, "INVALID_FIELD")

    if etype == "SESSION_START":
        if event["seq"] != 1:  # assumption A4
            raise Reject(400, "INVALID_FIELD")
        for acct in event["config"]["accounts"]:
            if not is_obj(acct):
                raise Reject(400, "INVALID_FIELD")
            _check_fields(acct, ACCOUNT_FIELDS)

    return event


def check_known_accounts(event, account_ids):
    """UNKNOWN_ACCOUNT: money event's account, or INTERNAL counterparty."""
    if event["type"] not in MONEY_TYPES:
        return
    if event["account_id"] not in account_ids:
        raise Reject(400, "UNKNOWN_ACCOUNT")
    if event["type"] == "TRANSFER" and event["rail"] == "INTERNAL":
        if event["counterparty"]["account_id"] not in account_ids:
            raise Reject(400, "UNKNOWN_ACCOUNT")