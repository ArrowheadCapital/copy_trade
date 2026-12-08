from decimal import Decimal, DecimalException, InvalidOperation, ROUND_DOWN, localcontext
import re
import time

import requests

from src.utils.async_logger import printt


RUPEES_PER_CRORE = Decimal("10000000")
NET_LIMITS_PER_CRORE = {
    "NIFTY": {
        "positive": 1_000,
        "negative": 3_770,
    },
    "SENSEX": {
        "positive": 340,
        "negative": 1_300,
    },
}
MANUAL_MARGIN_AMOUNT = re.compile(
    r"(?:[0-9]+|[0-9]{1,3}(?:,[0-9]{3})+|[0-9]{1,2}(?:,[0-9]{2})*,[0-9]{3})(?:\.[0-9]{1,2})?"
)


def parse_manual_margin(value):
    amount = value.strip().removeprefix("₹").strip()
    if not MANUAL_MARGIN_AMOUNT.fullmatch(amount):
        raise ValueError("Enter a non-negative rupee amount, for example 48,74,123.")
    return Decimal(amount.replace(",", ""))


def calculate_margin_net_limits(total_margin):
    if not total_margin.is_finite() or total_margin < 0:
        raise ValueError("GreekSoft total margin must be finite and non-negative")
    with localcontext() as context:
        context.prec = max(context.prec, total_margin.adjusted() + 8, len(total_margin.as_tuple().digits) + 8)
        account_size_in_crores = (total_margin / RUPEES_PER_CRORE).quantize(Decimal("0.01"), rounding=ROUND_DOWN)
        limits = {
            f"{symbol}_{right}": (
                int(baseline["positive"] * account_size_in_crores),
                int(baseline["negative"] * account_size_in_crores),
            )
            for symbol, baseline in NET_LIMITS_PER_CRORE.items()
            for right in ("CE", "PE")
        }
    return account_size_in_crores, limits


def post_greek_json(base_url, endpoint, session_token, request):
    url = f"{base_url.rstrip('/')}/{endpoint}"
    max_attempts = 3 if endpoint == "MarginDetailRequest" else 1
    for attempt in range(1, max_attempts + 1):
        try:
            reply = requests.post(
                url, json={"request": request}, headers={"Authorization": session_token, "charset": "utf-8"},
                timeout=10, allow_redirects=False,
            )
        except requests.RequestException as error:
            if attempt < max_attempts and isinstance(error, requests.exceptions.ConnectTimeout):
                printt(f"GREEK_MARGIN_FETCH_RETRY | endpoint={endpoint} | reason=ConnectTimeout | attempt={attempt + 1}/{max_attempts} | delay_s=1")
                time.sleep(1)
                continue
            raise RuntimeError(f"GreekSoft {endpoint} failed ({type(error).__name__})") from None
        break
    if reply.status_code != 200:
        raise RuntimeError(f"GreekSoft {endpoint} returned HTTP {reply.status_code}")

    try:
        payload = reply.json(parse_float=Decimal)
    except ValueError:
        raise ValueError(f"GreekSoft {endpoint} response is not valid JSON") from None
    response = payload.get("response") if isinstance(payload, dict) else None
    if not isinstance(response, dict):
        raise ValueError(f"GreekSoft {endpoint} response is missing its envelope")
    return response


def fetch_margin_net_limits(base_url, account_id, gcid, session_token):
    """Start a portfolio session and fetch total margin directly from GreekSoft."""
    login = post_greek_json(base_url, "getSessionId", session_token, {
        "svcName": "getSessionId",
        "svcGroup": "Login",
        "data": {
            "pan_dob": "01/01/1901", "deviceId": "4f89423bab1280c9", "gscid": account_id,
            "deviceDetails": "", "deviceType": " ", "transPass": " ", "userType": "Customer",
            "brokerid": "1", "passType": "1", "version_no": "", "encryptionType": " ",
        },
    })
    if str(login.get("infoID")) != "0":
        raise ValueError("GreekSoft getSessionId response has a missing or unsuccessful infoID")
    session_id = login.get("sessionId")
    if not isinstance(session_id, str) or session_id.strip().lower() in ("", "none", "<nil>", "null"):
        raise ValueError("GreekSoft getSessionId did not return a session ID")
    session_id = session_id.strip()

    response = post_greek_json(base_url, "MarginDetailRequest", session_token, {
        "FormFactor": "M",
        "data": {"gcid": gcid, "sessionId": session_id, "segment": 0, "exchange_type": "-1"},
        "svcGroup": "portfolio",
        "svcVersion": "1.0.0",
        "streaming_type": "MarginDetailRequest",
        "request_type": "subscribe",
    })
    if str(response.get("infoID")) != "0":
        raise ValueError("GreekSoft margin response has a missing or unsuccessful infoID")
    data = response.get("data")
    if not isinstance(data, dict):
        raise ValueError("GreekSoft margin response has no data object")

    amounts = []
    for field in ("availFund", "collateralVal"):
        try:
            amount = Decimal(str(data.get(field)))
        except InvalidOperation:
            raise ValueError(f"GreekSoft margin field {field} is missing or invalid") from None
        if not amount.is_finite():
            raise ValueError(f"GreekSoft margin field {field} must be finite")
        amounts.append(amount)

    try:
        with localcontext() as context:
            # Retain the response precision through the addition and the margin haircut.
            context.prec = max(context.prec, max(value.adjusted() for value in amounts)
                               - min(value.as_tuple().exponent for value in amounts) + 4)
            total_margin = sum(amounts) * Decimal("0.99")
        account_size_in_crores, limits = calculate_margin_net_limits(total_margin)
    except DecimalException:
        raise ValueError("GreekSoft margin amounts are outside the supported numeric range") from None
    return total_margin, account_size_in_crores, limits
