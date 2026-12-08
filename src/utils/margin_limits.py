from decimal import Decimal, ROUND_DOWN, localcontext
import re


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
        raise ValueError("Total margin must be finite and non-negative")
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


def format_net_limits(limits):
    return " | ".join(f"{bucket}=-{negative} to +{positive}" for bucket, (positive, negative) in limits.items())
