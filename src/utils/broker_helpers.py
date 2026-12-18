from decimal import Decimal, InvalidOperation

from src.utils.async_logger import createLogFile as async_create_log_file
from src.utils.async_logger import printt as async_printt


STRIKE_OFFSETS = {"Same Strike": 0, "1 Strike Far": 1, "1 Strike Near": -1}
OPTION_STRIKE_STEPS = {"NIFTY": 50, "SENSEX": 100}


def parse_copy_multiplier(value):
    """Validate a configured multiplier and retain its decimal value."""
    try:
        multiplier = Decimal(str(value).strip())
    except InvalidOperation as error:
        raise ValueError("multiplier must be a positive finite number") from error
    if not multiplier.is_finite() or multiplier <= 0:
        raise ValueError("multiplier must be a positive finite number")
    return multiplier


def scale_copy_quantity(quantity, multiplier, lot_size):
    """Scale signed units and discard any remainder smaller than one destination lot."""
    lot = Decimal(str(lot_size))
    if not lot.is_finite() or lot <= 0 or lot != lot.to_integral_value():
        raise ValueError("destination lot size must be a positive integer")
    return int(Decimal(str(quantity)) * multiplier // lot) * int(lot)


def shift_option_strike(symbol, right, strike, offset):
    step = OPTION_STRIKE_STEPS.get(str(symbol).strip().upper())
    option_type = str(right).strip().upper()
    if step is None or option_type not in ("CE", "PE"):
        return None
    shift = int(offset) * step
    return float(strike) + shift if option_type == "CE" else float(strike) - shift


def printt(*args, **kwargs):
    async_printt(*args, **kwargs)


def saveInLogFile(*args, **kwargs):
    async_printt(*args, **kwargs)


def createLogFile():
    async_create_log_file()


def round_to_tick(price: float, tick: float) -> float:
    return round(tick * round(price / tick), 2)


def adjust_price_to_tick(price, tick_size, side, market_order_offset):
    offset = price * (market_order_offset / 100)

    if price <= 50:
        offset = market_order_offset

    if side == "BUY":
        price += offset
    else:
        price = max(tick_size, price - offset)

    return round_to_tick(price, tick_size)
