import datetime
import time
from bisect import bisect_left

from src.utils.broker_helpers import printt, round_to_tick
from src.utils.fetch_circuit import CIRCUIT_MAX_AGE_SECONDS, get_circuit_limits, get_ltp_avg, get_ter_limits


today_expiry_token = datetime.date.today().strftime("%d%b%y").upper()
redis_ltp_avg_cache = {}
redis_ltp_avg_cache_ttl = 0.2


class RedisOptionExpiries:
    """Cache the two nearest option expiries for each Redis-priced index."""

    def __init__(self, contracts):
        expiries = {"NIFTY": set(), "SENSEX": set()}
        for symbol, expiry in contracts:
            if (symbol in expiries and isinstance(expiry, str)
                    and len(expiry) == 8 and expiry.isascii() and expiry.isdecimal()):
                expiries[symbol].add(expiry)
        self.expiries = {symbol: sorted(dates) for symbol, dates in expiries.items()}
        self.window = (None, {})

    def _nearest_expiries(self, symbol, expiry):
        if (symbol not in self.expiries or not isinstance(expiry, str)
                or len(expiry) != 8 or not expiry.isascii() or not expiry.isdecimal()):
            return ()

        today = datetime.date.today()
        window_date, nearest_dates = self.window
        if window_date != today:
            today_key = today.strftime("%Y%m%d")
            nearest_dates = {}
            for underlying, dates in self.expiries.items():
                first = bisect_left(dates, today_key)
                nearest_dates[underlying] = dates[first:first + 2]
            self.window = (today, nearest_dates)

        return nearest_dates[symbol]

    def is_beyond_window(self, symbol, expiry):
        dates = self._nearest_expiries(symbol, expiry)
        return len(dates) == 2 and expiry > dates[1]

    def should_check_circuit(self, symbol, expiry):
        """Redis publishes circuit data for the nearest unexpired contract date."""
        dates = self._nearest_expiries(symbol, expiry)
        return not dates or expiry == dates[0]


def apply_circuit_clamp(price, cache_symbol):
    try:
        if not cache_symbol:
            return price

        limits = get_circuit_limits(cache_symbol)
        if not limits:
            return price

        if time.time() - limits["tick_timestamp"] > CIRCUIT_MAX_AGE_SECONDS:
            return price

        uc = limits["UC"]
        lc = limits["LC"]
        if price > uc:
            return uc
        if price < lc:
            return lc
        return price
    except Exception as e:
        printt(f"Error in apply_circuit_clamp: {e}")
        return price


def apply_ter_clamp(price, ltp, cache_symbol, zero_if_ltp_outside_ter=False):
    try:
        if not cache_symbol:
            return price

        limits = get_ter_limits(cache_symbol)
        if not limits:
            return price

        low_price = float(limits["TER_low_price"])
        high_price = float(limits["TER_high_price"])
        ltp = float(ltp)

        if ltp < low_price or ltp > high_price:
            printt(f"TER_LTP_OUTSIDE_RANGE | symbol={cache_symbol} | ltp={ltp} | low={low_price} | high={high_price}")
            return 0 if zero_if_ltp_outside_ter else price

        if price > high_price:
            return high_price
        if price < low_price:
            return low_price
        return price
    except Exception as e:
        printt(f"Error in apply_ter_clamp: {e}")
        return price


def build_cache_symbol(name, expiry, strike, right):
    try:
        strike_val = float(strike)
        if strike_val.is_integer():
            strike_str = str(int(strike_val))
        else:
            strike_str = str(strike).strip()
        return f"{str(name).strip().upper()}{str(expiry).strip().upper()}{strike_str}{str(right).strip().upper()}"
    except Exception:
        return None


def get_redis_ltp_avg(cache_symbol):
    try:
        tt0 = time.perf_counter()
        cache_key = str(cache_symbol).strip().upper()
        cached = redis_ltp_avg_cache.get(cache_key)
        if cached is not None:
            cached_at, cached_result = cached
            if tt0 - cached_at <= redis_ltp_avg_cache_ttl:
                return cached_result

        data = get_ltp_avg(cache_key)
        if not data:
            return 0, 0

        result = (data["ltp"], data["reference_price"])
        redis_ltp_avg_cache[cache_key] = (time.perf_counter(), result)
        return result
    except Exception as e:
        printt(f"Redis tick read error ({cache_symbol}): {e}")
        return 0, 0


def price_from_avg_ltp_or_fallback(
    side, tick_size, cache_symbol=None, zero_if_ltp_outside_ter=False, *,
    redis_expiries=None, underlying=None, expiry=None, buffer_percent=30,
):
    try:
        if cache_symbol:
            if redis_expiries is not None and redis_expiries.is_beyond_window(underlying, expiry):
                return 0
            ltp, reference_price = get_redis_ltp_avg(cache_symbol)

            if ltp == 0 and reference_price == 0:
                return 0

            if ltp is not None:
                cache_key = str(cache_symbol).strip().upper()
                is_bse_expiry = cache_key.startswith(("SENSEX", "BANKEX")) and today_expiry_token in cache_key
                buffer_rate = buffer_percent / 100
                base_minimum = 7.5 if is_bse_expiry else 15
                minimum_buffer = base_minimum * buffer_percent / 30

                def get_offset(value):
                    return max(value * buffer_rate, minimum_buffer)

                offset_ltp = get_offset(ltp)

                if reference_price is None:
                    if str(side).upper() == "BUY":
                        raw = ltp + offset_ltp
                    else:
                        raw = max(float(tick_size), ltp - offset_ltp)
                elif str(side).upper() == "BUY":
                    reference_price_calculated = reference_price + get_offset(reference_price)
                    raw = (ltp + offset_ltp) if (reference_price_calculated <= ltp) else reference_price_calculated
                else:
                    reference_price_calculated = reference_price - get_offset(reference_price)
                    raw = (ltp - offset_ltp) if (reference_price_calculated >= ltp) else reference_price_calculated
                    raw = max(float(tick_size), raw)

                price = round_to_tick(raw, float(tick_size))
                if price <= 0:
                    price = float(tick_size)
                if redis_expiries is None or redis_expiries.should_check_circuit(underlying, expiry):
                    price = apply_circuit_clamp(price, cache_symbol)
                price = apply_ter_clamp(price, ltp, cache_symbol, zero_if_ltp_outside_ter)
                return price

        return 0
    except Exception as e:
        printt(f"Error in price_from_avg_ltp_or_fallback: {e}")
        return 0
