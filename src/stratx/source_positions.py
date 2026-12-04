import datetime
import math


class SourcePositions:
    """Track intraday positions from one CTCL trade file in fill order."""

    def __init__(self, exchange, source_id, strategies, normalize_expiry, log):
        self.exchange = exchange
        self.source_id = source_id
        self.strategies = strategies
        self.normalize_expiry = normalize_expiry
        self.log = log
        self.frame = None
        self.positions = {}

    def add_fills(self, frame, first_new_row):
        """Return exit quantities by row index for the rows being copied."""
        start = 0 if self.frame is None else len(self.frame)
        if self.frame is not None and not self.has_same_history(frame.iloc[:start]):
            self.log(f"STRATX_SOURCE_POSITION_UNAVAILABLE | exchange={self.exchange} | reason=history_changed")
            return {}
        if frame.attrs.get("bad_source_rows"):
            self.log(f"STRATX_SOURCE_POSITION_UNAVAILABLE | exchange={self.exchange} | reason=malformed_history")
            return {}

        today = datetime.date.today()
        positions = self.positions.copy()
        exits = {}
        for index, row in enumerate(frame.iloc[start:].itertuples(index=False, name=None), start):
            try:
                fill = self.source_fill(row, today)
            except (IndexError, TypeError, ValueError, OverflowError) as error:
                self.log(f"STRATX_SOURCE_POSITION_UNAVAILABLE | exchange={self.exchange} | row={index + 1} | error={error}")
                return {}
            if fill is None:
                continue

            contract, signed_qty = fill
            before = positions.get(contract, 0)
            if index >= first_new_row and before * signed_qty < 0:
                exits[index] = min(abs(before), abs(signed_qty))
            positions[contract] = before + signed_qty

        self.frame = frame
        self.positions = positions
        return exits

    def has_same_history(self, prefix):
        if self.frame.equals(prefix):
            return True
        if (not self.frame.index.equals(prefix.index) or not self.frame.columns.equals(prefix.columns)
                or self.frame.dtypes.equals(prefix.dtypes)):
            return False

        # A blank field in a new fill can change pandas' inferred dtype for the whole column.
        same_values = self.frame.eq(prefix) | (self.frame.isna() & prefix.isna())
        return same_values.fillna(False).to_numpy().all()

    def source_fill(self, row, today):
        if self.exchange == "NSE":
            source_id, strategy = row[27], row[26]
        else:
            source_id, strategy = row[-1], row[-2]
        if str(source_id).strip().upper() != self.source_id or str(strategy).strip().upper() not in self.strategies:
            return None

        if self.exchange == "NSE":
            if str(row[2]).strip().upper() != "OPTIDX" or str(row[3]).strip().upper() != "NIFTY":
                return None
            trade_date = datetime.datetime.strptime(str(row[25]).strip(), "%d %b %Y %H:%M:%S").date()
            if trade_date != today:
                return None
            expiry = self.normalize_expiry(row[4])
            strike = float(row[5])
            right = str(row[6]).strip().upper()
            if not expiry or not math.isfinite(strike) or strike <= 0 or right not in ("CE", "PE"):
                raise ValueError("invalid NIFTY contract")
            contract = (expiry, strike, right)
            side, quantity = float(row[13]), row[14]
            sides = {1: 1, 2: -1}
        else:
            if "OPT" not in str(row[17]).strip().upper() or not str(row[5]).strip().upper().startswith("SENSEX"):
                return None
            trade_date = datetime.datetime.strptime(str(row[14]).strip(), "%d/%m/%Y").date()
            if trade_date != today:
                return None
            instrument_id = float(row[4])
            if not instrument_id.is_integer() or instrument_id <= 0:
                raise ValueError("invalid SENSEX instrument ID")
            contract = int(instrument_id)
            side, quantity = str(row[6]).strip().upper(), row[7]
            sides = {"B": 1, "S": -1}

        quantity = float(quantity)
        if not quantity.is_integer() or quantity <= 0 or side not in sides:
            raise ValueError("invalid source fill side or quantity")
        return contract, sides[side] * int(quantity)
