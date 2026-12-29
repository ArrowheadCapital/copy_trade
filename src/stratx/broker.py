import json
import requests
import datetime
import os
import time
import uuid
import atexit
import pandas as pd
from io import StringIO
from functools import partial
import credentials as cre
import shared_config
import threading
from concurrent.futures import ThreadPoolExecutor
from collections import deque
from src.utils.fetch_circuit import get_underlying_ltp
from src.utils.broker_helpers import parse_copy_multiplier, printt, scale_copy_quantity, shift_option_strike
from src.utils.order_pricing import RedisOptionExpiries, build_cache_symbol, price_from_avg_ltp_or_fallback

urll = getattr(cre, "urll", None)
username = getattr(cre, "username", None)
pw = getattr(cre, "pw", None)
authurl = getattr(cre, "authurl", None)

niftyFreeze = shared_config.niftyFreeze
bnfFreeze = shared_config.bnfFreeze
sensexFreeze = shared_config.sensexFreeze
bankex = shared_config.bankex
midcpniftyFreeze = shared_config.midcpnifty
finniftyFreeze = shared_config.finnifty

iprocli = getattr(cre, "iprocli", None)
AccountNumber = getattr(cre, "AccountNumber", None)

# =========================== STRATX API ==================================

class StratX:

    stratx_reconciliation_enabled = False
    inst_df = None
    inst_df_lock = threading.Lock()
    tick_size_by_name = {}
    lot_size_by_name = {}
    bse_contract_by_exchange_id = {}
    option_description_by_key = {}
    option_lot_size_by_key = {}
    retry_instrument_by_key = {}
    redis_option_expiries = None
    expiry_yyyymmdd_cache = {}
    expiry_ddmmmyy_cache = {}
    expiry_cache_lock = threading.Lock()
    instrument_names_to_load = {"NIFTY", "SENSEX"}
    redis_underlying_ltp_cache = {}
    redis_underlying_ltp_cache_ttl = 0.2
    stratx_order_workers = 20
    stratx_request_timeout = 15
    stratx_http_max_attempts = 4
    stratx_http_retry_sleep = 0.3
    stratx_thread_local = threading.local()
    stratx_order_pool = ThreadPoolExecutor(
        max_workers=stratx_order_workers,
        thread_name_prefix="stratx_order"
    )
    retry_state_file = "state.json"
    retry_state_save_interval = 1
    max_orderbook_retries = 3
    retry_state_lock = threading.Lock()
    retry_state_save_lock = threading.Lock()
    retry_state_dirty = False
    retry_state_loaded = False
    retry_state_saver_started = False
    retry_state = {}
    future_root_ids = {}
    future_net_meta = {}
    net_state_file = "stratx_net_state.json"
    net_state_save_interval = 1
    net_state_save_lock = threading.Lock()
    net_state_dirty = False
    net_state_saver_started = False
    net_buckets = ("NIFTY_CE", "NIFTY_PE", "SENSEX_CE", "SENSEX_PE")
    net_lock = threading.Lock()
    net_position = {
        "NIFTY_CE": 0,
        "NIFTY_PE": 0,
        "SENSEX_CE": 0,
        "SENSEX_PE": 0,
    }
    net_released_roots = set()

    def __init__(self, strike_offset=0, *, margin_net_limits=None):
        self.strike_offset = strike_offset
        self.multiplier = parse_copy_multiplier(getattr(cre, "multiplier", None))
        self.margin_net_limits = margin_net_limits

    def get_stratx_session(self):
        try:
            session = getattr(StratX.stratx_thread_local, "session", None)
            if session is None:
                session = requests.Session()
                adapter = requests.adapters.HTTPAdapter(
                    pool_connections=10,
                    pool_maxsize=10,
                    pool_block=False,
                )
                session.mount("https://", adapter)
                session.mount("http://", adapter)
                StratX.stratx_thread_local.session = session
            return session
        except Exception as e:
            raise RuntimeError(f"Error creating StratX HTTP session: {e}")

    def reset_stratx_session(self):
        session = getattr(StratX.stratx_thread_local, "session", None)
        if session is not None:
            try:
                session.close()
            except Exception:
                pass
        StratX.stratx_thread_local.session = None

    def is_connection_reset_10054(self, error):
        if isinstance(error, ConnectionResetError):
            error_code = getattr(error, "winerror", None) or getattr(error, "errno", None)
            return error_code == 10054 or (error.args and error.args[0] == 10054)

        return any(
            self.is_connection_reset_10054(arg)
            for arg in getattr(error, "args", ())
            if isinstance(arg, BaseException)
        )

    def warmup_single_stratx_session(self, worker_index, url, headers, payload):
        try:
            session = self.get_stratx_session()
            start_ts = time.perf_counter()
            response = session.post(
                url,
                headers=headers,
                data=payload,
                timeout=StratX.stratx_request_timeout
            )
            elapsed_ms = (time.perf_counter() - start_ts) * 1000
            return {
                "ok": True,
                "worker_index": worker_index,
                "status_code": response.status_code,
                "elapsed_ms": elapsed_ms,
            }
        except Exception as e:
            return {
                "ok": False,
                "worker_index": worker_index,
                "error": str(e),
            }

    def warmup_stratx_sessions(self):
        try:
            url = f"https://{cre.stratX_url}/api/v1/reports/order/fields/?page_size=1&page_number=1"
            payload = json.dumps({
                "id": cre.id,
                "secret_key": cre.secret_key,
            })
            headers = {"Content-Type": "application/json"}

            futures = [
                StratX.stratx_order_pool.submit(
                    self.warmup_single_stratx_session,
                    worker_index,
                    url,
                    headers,
                    payload
                )
                for worker_index in range(StratX.stratx_order_workers)
            ]

            ok_count = 0
            fail_count = 0
            max_http_ms = 0.0
            for future in futures:
                result = future.result()
                if result.get("ok"):
                    ok_count += 1
                    max_http_ms = max(max_http_ms, result.get("elapsed_ms", 0.0))
                else:
                    fail_count += 1
                    printt(f"STRATX_SESSION_WARMUP_FAILED | worker={result.get('worker_index')} | error={result.get('error')}")

            printt(f"STRATX_SESSION_WARMUP_DONE | workers={StratX.stratx_order_workers} | ok={ok_count} | failed={fail_count} | max_http={max_http_ms:.1f}ms")
        except Exception as e:
            printt(f"Error warming StratX sessions: {e}")

    def get_retry_state_date(self):
        return datetime.datetime.now().strftime("%Y%m%d")

    def get_stratx_net_bucket(self, symbol, right):
        normalized_symbol = self.get_retry_pricing_symbol(symbol)
        normalized_right = str(right).strip().upper()

        if normalized_symbol == "NIFTY" and normalized_right in ("CE", "PE"):
            return f"NIFTY_{normalized_right}"

        if normalized_symbol == "SENSEX" and normalized_right in ("CE", "PE"):
            return f"SENSEX_{normalized_right}"

        return None

    def get_stratx_net_limit(self, bucket):
        if self.margin_net_limits is not None:
            return self.margin_net_limits.get(bucket, (0, 0))

        try:
            pos_limit = int(float(getattr(cre, f"{bucket}_POS_NET")))
        except Exception:
            pos_limit = 0

        try:
            neg_limit = int(float(getattr(cre, f"{bucket}_NEG_NET")))
        except Exception:
            neg_limit = 0

        return max(pos_limit, 0), max(neg_limit, 0)

    def get_signed_qty(self, side, qty):
        side_value = str(side).strip().upper()
        quantity = int(float(qty))

        if side_value in ("BUY", "B", "1"):
            return quantity

        return -quantity
    
    def floor_to_lot_size(self, qty, lot_size):
        try:
            qty = int(float(qty))
            lot_size = int(float(lot_size))

            if lot_size <= 0:
                return qty

            return (qty // lot_size) * lot_size
        except Exception as e:
            printt(f"Error in floor_to_lot_size: {e}")
            return 0

    def get_stratx_traded_quantity(self, row):
        try:
            value = self.get_orderbook_row_value(row, "quantity", None)
            if value is None:
                return 0
            qty = int(float(value))
            return qty if qty > 0 else 0
        except Exception as e:
            printt(f"STRATX_NET_SYNC_QTY_PARSE_FAILED | error={e} | row={row}")
            return 0

    def fetch_stratx_traded_orders(self):
        try:
            page_size = 5000
            page_number = 1
            max_pages = 100
            all_data = []
            net_client_id = str(
                getattr(cre, "STRATX_NET_CLIENT_ID", "Y05601")
            ).strip()

            payload = json.dumps({
                "id": cre.id,
                "secret_key": cre.secret_key,
                "client_id": net_client_id,
                "status": ["TRADED"]
            })
            headers = {"Content-Type": "application/json"}

            while page_number <= max_pages:
                url = f"https://{cre.stratX_url}/api/v1/reports/order/fields/?page_size={page_size}&page_number={page_number}"
                response = requests.request("POST", url, headers=headers, data=payload, timeout=StratX.stratx_request_timeout)
                page_response = response.json()

                if not isinstance(page_response, dict):
                    printt("STRATX_NET_SYNC_FETCH_FAILED | reason=invalid_response_type")
                    return None

                page_data = page_response.get("data")
                if page_data is None:
                    printt("STRATX_NET_SYNC_EMPTY | reason=no_traded_orders")
                    return all_data

                if not isinstance(page_data, list):
                    printt(f"STRATX_NET_SYNC_FETCH_FAILED | reason=invalid_data_type | response={page_response}")
                    return None

                all_data.extend(page_data)
                if len(page_data) != page_size:
                    return all_data

                page_number += 1

            return all_data
        except Exception as e:
            printt(f"STRATX_NET_SYNC_FETCH_FAILED | error={e}")
            return None

    def build_stratx_net_from_traded_orders(self, rows):
        net_position = {bucket: 0 for bucket in StratX.net_buckets}
        net_client_id = str(getattr(cre, "STRATX_NET_CLIENT_ID", "Y05601")).strip().upper()
        seen_rows = set()
        counted = 0

        if not net_client_id:
            printt("STRATX_NET_SYNC_SKIPPED | reason=missing_client_id")
            return None, 0

        for row in rows:
            try:
                status = str(self.get_orderbook_row_value(row, "status", "")).strip().upper()
                if status and status != "TRADED":
                    continue

                client_id = str(self.get_orderbook_row_value(row, "client_id", "")).strip().upper()
                if client_id != net_client_id:
                    continue

                symbol = self.get_retry_pricing_symbol(self.get_orderbook_row_value(row, "symbol", ""))
                right = str(self.get_orderbook_row_value(row, "right", "")).strip().upper()
                bucket = self.get_stratx_net_bucket(symbol, right)
                if not bucket:
                    continue

                qty = self.get_stratx_traded_quantity(row)
                if qty <= 0:
                    continue

                side = str(self.get_orderbook_row_value(row, "buyorsell", "")).strip().upper()
                row_id = self.get_orderbook_row_value(row, "id", None)
                unique_key = row_id if row_id not in (None, "") else (
                    self.get_orderbook_row_value(row, "reference_id", ""),
                    client_id,
                    bucket,
                    side,
                    qty,
                )
                unique_key = str(unique_key)
                if unique_key in seen_rows:
                    continue
                seen_rows.add(unique_key)

                net_position[bucket] += self.get_signed_qty(side, qty)
                counted += 1
            except Exception as e:
                printt(f"STRATX_NET_SYNC_ROW_SKIPPED | error={e} | row={row}")

        return net_position, counted

    def log_stratx_net_over_limit(self, net_position, source):
        for bucket, current_net in net_position.items():
            pos_limit, neg_limit = self.get_stratx_net_limit(bucket)
            if current_net > pos_limit or current_net < -neg_limit:
                printt(f"STRATX_NET_SYNC_OVER_LIMIT | source={source} | bucket={bucket} | net={current_net} | pos_limit={pos_limit} | neg_limit={neg_limit}")

    def sync_stratx_net_from_traded_orders(self, source="manual"):
        try:
            with StratX.net_lock:
                rows = self.fetch_stratx_traded_orders()
                if rows is None:
                    return False

                net_position, counted = self.build_stratx_net_from_traded_orders(rows)
                if net_position is None:
                    return False

                for bucket in StratX.net_buckets:
                    StratX.net_position[bucket] = int(net_position.get(bucket, 0))
                StratX.net_released_roots.clear()
                self.mark_stratx_net_state_dirty_locked()
                synced_net = dict(StratX.net_position)

            self.log_stratx_net_over_limit(synced_net, source)
            self.save_stratx_net_state_now()
            printt(f"STRATX_NET_SYNC_DONE | source={source} | net={synced_net}")
            return True
        except Exception as e:
            printt(f"STRATX_NET_SYNC_FAILED | source={source} | error={e}")
            return False

    def load_stratx_net_state(self):
        try:
            today_key = self.get_retry_state_date()
            state = None
            if os.path.exists(StratX.net_state_file):
                try:
                    with open(StratX.net_state_file, "r") as state_file:
                        state = json.load(state_file)
                except Exception as e:
                    printt(f"STRATX_NET_STATE_LOAD_FAILED | error={e}")

            with StratX.net_lock:
                if not isinstance(state, dict) or state.get("date") != today_key:
                    for bucket in StratX.net_buckets:
                        StratX.net_position[bucket] = 0
                    StratX.net_released_roots.clear()
                    self.mark_stratx_net_state_dirty_locked()
                    printt("STRATX_NET_STATE_RESET")
                    return

                saved_position = state.get("net_position", {})
                for bucket in StratX.net_buckets:
                    try:
                        StratX.net_position[bucket] = int(float(saved_position.get(bucket, 0)))
                    except Exception:
                        StratX.net_position[bucket] = 0

                StratX.net_released_roots.clear()
                released_roots = state.get("released_roots", [])
                if isinstance(released_roots, list):
                    StratX.net_released_roots.update(str(root_id).strip() for root_id in released_roots if str(root_id).strip())

            printt(f"STRATX_NET_STATE_LOADED | net={dict(StratX.net_position)} | released={len(StratX.net_released_roots)}")
        except Exception as e:
            printt(f"Error in load_stratx_net_state: {e}")

    def get_stratx_net_state_snapshot_locked(self):
        return {
            "date": self.get_retry_state_date(),
            "net_position": dict(StratX.net_position),
            "released_roots": sorted(StratX.net_released_roots),
        }

    def mark_stratx_net_state_dirty_locked(self):
        StratX.net_state_dirty = True

    def save_stratx_net_state_now(self):
        with StratX.net_state_save_lock:
            try:
                with StratX.net_lock:
                    state = self.get_stratx_net_state_snapshot_locked()
                    StratX.net_state_dirty = False

                temp_path = f"{StratX.net_state_file}.tmp"
                with open(temp_path, "w") as state_file:
                    json.dump(state, state_file, indent=2)
                os.replace(temp_path, StratX.net_state_file)
            except Exception as e:
                with StratX.net_lock:
                    StratX.net_state_dirty = True
                printt(f"STRATX_NET_STATE_SAVE_FAILED | error={e}")

    def stratx_net_state_saver_loop(self):
        while True:
            try:
                time.sleep(StratX.net_state_save_interval)
                with StratX.net_lock:
                    should_save = StratX.net_state_dirty
                if should_save:
                    self.save_stratx_net_state_now()
            except Exception as e:
                printt(f"STRATX_NET_STATE_SAVER_ERROR | error={e}")
                time.sleep(1)

    def start_stratx_net_state_saver(self):
        try:
            with StratX.net_lock:
                if StratX.net_state_saver_started:
                    return
                StratX.net_state_saver_started = True

            saver_thread = threading.Thread(target=self.stratx_net_state_saver_loop, daemon=True)
            saver_thread.start()
            atexit.register(self.save_stratx_net_state_now)
            printt("STRATX_NET_STATE_SAVER_STARTED")
        except Exception as e:
            printt(f"Error starting StratX net state saver: {e}")

    def save_stratx_net_state(self):
        self.save_stratx_net_state_now()

    def reserve_stratx_net(self, symbol, right, side, qty, lot_size):
        try:
            bucket = self.get_stratx_net_bucket(symbol, right)
            original_qty = int(float(qty))

            if not bucket:
                return True, original_qty, None

            if original_qty <= 0:
                printt(f"STRATX_NET_LIMIT_SKIP | bucket={bucket} | side={side} | qty={qty} | reason=non_positive_qty")
                return False, 0, None

            pos_limit, neg_limit = self.get_stratx_net_limit(bucket)
            signed_qty = self.get_signed_qty(side, original_qty)

            with StratX.net_lock:
                current_net = int(StratX.net_position.get(bucket, 0))
                next_net = current_net + signed_qty

                if current_net > pos_limit:
                    if signed_qty >= 0:
                        printt(f"STRATX_NET_LIMIT_SKIP | bucket={bucket} | side={side} | qty={original_qty} | current={current_net} | next={next_net} | pos_limit={pos_limit} | neg_limit={neg_limit} | lot_size={lot_size} | reason=over_positive_increase")
                        return False, 0, None
                    adjusted_qty = min(original_qty, self.floor_to_lot_size(current_net + neg_limit, lot_size))
                    if adjusted_qty <= 0:
                        printt(f"STRATX_NET_LIMIT_SKIP | bucket={bucket} | side={side} | qty={original_qty} | current={current_net} | next={next_net} | pos_limit={pos_limit} | neg_limit={neg_limit} | lot_size={lot_size} | reason=no_valid_reduce")
                        return False, 0, None
                    if adjusted_qty != original_qty:
                        printt(f"STRATX_NET_PARTIAL_ALLOWED | bucket={bucket} | side={side} | original_qty={original_qty} | adjusted_qty={adjusted_qty} | current={current_net} | requested_next={next_net} | pos_limit={pos_limit} | neg_limit={neg_limit} | lot_size={lot_size} | reason=over_positive_reduce")
                elif current_net < -neg_limit:
                    if signed_qty <= 0:
                        printt(f"STRATX_NET_LIMIT_SKIP | bucket={bucket} | side={side} | qty={original_qty} | current={current_net} | next={next_net} | pos_limit={pos_limit} | neg_limit={neg_limit} | lot_size={lot_size} | reason=over_negative_increase")
                        return False, 0, None
                    adjusted_qty = min(original_qty, self.floor_to_lot_size(pos_limit - current_net, lot_size))
                    if adjusted_qty <= 0:
                        printt(f"STRATX_NET_LIMIT_SKIP | bucket={bucket} | side={side} | qty={original_qty} | current={current_net} | next={next_net} | pos_limit={pos_limit} | neg_limit={neg_limit} | lot_size={lot_size} | reason=no_valid_reduce")
                        return False, 0, None
                    if adjusted_qty != original_qty:
                        printt(f"STRATX_NET_PARTIAL_ALLOWED | bucket={bucket} | side={side} | original_qty={original_qty} | adjusted_qty={adjusted_qty} | current={current_net} | requested_next={next_net} | pos_limit={pos_limit} | neg_limit={neg_limit} | lot_size={lot_size} | reason=over_negative_reduce")
                elif -neg_limit <= next_net <= pos_limit:
                    adjusted_qty = original_qty
                else:
                    side_value = str(side).strip().upper()

                    if side_value in ("BUY", "B", "1"):
                        max_allowed_qty = pos_limit - current_net
                    else:
                        max_allowed_qty = current_net + neg_limit

                    adjusted_qty = self.floor_to_lot_size(max_allowed_qty, lot_size)

                    if adjusted_qty <= 0:
                        printt(f"STRATX_NET_LIMIT_SKIP | bucket={bucket} | side={side} | qty={original_qty} | current={current_net} | next={next_net} | pos_limit={pos_limit} | neg_limit={neg_limit} | lot_size={lot_size} | reason=no_valid_partial")
                        return False, 0, None

                    printt(f"STRATX_NET_PARTIAL_ALLOWED | bucket={bucket} | side={side} | original_qty={original_qty} | adjusted_qty={adjusted_qty} | current={current_net} | requested_next={next_net} | pos_limit={pos_limit} | neg_limit={neg_limit} | lot_size={lot_size}")

                adjusted_signed_qty = self.get_signed_qty(side, adjusted_qty)
                adjusted_next_net = current_net + adjusted_signed_qty

                if adjusted_next_net > pos_limit or adjusted_next_net < -neg_limit:
                    if current_net > pos_limit and adjusted_next_net < current_net:
                        pass
                    elif current_net < -neg_limit and adjusted_next_net > current_net:
                        pass
                    else:
                        printt(f"STRATX_NET_LIMIT_SKIP | bucket={bucket} | side={side} | qty={original_qty} | adjusted_qty={adjusted_qty} | current={current_net} | next={adjusted_next_net} | pos_limit={pos_limit} | neg_limit={neg_limit} | lot_size={lot_size} | reason=partial_still_exceeds")
                        return False, 0, None

                StratX.net_position[bucket] = adjusted_next_net
                self.mark_stratx_net_state_dirty_locked()

            printt(f"STRATX_NET_RESERVED | bucket={bucket} | signed_qty={adjusted_signed_qty} | current={adjusted_next_net} | pos_limit={pos_limit} | neg_limit={neg_limit}")

            return True, adjusted_qty, {
                "bucket": bucket,
                "signed_qty": adjusted_signed_qty,
            }

        except Exception as e:
            printt(f"STRATX_NET_RESERVE_ERROR | symbol={symbol} | right={right} | side={side} | qty={qty} | error={e}")
            return False, 0, None

    def release_stratx_net(self, root_order_id, bucket=None, signed_qty=None, reason="unknown"):
        try:
            root_key = str(root_order_id).strip()
            if not root_key:
                return False

            self.clear_unsettled_order(root_key, reason)

            if not bucket or signed_qty is None:
                printt(f"STRATX_NET_RELEASE_SKIPPED | root_id={root_key} | reason=missing_net_data | source_reason={reason}")
                return False

            bucket = str(bucket).strip().upper()
            signed_qty = int(float(signed_qty))
            if bucket not in StratX.net_buckets:
                printt(f"STRATX_NET_RELEASE_SKIPPED | root_id={root_key} | bucket={bucket} | reason=unknown_bucket")
                return False

            with StratX.net_lock:
                if root_key in StratX.net_released_roots:
                    return False

                current_net = int(StratX.net_position.get(bucket, 0))
                next_net = current_net - signed_qty
                StratX.net_position[bucket] = next_net
                StratX.net_released_roots.add(root_key)
                self.mark_stratx_net_state_dirty_locked()

            printt(f"STRATX_NET_RELEASE | root_id={root_key} | bucket={bucket} | signed_qty={signed_qty} | current={next_net} | reason={reason}")

            try:
                order_meta = self.get_order_meta(root_key)
                reconciliation_key = str(order_meta.get("reconciliation_key", "")).strip()
                reconciliation_manager = getattr(self, "reconciliation_manager", None)
                if self.is_stratx_reconciliation_enabled() and reconciliation_key and reconciliation_manager is not None:
                    reconciliation_manager.mark_correction_failed(root_key, reconciliation_key, reason)
            except Exception as reconciliation_error:
                printt(f"STRATX_RECON_FAILURE_STATE_ERROR | root_id={root_key} | error={reconciliation_error}")
            return True
        except Exception as e:
            printt(f"STRATX_NET_RELEASE_ERROR | root_id={root_order_id} | error={e}")
            return False

    def rollback_stratx_net_meta(self, net_meta, reason="local_submit_failed"):
        try:
            if not isinstance(net_meta, dict):
                return False

            bucket = str(net_meta.get("bucket", "")).strip().upper()
            signed_qty = int(float(net_meta.get("signed_qty", 0)))
            if bucket not in StratX.net_buckets:
                return False

            with StratX.net_lock:
                current_net = int(StratX.net_position.get(bucket, 0))
                next_net = current_net - signed_qty
                StratX.net_position[bucket] = next_net
                self.mark_stratx_net_state_dirty_locked()

            printt(f"STRATX_NET_ROLLBACK | bucket={bucket} | signed_qty={signed_qty} | current={next_net} | reason={reason}")
            return True
        except Exception as e:
            printt(f"STRATX_NET_ROLLBACK_ERROR | error={e}")
            return False

    def release_stratx_net_from_orderbook(self, root_order_id, row, reason="orderbook_terminal"):
        try:
            symbol = str(self.get_orderbook_row_value(row, "symbol", "")).strip().upper()
            right = str(self.get_orderbook_row_value(row, "right", "")).strip().upper()
            side = str(self.get_orderbook_row_value(row, "buyorsell", "")).strip().upper()
            qty = self.get_orderbook_row_value(row, "quantity", None)
            reference_id = str(self.get_orderbook_row_value(row, "reference_id", "")).strip()
            order_meta = self.get_order_meta(root_order_id)
            if order_meta.get("source_exit_quantity", 0) > 0 or order_meta.get("is_source_exit") is True:
                qty = order_meta.get("quantity", qty)
            qty = order_meta.get("limited_retry_quantities", {}).get(reference_id, qty)

            bucket = self.get_stratx_net_bucket(symbol, right)
            if not bucket or qty is None:
                printt(f"STRATX_NET_ORDERBOOK_RELEASE_SKIPPED | root_id={root_order_id} | symbol={symbol} | right={right} | qty={qty}")
                return False

            signed_qty = self.get_signed_qty(side, qty)
            return self.release_stratx_net(root_order_id, bucket, signed_qty, reason)
        except Exception as e:
            printt(f"STRATX_NET_ORDERBOOK_RELEASE_ERROR | root_id={root_order_id} | error={e}")
            return False

    def get_empty_retry_state(self):
        return {
            "date": self.get_retry_state_date(),
            "reference_id_to_root_id": {},
            "retry_by_root": {},
            "order_meta_by_root": {},
            "unsettled_by_root": {},
        }

    def is_stratx_reconciliation_enabled(self):
        return bool(self.stratx_reconciliation_enabled)
    
    def normalize_retry_by_root_state(self, retry_by_root):
        try:
            normalized = {}
            if not isinstance(retry_by_root, dict):
                return normalized

            for root_order_id, root_state in retry_by_root.items():
                if not isinstance(root_state, dict):
                    continue

                retry_count_by_client = root_state.get("retry_count_by_client", {})
                if not isinstance(retry_count_by_client, dict):
                    retry_count_by_client = {}

                processed_refs_by_client = root_state.get("processed_refs_by_client", {})
                if not isinstance(processed_refs_by_client, dict):
                    processed_refs_by_client = {}

                normalized_retry_counts = {}
                for client_id, count in retry_count_by_client.items():
                    client_key = str(client_id).strip()
                    if not client_key:
                        continue
                    try:
                        normalized_retry_counts[client_key] = int(count)
                    except Exception:
                        normalized_retry_counts[client_key] = 0

                normalized_processed_refs = {}
                for client_id, refs in processed_refs_by_client.items():
                    client_key = str(client_id).strip()
                    if not client_key:
                        continue
                    if isinstance(refs, list):
                        normalized_processed_refs[client_key] = set(str(ref).strip() for ref in refs if str(ref).strip())
                    elif isinstance(refs, set):
                        normalized_processed_refs[client_key] = refs
                    else:
                        normalized_processed_refs[client_key] = set()

                normalized[str(root_order_id)] = {
                    "retry_count_by_client": normalized_retry_counts,
                    "processed_refs_by_client": normalized_processed_refs,
                }

            return normalized
        except Exception as e:
            printt(f"STRATX_RETRY_STATE_NORMALIZE_FAILED | error={e}")
            return {}

    def serialize_retry_by_root_state(self, retry_by_root):
        try:
            serialized = {}
            if not isinstance(retry_by_root, dict):
                return serialized

            for root_order_id, root_state in retry_by_root.items():
                if not isinstance(root_state, dict):
                    continue

                retry_count_by_client = root_state.get("retry_count_by_client", {})
                processed_refs_by_client = root_state.get("processed_refs_by_client", {})

                serialized[str(root_order_id)] = {
                    "retry_count_by_client": dict(retry_count_by_client) if isinstance(retry_count_by_client, dict) else {},
                    "processed_refs_by_client": {
                        str(client_id): sorted(list(refs)) if isinstance(refs, set) else list(refs if isinstance(refs, list) else [])
                        for client_id, refs in (processed_refs_by_client.items() if isinstance(processed_refs_by_client, dict) else [])
                    },
                }

            return serialized
        except Exception as e:
            printt(f"STRATX_RETRY_STATE_SERIALIZE_FAILED | error={e}")
            return {}

    def normalize_order_meta_by_root_state(self, order_meta_by_root):
        try:
            normalized = {}
            if not isinstance(order_meta_by_root, dict):
                return normalized

            for root_order_id, meta in order_meta_by_root.items():
                if not isinstance(meta, dict):
                    continue
                root_key = str(root_order_id).strip()
                if not root_key:
                    continue

                cleaned = dict(meta)
                try:
                    cleaned["quantity"] = int(float(cleaned.get("quantity", 0)))
                except Exception:
                    cleaned["quantity"] = 0
                normalized[root_key] = cleaned

            return normalized
        except Exception as e:
            printt(f"STRATX_ORDER_META_NORMALIZE_FAILED | error={e}")
            return {}

    def serialize_order_meta_by_root_state(self, order_meta_by_root):
        try:
            if not isinstance(order_meta_by_root, dict):
                return {}
            return {
                str(root_order_id): dict(meta)
                for root_order_id, meta in order_meta_by_root.items()
                if isinstance(meta, dict)
            }
        except Exception as e:
            printt(f"STRATX_ORDER_META_SERIALIZE_FAILED | error={e}")
            return {}

    def get_retry_root_state(self, root_order_id):
        retry_by_root = StratX.retry_state.setdefault("retry_by_root", {})
        root_state = retry_by_root.setdefault(
            str(root_order_id),
            {
                "retry_count_by_client": {},
                "processed_refs_by_client": {},
            },
        )
        if not isinstance(root_state.get("retry_count_by_client"), dict):
            root_state["retry_count_by_client"] = {}
        if not isinstance(root_state.get("processed_refs_by_client"), dict):
            root_state["processed_refs_by_client"] = {}
        return root_state

    def load_retry_state(self):
        try:
            today = self.get_retry_state_date()
            reconciliation_enabled = self.is_stratx_reconciliation_enabled()
            state = None
            if os.path.exists(StratX.retry_state_file):
                try:
                    with open(StratX.retry_state_file, "r") as state_file:
                        state = json.load(state_file)
                except Exception as e:
                    printt(f"STRATX_RETRY_STATE_LOAD_FAILED | error={e}")

            state_needs_save = False
            orphaned_unsettled = {}
            if not isinstance(state, dict) or state.get("date") != today:
                state = self.get_empty_retry_state()
                state_needs_save = True
            else:
                state = {
                    "date": today,
                    "reference_id_to_root_id": state.get("reference_id_to_root_id", {}) if isinstance(state.get("reference_id_to_root_id"), dict) else {},
                    "retry_by_root": self.normalize_retry_by_root_state(state.get("retry_by_root", {})),
                    "order_meta_by_root": self.normalize_order_meta_by_root_state(state.get("order_meta_by_root", {})),
                    "unsettled_by_root": {
                        str(root_id): str(contract_key)
                        for root_id, contract_key in (state.get("unsettled_by_root", {}).items() if isinstance(state.get("unsettled_by_root"), dict) else [])
                        if str(root_id).strip() and str(contract_key).strip()
                    } if reconciliation_enabled else {},
                }

                if reconciliation_enabled:
                    referenced_roots = {
                        str(root_id).strip()
                        for root_id in state["reference_id_to_root_id"].values()
                        if str(root_id).strip()
                    }
                    orphaned_unsettled = {
                        root_id: contract_key
                        for root_id, contract_key in state["unsettled_by_root"].items()
                        if root_id not in referenced_roots
                    }
                    for root_id in orphaned_unsettled:
                        state["unsettled_by_root"].pop(root_id, None)
                    if orphaned_unsettled:
                        state_needs_save = True

            with StratX.retry_state_lock:
                StratX.retry_state = state
                StratX.retry_state_loaded = True
                StratX.retry_state_dirty = state_needs_save or not os.path.exists(StratX.retry_state_file)

            for root_id, contract_key in orphaned_unsettled.items():
                printt(f"STRATX_ORDER_SETTLED | root_id={root_id} | contract={contract_key} | reason=restart_without_reference")
            printt(f"STRATX_RETRY_STATE_LOADED | refs={len(state['reference_id_to_root_id'])} | roots={len(state['retry_by_root'])} | unsettled={len(state['unsettled_by_root'])}")
        except Exception as e:
            printt(f"Error loading StratX retry state: {e}")
            with StratX.retry_state_lock:
                StratX.retry_state = self.get_empty_retry_state()
                StratX.retry_state_loaded = True
                StratX.retry_state_dirty = True

    def get_retry_state_snapshot(self):
        with StratX.retry_state_lock:
            if not StratX.retry_state_loaded:
                StratX.retry_state = self.get_empty_retry_state()
                StratX.retry_state_loaded = True
                StratX.retry_state_dirty = True
            return {
                "date": StratX.retry_state.get("date", self.get_retry_state_date()),
                "reference_id_to_root_id": dict(StratX.retry_state.get("reference_id_to_root_id", {})),
                "retry_by_root": self.serialize_retry_by_root_state(StratX.retry_state.get("retry_by_root", {})),
                "order_meta_by_root": self.serialize_order_meta_by_root_state(StratX.retry_state.get("order_meta_by_root", {})),
                "unsettled_by_root": dict(StratX.retry_state.get("unsettled_by_root", {})),
            }

    def save_retry_state_now(self):
        with StratX.retry_state_save_lock:
            try:
                with StratX.retry_state_lock:
                    if not StratX.retry_state_loaded:
                        StratX.retry_state = self.get_empty_retry_state()
                        StratX.retry_state_loaded = True

                    state_snapshot = {
                        "date": StratX.retry_state.get("date", self.get_retry_state_date()),
                        "reference_id_to_root_id": dict(StratX.retry_state.get("reference_id_to_root_id", {})),
                        "retry_by_root": self.serialize_retry_by_root_state(StratX.retry_state.get("retry_by_root", {})),
                        "order_meta_by_root": self.serialize_order_meta_by_root_state(StratX.retry_state.get("order_meta_by_root", {})),
                        "unsettled_by_root": dict(StratX.retry_state.get("unsettled_by_root", {})),
                    }
                    StratX.retry_state_dirty = False

                temp_path = f"{StratX.retry_state_file}.tmp"
                with open(temp_path, "w") as state_file:
                    json.dump(state_snapshot, state_file, indent=2)
                os.replace(temp_path, StratX.retry_state_file)
            except Exception as e:
                with StratX.retry_state_lock:
                    StratX.retry_state_dirty = True
                printt(f"STRATX_RETRY_STATE_SAVE_FAILED | error={e}")

    def retry_state_saver_loop(self):
        while True:
            try:
                time.sleep(StratX.retry_state_save_interval)
                with StratX.retry_state_lock:
                    should_save = StratX.retry_state_dirty
                if should_save:
                    self.save_retry_state_now()
            except Exception as e:
                printt(f"STRATX_RETRY_STATE_SAVER_ERROR | error={e}")
                time.sleep(1)

    def start_retry_state_saver(self):
        try:
            if not StratX.retry_state_loaded:
                self.load_retry_state()

            with StratX.retry_state_lock:
                if StratX.retry_state_saver_started:
                    return
                StratX.retry_state_saver_started = True

            saver_thread = threading.Thread(target=self.retry_state_saver_loop, daemon=True)
            saver_thread.start()
            atexit.register(self.save_retry_state_now)
            printt("STRATX_RETRY_STATE_SAVER_STARTED")
        except Exception as e:
            printt(f"Error starting StratX retry state saver: {e}")

    def register_future_root_id(self, future, root_order_id, net_meta=None):
        try:
            with StratX.retry_state_lock:
                StratX.future_root_ids[future] = root_order_id
                if isinstance(net_meta, dict):
                    StratX.future_net_meta[future] = dict(net_meta)
                self.get_retry_root_state(root_order_id)
                StratX.retry_state_dirty = True
        except Exception as e:
            printt(f"STRATX_FUTURE_ROOT_REGISTER_FAILED | root_id={root_order_id} | error={e}")

    def register_order_meta(self, root_order_id, order_meta):
        try:
            root_key = str(root_order_id).strip()
            if not root_key or not isinstance(order_meta, dict):
                return

            cleaned_meta = dict(order_meta)
            try:
                cleaned_meta["quantity"] = int(float(cleaned_meta.get("quantity", 0)))
            except Exception:
                cleaned_meta["quantity"] = 0

            with StratX.retry_state_lock:
                order_meta_by_root = StratX.retry_state.setdefault("order_meta_by_root", {})
                existing_meta = order_meta_by_root.get(root_key)
                if isinstance(existing_meta, dict):
                    existing_meta.update({k: v for k, v in cleaned_meta.items() if k not in existing_meta or existing_meta.get(k) in (None, "")})
                else:
                    order_meta_by_root[root_key] = cleaned_meta
                StratX.retry_state_dirty = True
        except Exception as e:
            printt(f"STRATX_ORDER_META_REGISTER_FAILED | root_id={root_order_id} | error={e}")

    def get_order_meta(self, root_order_id):
        try:
            root_key = str(root_order_id).strip()
            if not root_key:
                return {}
            with StratX.retry_state_lock:
                order_meta_by_root = StratX.retry_state.setdefault("order_meta_by_root", {})
                meta = order_meta_by_root.get(root_key, {})
                return dict(meta) if isinstance(meta, dict) else {}
        except Exception as e:
            printt(f"STRATX_ORDER_META_GET_FAILED | root_id={root_order_id} | error={e}")
            return {}

    def get_order_contract_key(self, order_meta):
        try:
            if not isinstance(order_meta, dict):
                return None
            exchange = str(order_meta.get("exchange", "")).strip().upper()
            symbol = self.get_retry_pricing_symbol(order_meta.get("symbol", ""))
            symbol = str(symbol).strip().upper()
            expiry = self.to_yyyymmdd(order_meta.get("expiry", ""))
            right = str(order_meta.get("right", "")).strip().upper()
            strike = float(order_meta.get("strike"))
            if exchange not in ("NSEFO", "BSEFO") or symbol not in ("NIFTY", "SENSEX") or not expiry or right not in ("CE", "PE"):
                return None
            strike_text = str(int(strike)) if strike.is_integer() else str(strike)
            return "|".join((exchange, symbol, expiry, strike_text, right))
        except Exception:
            return None

    def register_unsettled_order(self, root_order_id, order_meta):
        if not self.is_stratx_reconciliation_enabled():
            return
        root_key = str(root_order_id).strip()
        contract_key = self.get_order_contract_key(order_meta)
        if not root_key or not contract_key:
            return
        with StratX.retry_state_lock:
            unsettled = StratX.retry_state.setdefault("unsettled_by_root", {})
            if unsettled.get(root_key) == contract_key:
                return
            unsettled[root_key] = contract_key
            StratX.retry_state_dirty = True
        printt(f"STRATX_ORDER_UNSETTLED | root_id={root_key} | contract={contract_key}")

    def clear_unsettled_order(self, root_order_id, reason):
        if not self.is_stratx_reconciliation_enabled():
            return False
        root_key = str(root_order_id).strip()
        if not root_key:
            return False
        with StratX.retry_state_lock:
            unsettled = StratX.retry_state.setdefault("unsettled_by_root", {})
            contract_key = unsettled.pop(root_key, None)
            if contract_key is None:
                return False
            StratX.retry_state_dirty = True
        printt(f"STRATX_ORDER_SETTLED | root_id={root_key} | contract={contract_key} | reason={reason}")
        return True

    def settle_unsettled_traded_roots(self, traded_by_root):
        if not self.is_stratx_reconciliation_enabled():
            return
        if not isinstance(traded_by_root, dict):
            return
        for root_order_id, traded_quantity in traded_by_root.items():
            if int(float(traded_quantity or 0)) > 0:
                self.clear_unsettled_order(root_order_id, "traded")

    def get_unsettled_contracts(self):
        if not self.is_stratx_reconciliation_enabled():
            return set()
        with StratX.retry_state_lock:
            unsettled = StratX.retry_state.get("unsettled_by_root", {})
            if not isinstance(unsettled, dict):
                return set()
            return {str(contract_key) for contract_key in unsettled.values() if str(contract_key).strip()}

    def register_reference_root_id(self, future, reference_id, limited_retry_quantity=None):
        try:
            with StratX.retry_state_lock:
                root_order_id = StratX.future_root_ids.pop(future, None)
                StratX.future_net_meta.pop(future, None)
                if not root_order_id:
                    printt(f"STRATX_REFERENCE_ROOT_MISSING | ref_id={reference_id}")
                    return

                reference_map = StratX.retry_state.setdefault("reference_id_to_root_id", {})
                reference_key = str(reference_id).strip()
                reference_map[reference_key] = root_order_id
                if limited_retry_quantity is not None:
                    order_meta = StratX.retry_state["order_meta_by_root"][root_order_id]
                    order_meta["limited_retry_quantities"] = {
                        **order_meta.get("limited_retry_quantities", {}),
                        reference_key: limited_retry_quantity,
                    }
                self.get_retry_root_state(root_order_id)
                StratX.retry_state_dirty = True

        except Exception as e:
            printt(f"STRATX_REFERENCE_ROOT_REGISTER_FAILED | ref_id={reference_id} | error={e}")

    def to_yyyymmdd(self, date_str):
        key = str(date_str).strip().upper()
        cached = StratX.expiry_yyyymmdd_cache.get(key)
        if cached is not None:
            return cached
        try:
            if len(key) == 8 and key.isdigit():
                value = key
            else:
                value = datetime.datetime.strptime(key, "%d%b%Y").strftime("%Y%m%d")
        except Exception:
            try:
                value = pd.to_datetime(date_str).strftime("%Y%m%d")
            except Exception as e:
                printt(f"Date conversion error: {e}")
                return None
        with StratX.expiry_cache_lock:
            StratX.expiry_yyyymmdd_cache[key] = value
        return value


    def to_ddmmmyy(self, date_str):
        key = str(date_str).strip().upper()
        cached = StratX.expiry_ddmmmyy_cache.get(key)
        if cached is not None:
            return cached
        try:
            if len(key) == 8 and key.isdigit():
                value = datetime.datetime.strptime(key, "%Y%m%d").strftime("%d%b%y").upper()
            elif len(key) == 7:
                value = datetime.datetime.strptime(key, "%d%b%y").strftime("%d%b%y").upper()
            else:
                value = datetime.datetime.strptime(key, "%d%b%Y").strftime("%d%b%y").upper()
        except Exception:
            try:
                value = pd.to_datetime(date_str).strftime("%d%b%y").upper()
            except Exception as e:
                printt(f"Date conversion error: {e}")
                return None
        with StratX.expiry_cache_lock:
            StratX.expiry_ddmmmyy_cache[key] = value
        return value


    def load_instrument_master(self):
        if StratX.inst_df is not None:
            return
        with StratX.inst_df_lock:
            if StratX.inst_df is not None:
                return
            try:
                printt("Loading StratX instrument master...")
                df = pd.read_csv(cre.optionInstrumentPath)
                df.columns = df.columns.str.strip()
                if "Name" in df.columns and StratX.instrument_names_to_load:
                    names_to_load = {str(name).strip().upper() for name in StratX.instrument_names_to_load}
                    before_filter_rows = len(df)
                    name_normalized = df["Name"].astype(str).str.strip().str.upper()
                    df = df[name_normalized.isin(names_to_load)].copy()
                    printt(f"Instrument master filtered: {before_filter_rows} -> {len(df)} rows for names={','.join(sorted(names_to_load))}")
                df["ExchangeInstrumentID"] = df["ExchangeInstrumentID"].astype(str).str.strip()
                df["Description"] = df["Description"].astype(str).str.strip()
                df["exchange_segment_normalized"] = df["ExchangeSegment"].astype(str).str.strip().str.upper()
                df["name_normalized"] = df["Name"].astype(str).str.strip().str.upper()
                df["tick_size_numeric"] = pd.to_numeric(df["TickSize"], errors="coerce")
                df["lot_size_numeric"] = pd.to_numeric(df["LotSize"], errors="coerce")

                # Precompute normalized lookup columns once for fast repeated filters
                df["underlying_index_name_normalized"] = df["UnderlyingIndexName"].astype(str).str.strip().str.upper()
                df["contract_expiration_yyyymmdd"] = pd.to_datetime(
                    df["ContractExpiration"], errors="coerce"
                ).dt.strftime("%Y%m%d")
                df["strike_price_numeric"] = pd.to_numeric(df["StrikePrice"], errors="coerce")
                df["option_type_normalized"] = df["OptionType"].astype(str).str.strip().str.upper()

                tick_size_by_name = {}
                lot_size_by_name = {}
                for row_name, tick_size in df[["name_normalized", "tick_size_numeric"]].itertuples(index=False, name=None):
                    if row_name and pd.notna(tick_size) and row_name not in tick_size_by_name:
                        tick_size_by_name[row_name] = float(tick_size)

                for row_name, lot_size in df[["name_normalized", "lot_size_numeric"]].itertuples(index=False, name=None):
                    if row_name and pd.notna(lot_size) and row_name not in lot_size_by_name:
                        lot_size_by_name[row_name] = int(float(lot_size))

                bse_contract_by_exchange_id = {}
                option_description_by_key = {}
                option_lot_size_by_key = {}
                retry_instrument_by_key = {}
                option_expiries = set()
                for row in df[[
                    "ExchangeSegment", "ExchangeInstrumentID", "Description", "Name", "UnderlyingIndexName",
                    "underlying_index_name_normalized", "contract_expiration_yyyymmdd",
                    "option_type_normalized", "strike_price_numeric", "tick_size_numeric", "lot_size_numeric",
                ]].itertuples(index=False, name=None):
                    (
                        exchange_segment, exchange_instrument_id, description, name, underlying_name, underlying_norm,
                        expiry_yyyymmdd, option_type, strike_price, tick_size, lot_size,
                    ) = row
                    desc = str(description).strip()
                    opt = str(option_type).strip().upper()
                    if opt == "3":
                        right = "CE"
                        strike = float(strike_price) if pd.notna(strike_price) else None
                    elif opt == "4":
                        right = "PE"
                        strike = float(strike_price) if pd.notna(strike_price) else None
                    elif opt == "1":
                        right = "FUT"
                        strike = None
                    else:
                        continue

                    symbol = str(underlying_name).strip().upper()
                    name_symbol = str(name).strip().upper()
                    exchange_segment = str(exchange_segment).strip().upper()
                    expiry = str(expiry_yyyymmdd).strip()
                    tick = float(tick_size) if pd.notna(tick_size) else None
                    lot = int(float(lot_size)) if pd.notna(lot_size) else None
                    if tick is not None and expiry and expiry.lower() != "nan":
                        exchange_id = str(exchange_instrument_id).strip()
                        bse_contract_by_exchange_id[exchange_id] = (
                            symbol, strike, expiry, right, tick, lot
                        )
                        retry_key = (exchange_segment, name_symbol, expiry, right, strike)
                        retry_instrument_by_key[retry_key] = (desc, tick)

                    if right in ("CE", "PE") and strike is not None and expiry and expiry.lower() != "nan":
                        contract_key = (str(underlying_norm).strip().upper(), expiry, right, strike)
                        option_description_by_key[contract_key] = desc
                        option_lot_size_by_key[contract_key] = lot
                        option_expiries.add((name_symbol, expiry))

                StratX.tick_size_by_name = tick_size_by_name
                StratX.lot_size_by_name = lot_size_by_name
                StratX.bse_contract_by_exchange_id = bse_contract_by_exchange_id
                StratX.option_description_by_key = option_description_by_key
                StratX.option_lot_size_by_key = option_lot_size_by_key
                StratX.retry_instrument_by_key = retry_instrument_by_key
                StratX.redis_option_expiries = RedisOptionExpiries(option_expiries)
                StratX.inst_df = df
                printt(f"Instrument master loaded: {len(df)} rows")
            except Exception as e:
                printt(f"Error loading instrument master: {e}")


    def get_bse_contract_details(self, exchange_instrument_id):
        try:
            self.load_instrument_master()
            exchange_instrument_id = str(exchange_instrument_id).strip()
            cached = StratX.bse_contract_by_exchange_id.get(exchange_instrument_id)
            if cached is not None:
                return cached

            df = StratX.inst_df

            row = df[df["ExchangeInstrumentID"] == exchange_instrument_id]

            if row.empty:
                raise ValueError(f"BSE Instrument not found: {exchange_instrument_id}")

            row = row.iloc[0]
            expiry = pd.to_datetime(row["ContractExpiration"]).strftime("%Y%m%d")
            tick_size = float(row["TickSize"])

            opt_code = str(row["OptionType"]).strip()
            if opt_code == "3":
                right = "CE"
                strike = float(row["StrikePrice"])
            elif opt_code == "4":
                right = "PE"
                strike = float(row["StrikePrice"])
            elif opt_code == "1":
                right = "FUT"
                strike = None
            else:
                raise ValueError(f"Unknown OptionType code: {opt_code}")

            symbol = str(row["UnderlyingIndexName"]).strip().upper()

            try:
                lot_size = int(float(row["LotSize"]))
            except Exception:
                if symbol == "SENSEX":
                    lot_size = 20
                elif symbol == "NIFTY":
                    lot_size = 65

            return symbol, strike, expiry, right, tick_size, lot_size

        except Exception as e:
            printt(f"Error in get_bse_contract_details: {e}")
            return None, None, None, None, None, None


    def get_shifted_strike(self, symbol, right, strike, offset):
        try:
            return shift_option_strike(symbol, right, strike, offset)
        except Exception as e:
            printt(f"Error in get_shifted_strike: {e}")
            return None


    @staticmethod
    def option_contract_key(symbol, expiry_yyyymmdd, right, strike):
        symbol = str(symbol).strip().upper()
        index_names = {
            "BANKNIFTY": "NIFTY BANK",
            "FINNIFTY": "NIFTY FIN SERVICE",
            "MIDCPNIFTY": "NIFTY MID SELECT",
            "NIFTY": "NIFTY 50",
            "NIFTYNXT50": "NIFTY NEXT 50",
        }
        return (index_names.get(symbol, symbol), str(expiry_yyyymmdd).strip(),
                str(right).strip().upper(), float(strike))

    def get_option_lot_size(self, symbol, expiry, right, strike, fallback):
        key = self.option_contract_key(symbol, expiry, right, strike)
        lot = self.option_lot_size_by_key.get(key)
        return fallback if lot is None else lot

    def get_option_description(self, symbol, expiry_yyyymmdd, right, strike):
        try:
            self.load_instrument_master()

            key = self.option_contract_key(symbol, expiry_yyyymmdd, right, strike)
            mapped_sym, exp, opt, stk = key
            cached = StratX.option_description_by_key.get(key)
            if cached is not None:
                return cached

            df = StratX.inst_df

            filtered = df[
                (df["underlying_index_name_normalized"] == mapped_sym) &
                (df["contract_expiration_yyyymmdd"] == exp) &
                (df["strike_price_numeric"] == stk)
            ]

            if opt == "CE":
                filtered = filtered[filtered["option_type_normalized"] == "3"]
            elif opt == "PE":
                filtered = filtered[filtered["option_type_normalized"] == "4"]
            else:
                return None

            if filtered.empty:
                return None

            return str(filtered.iloc[0]["Description"]).strip()
        except Exception as e:
            printt(f"Error in get_option_description: {e}")
            return None

    def update_stratx_payload_price(self, payload, price):
        try:
            payload_data = json.loads(payload)
            orders = payload_data.get("orders")
            if not orders or not isinstance(orders, list):
                raise ValueError("Missing orders in StratX payload")
            orders[0]["price"] = price
            return json.dumps(payload_data)
        except Exception as e:
            raise RuntimeError(f"Error updating StratX payload price: {e}")

    def recalculate_stratx_http_retry_price(self, order_info):
        try:
            if order_info.get("force_zero_price"):
                order_info["price"] = 0
                return 0

            symbol = str(order_info.get("symbol", "")).strip().upper()
            exchange = str(order_info.get("exchange", "")).strip().upper()
            right = str(order_info.get("right", "")).strip().upper()
            side = str(order_info.get("side", "")).strip().upper()
            expiry = str(order_info.get("expiry", "")).strip()
            strike = order_info.get("strike")

            if not symbol or not exchange or not right or not side or not expiry:
                raise ValueError(f"Missing HTTP retry price fields: {order_info}")

            if right == "FUT":
                strike = None
            else:
                strike = float(strike)

            pricing_symbol = self.get_retry_pricing_symbol(symbol)
            description, tick_size = self.get_retry_instrument_details(
                pricing_symbol,
                exchange,
                expiry,
                right,
                strike,
            )
            if not description or tick_size is None:
                raise ValueError(f"HTTP retry instrument details not found | symbol={pricing_symbol} | exchange={exchange} | expiry={expiry} | right={right} | strike={strike}")

            cache_symbol = None
            if right in ("CE", "PE") and strike is not None:
                expiry_ddmmmyy = self.to_ddmmmyy(expiry)
                cache_symbol = build_cache_symbol(pricing_symbol, expiry_ddmmmyy, strike, right)

            new_price = price_from_avg_ltp_or_fallback(
                side=side,
                tick_size=tick_size,
                cache_symbol=cache_symbol,
                redis_expiries=self.redis_option_expiries,
                underlying=pricing_symbol,
                expiry=self.to_yyyymmdd(expiry),
                buffer_percent=order_info.get("buffer_percent", 30),
            )
            order_info["price"] = new_price
            return new_price
        except Exception as e:
            raise RuntimeError(f"HTTP retry price recalculation failed: {e}")


    def send_stratx_order_request(self, url, headers, payload, order_info):
        request_start_ts = time.perf_counter()
        submitted_ts = order_info.get("submitted_ts")
        order_queue_ms = ((request_start_ts - submitted_ts) * 1000) if submitted_ts else -1.0

        try:
            session = self.get_stratx_session()
            current_payload = payload
            response = None
            response_text = ""
            http_ms = -1.0

            for attempt in range(1, StratX.stratx_http_max_attempts + 1):
                attempt_start_ts = time.perf_counter()
                try:
                    response = session.post(
                        url,
                        headers=headers,
                        data=current_payload,
                        timeout=StratX.stratx_request_timeout
                    )
                except Exception as request_error:
                    http_ms = (time.perf_counter() - attempt_start_ts) * 1000
                    should_retry_reset = (
                        attempt < StratX.stratx_http_max_attempts
                        and http_ms <= 10.0
                        and self.is_connection_reset_10054(request_error)
                    )

                    if not should_retry_reset:
                        raise

                    printt(f"STRATX_CONNECTION_RESET_RETRY | attempt={attempt} | max={StratX.stratx_http_max_attempts} | error_code=10054 | sym={order_info.get('symbol')} | side={order_info.get('side')} | qty={order_info.get('quantity')} | http={http_ms:.1f}ms | action=reset_session_reprice_retry")

                    self.reset_stratx_session()
                    session = self.get_stratx_session()
                    new_price = self.recalculate_stratx_http_retry_price(order_info)
                    current_payload = self.update_stratx_payload_price(current_payload, new_price)

                    printt(f"STRATX_HTTP_RETRY_REPRICE | next_attempt={attempt + 1} | sym={order_info.get('symbol')} | side={order_info.get('side')} | qty={order_info.get('quantity')} | price={new_price} | description={order_info.get('description')} | reason=connection_reset_10054")
                    continue

                request_end_ts = time.perf_counter()
                http_ms = (request_end_ts - attempt_start_ts) * 1000
                response_text = response.text

                if response.status_code == 200:
                    break

                printt(f"STRATX_HTTP_RETRY_RESPONSE | attempt={attempt} | max={StratX.stratx_http_max_attempts} | status={response.status_code} | sym={order_info.get('symbol')} | side={order_info.get('side')} | qty={order_info.get('quantity')} | price={order_info.get('price')} | description={order_info.get('description')} | http={http_ms:.1f}ms | response={response_text}")

                if attempt >= StratX.stratx_http_max_attempts:
                    break

                new_price = self.recalculate_stratx_http_retry_price(order_info)
                current_payload = self.update_stratx_payload_price(current_payload, new_price)

                printt(f"STRATX_HTTP_RETRY_REPRICE | next_attempt={attempt + 1} | sym={order_info.get('symbol')} | side={order_info.get('side')} | qty={order_info.get('quantity')} | price={new_price} | description={order_info.get('description')}")

                time.sleep(StratX.stratx_http_retry_sleep)

            try:
                response_json = response.json()
            except Exception as json_error:
                raise RuntimeError(f"Invalid JSON response | status={response.status_code} | body={response_text} | error={json_error}")

            if response.status_code < 200 or response.status_code >= 300:
                raise RuntimeError(f"HTTP error | status={response.status_code} | body={response_text}")

            data = response_json.get("data")
            if not data or not isinstance(data, list):
                raise RuntimeError(f"Missing data in StratX response | status={response.status_code} | body={response_text}")

            reference_id = data[0].get("reference_id")
            if not reference_id:
                raise RuntimeError(f"Missing reference_id in StratX response | status={response.status_code} | body={response_text}")

            printt(f"STRATX_HTTP_SUCCESS | sym={order_info.get('symbol')} | side={order_info.get('side')} | qty={order_info.get('quantity')} | price={order_info.get('price')} | description={order_info.get('description')} | ref_id={reference_id} | order_queue={order_queue_ms:.1f}ms | http={http_ms:.1f}ms | response={response_text}")

            return reference_id

        except Exception as e:
            request_end_ts = time.perf_counter()
            http_ms = (request_end_ts - request_start_ts) * 1000

            raise RuntimeError(f"StratX order request failed | sym={order_info.get('description') or order_info.get('symbol')} | side={order_info.get('side')} | qty={order_info.get('quantity')} | price={order_info.get('price')} | order_queue={order_queue_ms:.1f}ms | http={http_ms:.1f}ms | error={e}")


    def log_stratx_future_result(self, future, limited_retry_quantity=None):
        try:
            reference_id = future.result()
            self.register_reference_root_id(future, reference_id, limited_retry_quantity)
            printt(f"STRATX_FUTURE_DONE | ref_id={reference_id}")
        except Exception as e:
            with StratX.retry_state_lock:
                root_order_id = StratX.future_root_ids.pop(future, None)
                net_meta = StratX.future_net_meta.pop(future, None)
            if root_order_id and isinstance(net_meta, dict):
                self.clear_unsettled_order(root_order_id, "http_failed")
                self.release_stratx_net(
                    root_order_id,
                    net_meta.get("bucket"),
                    net_meta.get("signed_qty"),
                    "http_failed",
                )
            printt(f"STRATX_FUTURE_FAILED | {e}")

    def get_orderbook_row_value(self, row, key, default=None):
        try:
            if isinstance(row, dict):
                value = row.get(key, default)
            else:
                value = getattr(row, key, default)
            if value is None:
                return default
            if isinstance(value, float) and pd.isna(value):
                return default
            return value
        except Exception:
            return default

    def is_retryable_orderbook_status(self, row):
        try:
            status = str(self.get_orderbook_row_value(row, "status", "")).strip().upper()
            order_message = str(self.get_orderbook_row_value(row, "order_message", "")).strip().upper()

            if status == "CANCEL":
                return True

            if status == "REJECTED":
                return "PRICE" in order_message and "LPP" in order_message

            return False
        except Exception as e:
            printt(f"STRATX_ORDERBOOK_RETRY_STATUS_CHECK_FAILED | error={e} | row={row}")
            return False

    def is_failed_orderbook_status(self, row):
        try:
            status = str(self.get_orderbook_row_value(row, "status", "")).strip().upper()
            return status in ("REJECTED", "CANCEL", "CANCELLED", "ERROR")
        except Exception:
            return False

    def is_net_orderbook_client(self, client_id):
        try:
            net_client_id = str(getattr(cre, "STRATX_NET_CLIENT_ID", "Y05601")).strip().upper()
            if not net_client_id:
                return False
            return str(client_id).strip().upper() == net_client_id
        except Exception:
            return False

    def get_net_meta_from_orderbook_row(self, row):
        try:
            symbol = self.get_retry_pricing_symbol(self.get_orderbook_row_value(row, "symbol", ""))
            right = str(self.get_orderbook_row_value(row, "right", "")).strip().upper()
            side = str(self.get_orderbook_row_value(row, "buyorsell", "")).strip().upper()
            qty = self.get_orderbook_row_value(row, "quantity", None)

            if symbol == "NIFTY" and right in ("CE", "PE"):
                bucket = f"NIFTY_{right}"
            elif symbol == "SENSEX" and right in ("CE", "PE"):
                bucket = f"SENSEX_{right}"
            else:
                return None

            signed_qty = int(float(qty))
            if side not in ("BUY", "B", "1"):
                signed_qty = -signed_qty

            return {
                "bucket": bucket,
                "signed_qty": signed_qty,
            }
        except Exception as e:
            printt(f"STRATX_NET_META_FROM_ORDERBOOK_FAILED | error={e}")
            return None

    def get_retry_freeze_quantity(self, symbol):
        normalized_symbol = str(symbol).strip().upper()
        if normalized_symbol in ("NIFTY", "NIFTY 50"):
            return niftyFreeze
        if normalized_symbol in ("BANKNIFTY", "NIFTY BANK"):
            return bnfFreeze
        if normalized_symbol in ("MIDCPNIFTY", "NIFTY MID SELECT"):
            return midcpniftyFreeze
        if normalized_symbol in ("FINNIFTY", "NIFTY FIN SERVICE"):
            return finniftyFreeze
        if normalized_symbol in ("SENSEX", "BSX"):
            return sensexFreeze
        if normalized_symbol in ("BANKEX", "BKX"):
            return bankex
        return None

    def get_retry_payload_symbol(self, symbol, exchange):
        normalized_symbol = str(symbol).strip().upper()
        normalized_exchange = str(exchange).strip().upper()
        if normalized_exchange == "BSEFO":
            if normalized_symbol == "SENSEX":
                return "BSX"
            if normalized_symbol == "BANKEX":
                return "BKX"
        return normalized_symbol

    def get_retry_pricing_symbol(self, symbol):
        normalized_symbol = str(symbol).strip().upper()
        if normalized_symbol == "BSX":
            return "SENSEX"
        if normalized_symbol == "BKX":
            return "BANKEX"
        return normalized_symbol

    def get_underlying_ltp_for_symbol(self, symbol):
        try:
            normalized_symbol = self.get_retry_pricing_symbol(symbol)

            if normalized_symbol in ("NIFTY", "NIFTY 50"):
                channel = "NIFTY 50"
            elif normalized_symbol == "SENSEX":
                channel = "SENSEX"
            else:
                return None

            tt0 = time.perf_counter()
            cached = StratX.redis_underlying_ltp_cache.get(channel)
            if cached is not None:
                cached_at, cached_result = cached
                if tt0 - cached_at <= StratX.redis_underlying_ltp_cache_ttl:
                    return cached_result

            underlying_ltp = get_underlying_ltp(channel)
            StratX.redis_underlying_ltp_cache[channel] = (time.perf_counter(), underlying_ltp)

            return underlying_ltp
        except Exception as e:
            printt(f"Error in get_underlying_ltp_for_symbol: {e}")
            return None

    def should_skip_itm_order(self, symbol, right, strike):
        try:
            option_type = str(right).strip().upper()
            if option_type not in ("CE", "PE") or strike is None:
                return False

            normalized_symbol = self.get_retry_pricing_symbol(symbol)

            if normalized_symbol in ("NIFTY", "NIFTY 50"):
                strike_step = 50
                itm_offsets = 2
            elif normalized_symbol in ("SENSEX", "BSX"):
                strike_step = 100
                itm_offsets = 6
            else:
                return False

            underlying_price = self.get_underlying_ltp_for_symbol(normalized_symbol)
            if underlying_price is None:
                printt(f"Skipping ITM check as underlying price not found | symbol={normalized_symbol}")
                return False

            strike_price = float(strike)
            atm_strike = int((underlying_price + strike_step / 2) // strike_step) * strike_step

            if option_type == "CE":
                minimum_allowed_strike = atm_strike - (itm_offsets * strike_step)
                if strike_price < minimum_allowed_strike:
                    printt(f"Skipping CE beyond {itm_offsets} ITM offsets | symbol={normalized_symbol} | spot={underlying_price} | atm={atm_strike} | strike={strike_price}")
                    return True

            elif option_type == "PE":
                maximum_allowed_strike = atm_strike + (itm_offsets * strike_step)
                if strike_price > maximum_allowed_strike:
                    printt(f"Skipping PE beyond {itm_offsets} ITM offsets | symbol={normalized_symbol} | spot={underlying_price} | atm={atm_strike} | strike={strike_price}")
                    return True

            return False
        except Exception as e:
            printt(f"Error in ITM check: {e}")
            return False

    def get_retry_instrument_details(self, symbol, exchange, expiry, right, strike):
        try:
            self.load_instrument_master()

            normalized_symbol = self.get_retry_pricing_symbol(symbol)
            normalized_exchange = str(exchange).strip().upper()
            normalized_expiry = str(expiry).strip()
            normalized_right = str(right).strip().upper()
            normalized_strike = None if normalized_right == "FUT" else float(strike)

            cached = StratX.retry_instrument_by_key.get(
                (normalized_exchange, normalized_symbol, normalized_expiry, normalized_right, normalized_strike)
            )
            if cached is not None:
                return cached

            if StratX.inst_df is None:
                return None, None

            if normalized_right == "CE":
                option_type = "3"
            elif normalized_right == "PE":
                option_type = "4"
            elif normalized_right == "FUT":
                option_type = "1"
            else:
                return None, None

            filtered = StratX.inst_df[
                (StratX.inst_df["exchange_segment_normalized"] == normalized_exchange) &
                (StratX.inst_df["name_normalized"] == normalized_symbol) &
                (StratX.inst_df["contract_expiration_yyyymmdd"] == normalized_expiry) &
                (StratX.inst_df["option_type_normalized"] == option_type)
            ]

            if normalized_right != "FUT":
                filtered = filtered[StratX.inst_df.loc[filtered.index, "strike_price_numeric"] == normalized_strike]

            if filtered.empty:
                return None, None

            row = filtered.iloc[0]
            description = str(row["Description"]).strip()
            tick_size = float(row["tick_size_numeric"])
            StratX.retry_instrument_by_key[
                (normalized_exchange, normalized_symbol, normalized_expiry, normalized_right, normalized_strike)
            ] = (description, tick_size)
            return description, tick_size
        except Exception as e:
            printt(f"Error in get_retry_instrument_details: {e}")
            return None, None

    def retry_single_orderbook_row(self, row, root_order_id, client_ids, retry_batch_start_ts=None, *, retry_no, buffer_percent):
        try:
            url = f"https://{cre.stratX_url}/api/v1/orders/place-order/"
            symbol = str(self.get_orderbook_row_value(row, "symbol", "")).strip().upper()
            exchange = str(self.get_orderbook_row_value(row, "exchange", "")).strip().upper()
            segment = str(self.get_orderbook_row_value(row, "segment", "")).strip().upper()
            right = str(self.get_orderbook_row_value(row, "right", "")).strip().upper()
            side = str(self.get_orderbook_row_value(row, "buyorsell", "")).strip().upper()
            strategy_name = str(self.get_orderbook_row_value(row, "strategy_name", cre.strategy_name)).strip()
            expiry = str(self.get_orderbook_row_value(row, "expiry", "")).strip()

            retry_single_start_ts = time.perf_counter()
            timing_ctx = {
                "worker_dequeue_ts": retry_single_start_ts,
                "broker_entry_ts": retry_single_start_ts,
            }

            if not symbol or not exchange or not segment or not right or not side or not expiry:
                raise ValueError(f"Missing retry row fields: {row}")

            order_meta = self.get_order_meta(root_order_id)
            if not order_meta:
                raise ValueError(f"Original order metadata missing for root_id={root_order_id}")

            reference_id = str(self.get_orderbook_row_value(row, "reference_id", "")).strip()
            limited_quantity = order_meta.get("limited_retry_quantities", {}).get(reference_id)
            quantity = int(float(order_meta.get("quantity", 0) if limited_quantity is None else limited_quantity))
            source_exit_quantity = order_meta.get("source_exit_quantity", 0)
            if order_meta.get("is_source_exit") is True:
                source_exit_quantity = quantity
            if quantity <= 0:
                raise ValueError(f"Invalid original retry quantity for root_id={root_order_id}: {quantity}")

            strike = self.get_orderbook_row_value(row, "strike", None)
            if right == "FUT":
                strike = None
            else:
                strike = float(strike)

            pricing_symbol = self.get_retry_pricing_symbol(symbol)
            payload_symbol = self.get_retry_payload_symbol(symbol, exchange)
            freez = self.get_retry_freeze_quantity(symbol)
            if freez is None:
                raise ValueError(f"Retry freeze quantity not found for symbol={symbol}")

            description, tick_size = self.get_retry_instrument_details(
                pricing_symbol,
                exchange,
                expiry,
                right,
                strike,
            )
            if not description or tick_size is None:
                raise ValueError(f"Retry instrument details not found | symbol={pricing_symbol} exchange={exchange} expiry={expiry} right={right} strike={strike}")

            _t0 = time.perf_counter()
            force_zero_price = retry_no == StratX.max_orderbook_retries
            price = 0
            if not force_zero_price:
                cache_symbol = None
                if right in ("CE", "PE") and strike is not None:
                    expiry_ddmmmyy = self.to_ddmmmyy(expiry)
                    cache_symbol = build_cache_symbol(pricing_symbol, expiry_ddmmmyy, strike, right)

                price = price_from_avg_ltp_or_fallback(
                    side=side,
                    tick_size=tick_size,
                    cache_symbol=cache_symbol,
                    redis_expiries=self.redis_option_expiries,
                    underlying=pricing_symbol,
                    expiry=self.to_yyyymmdd(expiry),
                    buffer_percent=buffer_percent,
                )
            timing_ctx["price_calc_ms"] = (time.perf_counter() - _t0) * 1000

            printt(f"STRATX_ORDERBOOK_RETRY_SUBMIT | root_id={root_order_id} | clients={len(client_ids)} | sym={payload_symbol} | side={side} | qty={quantity} | price={price} | description={description} | retry_ref_source={self.get_orderbook_row_value(row, 'reference_id', '')} | retry_no={retry_no} | force_zero_price={force_zero_price} | buffer_percent={buffer_percent}")

            net_meta = None
            if any(self.is_net_orderbook_client(client_id) for client_id in client_ids):
                if limited_quantity is not None or source_exit_quantity > 0:
                    bucket = self.get_stratx_net_bucket(payload_symbol, right)
                    if bucket:
                        net_meta = {"bucket": bucket, "signed_qty": self.get_signed_qty(side, quantity)}
                else:
                    net_meta = self.get_net_meta_from_orderbook_row(row)

            return self.place_stratx_single_order(
                url,
                strategy_name,
                payload_symbol,
                strike,
                expiry,
                side,
                quantity,
                price,
                exchange,
                segment,
                right,
                freez,
                csv_read_ts=retry_batch_start_ts,
                timing_ctx=timing_ctx,
                root_order_id=root_order_id,
                client_ids=client_ids,
                description=description,
                net_meta=net_meta,
                source_order_id=order_meta.get("source_order_id", ""),
                source_exit_quantity=source_exit_quantity,
                retry_quantity_limited=limited_quantity is not None,
                force_zero_price=force_zero_price,
                buffer_percent=buffer_percent,
            )
        except Exception as e:
            printt(f"STRATX_ORDERBOOK_RETRY_SUBMIT_FAILED | root_id={root_order_id} | error={e}")
            return []

    def get_retry_group_key(self, root_order_id, reference_id, retry_no, row, buffer_percent):
        try:
            strike = self.get_orderbook_row_value(row, "strike", "")
            return (
                str(root_order_id),
                str(reference_id),
                int(retry_no),
                buffer_percent,
                str(self.get_orderbook_row_value(row, "symbol", "")).strip().upper(),
                str(self.get_orderbook_row_value(row, "exchange", "")).strip().upper(),
                str(self.get_orderbook_row_value(row, "segment", "")).strip().upper(),
                str(self.get_orderbook_row_value(row, "right", "")).strip().upper(),
                str(self.get_orderbook_row_value(row, "buyorsell", "")).strip().upper(),
                str(self.get_orderbook_row_value(row, "strategy_name", cre.strategy_name)).strip(),
                str(self.get_orderbook_row_value(row, "expiry", "")).strip(),
                "" if strike is None else str(strike).strip(),
            )
        except Exception as e:
            printt(f"STRATX_ORDERBOOK_RETRY_GROUP_KEY_FAILED | error={e} | row={row}")
            return None
    
    def retry_failed_orderbook_orders(self, rows):
        try:
            if not rows:
                return
            if not StratX.retry_state_loaded:
                self.load_retry_state()
            retry_batch_start_ts = time.perf_counter()

            eligible_groups = {}

            for row in rows:
                try:
                    status = str(self.get_orderbook_row_value(row, "status", "")).strip().upper()
                    if not self.is_failed_orderbook_status(row):
                        continue

                    reference_id = str(self.get_orderbook_row_value(row, "reference_id", "")).strip()
                    if not reference_id:
                        continue

                    client_id = str(self.get_orderbook_row_value(row, "client_id", "")).strip()
                    if not client_id:
                        continue

                    should_release_net = False
                    release_reason = ""
                    retryable_status = self.is_retryable_orderbook_status(row)

                    with StratX.retry_state_lock:
                        reference_map = StratX.retry_state.setdefault("reference_id_to_root_id", {})
                        root_order_id = reference_map.get(reference_id)

                        if not root_order_id:
                            continue

                        if not retryable_status:
                            should_release_net = True
                            release_reason = f"orderbook_terminal_{status.lower()}"
                        else:
                            root_state = self.get_retry_root_state(root_order_id)
                            retry_counts = root_state["retry_count_by_client"]
                            processed_refs_by_client = root_state["processed_refs_by_client"]
                            client_processed_refs = processed_refs_by_client.setdefault(client_id, set())

                            if reference_id in client_processed_refs:
                                continue

                            retry_count = int(retry_counts.get(client_id, 0))
                            if retry_count >= StratX.max_orderbook_retries:
                                client_processed_refs.add(reference_id)
                                StratX.retry_state_dirty = True
                                should_release_net = True
                                release_reason = "orderbook_max_retry_reached"
                            else:
                                retry_no = retry_count + 1
                                client_processed_refs.add(reference_id)
                                retry_counts[client_id] = retry_no
                                StratX.retry_state_dirty = True

                    if should_release_net:
                        if self.is_net_orderbook_client(client_id):
                            self.release_stratx_net_from_orderbook(root_order_id, row, release_reason)
                        continue

                    buffer_percent = 30
                    if retry_no == StratX.max_orderbook_retries:
                        buffer_percent = 0
                    elif status == "REJECTED":
                        buffer_percent = max(10, 30 - 10 * retry_no)

                    group_key = self.get_retry_group_key(root_order_id, reference_id, retry_no, row, buffer_percent)
                    if group_key is None:
                        if self.is_net_orderbook_client(client_id):
                            self.release_stratx_net_from_orderbook(root_order_id, row, "orderbook_retry_group_failed")
                        continue

                    group = eligible_groups.setdefault(
                        group_key,
                        {
                            "row": row,
                            "root_order_id": root_order_id,
                            "retry_no": retry_no,
                            "buffer_percent": buffer_percent,
                            "client_ids": [],
                            "client_id_set": set(),
                        },
                    )
                    if client_id not in group["client_id_set"]:
                        group["client_ids"].append(client_id)
                        group["client_id_set"].add(client_id)
                    if self.is_net_orderbook_client(client_id):
                        group["row"] = row

                except Exception as row_error:
                    printt(f"STRATX_ORDERBOOK_RETRY_ROW_ERROR | ref_id={self.get_orderbook_row_value(row, 'reference_id', '')} | client_id={self.get_orderbook_row_value(row, 'client_id', '')} | error={row_error}")

            for group in eligible_groups.values():
                try:
                    client_ids = group["client_ids"]
                    if not client_ids:
                        continue
                    retry_orders = self.retry_single_orderbook_row(
                        group["row"],
                        group["root_order_id"],
                        client_ids,
                        retry_batch_start_ts,
                        retry_no=group["retry_no"],
                        buffer_percent=group["buffer_percent"],
                    )
                    if not retry_orders:
                        row_client_id = str(self.get_orderbook_row_value(group["row"], "client_id", "")).strip()
                        if self.is_net_orderbook_client(row_client_id):
                            self.release_stratx_net_from_orderbook(
                                group["root_order_id"],
                                group["row"],
                                "orderbook_retry_submit_failed",
                            )
                except Exception as group_error:
                    row_client_id = str(self.get_orderbook_row_value(group.get("row"), "client_id", "")).strip()
                    if self.is_net_orderbook_client(row_client_id):
                        self.release_stratx_net_from_orderbook(
                            group.get("root_order_id"),
                            group.get("row"),
                            "orderbook_retry_group_error",
                        )
                    printt(f"STRATX_ORDERBOOK_RETRY_GROUP_SUBMIT_ERROR | root_id={group.get('root_order_id')} | clients={len(group.get('client_ids', []))} | error={group_error}")

        except Exception as e:
            printt(f"Error in retry_failed_orderbook_orders: {e}")

    def place_stratx_single_order(self, url, strategy_name, symbol, strike, expiry, side, quantity, price, exchange, segment, right, freez, lot_size=None, csv_read_ts=None, timing_ctx=None, root_order_id=None, client_ids=None, description=None, net_meta=None, reconciliation_key=None, source_order_id="", *, source_exit_quantity=0, retry_quantity_limited=False, force_zero_price=False, buffer_percent=30):
        try:
            if reconciliation_key and not self.is_stratx_reconciliation_enabled():
                return []
            submitted_future = False
            reserved_net_meta = None
            is_new_root_order = root_order_id is None
            single_order_entry_ts = time.perf_counter()
            if timing_ctx is not None:
                timing_ctx["single_order_enter_ts"] = single_order_entry_ts

            exit_quantity = min(max(0, int(source_exit_quantity)), max(0, quantity))
            if is_new_root_order and 0 < exit_quantity < quantity:
                exit_quantity = self.floor_to_lot_size(exit_quantity, lot_size)

            dropped_retry_quantity = 0
            if (not exit_quantity or exit_quantity < quantity) and self.should_skip_itm_order(symbol, right, strike):
                if not exit_quantity:
                    return []
                printt(f"STRATX_ITM_ENTRY_SKIPPED | sym={symbol} | strike={strike} | entry_qty={quantity - exit_quantity} | exit_qty={exit_quantity}")
                if not is_new_root_order:
                    dropped_retry_quantity = quantity - exit_quantity
                    retry_quantity_limited = True
                quantity = exit_quantity

            if is_new_root_order:
                net_allowed, adjusted_quantity, reserved_net_meta = self.reserve_stratx_net(symbol, right, side, quantity, lot_size)

                if not net_allowed:
                    return []

                if adjusted_quantity != quantity:
                    printt(f"STRATX_NET_ORDER_QTY_ADJUSTED | sym={symbol} | right={right} | side={side} | original_qty={quantity} | adjusted_qty={adjusted_quantity}")
                    quantity = adjusted_quantity

                if net_meta is None:
                    net_meta = reserved_net_meta

            payload_client_ids = [] if client_ids is None else list(client_ids)

            payload = json.dumps({
                "id": cre.id,
                "secret_key": cre.secret_key,
                "orders": [
                    {
                        "client_ids": payload_client_ids,
                        "strategy_name": strategy_name,
                        "symbol": symbol,
                        "strike": strike,
                        "expiry": expiry,
                        "buyorsell": side,
                        "producttype": "DELIVERY",
                        "ordertype": "LIMIT",
                        "quantity": quantity,
                        "price": price,
                        "exchange": exchange,
                        "segment": segment,
                        "validity": "DAY",
                        "amoorder": "N",
                        "disclosedquantity": 0,
                        "triggerprice": 0,
                        "lmt_price_inc": 4,
                        "lmt_price_inc_type": "PTS",
                        "lmt_price_attempt": 10,
                        "lmt_price_atmp_sleep": 500,
                        "lmt_price_alternative": "CANCEL",
                        "lmt_order_extend_lmt": 1000,
                        "sectype": "IND",
                        "right": right,
                        "trigger": str(source_order_id).strip() or "Entry",
                        "quantity_split": freez,
                        "order_action": ""
                    }
                ]
            })

            headers = {'Content-Type': 'application/json'}

            submitted_ts = time.perf_counter()

            if root_order_id is None:
                root_order_id = str(uuid.uuid4())

            order_meta = {
                "quantity": int(float(quantity)),
                "symbol": symbol,
                "strike": strike,
                "expiry": expiry,
                "side": side,
                "exchange": exchange,
                "segment": segment,
                "right": right,
                "strategy_name": strategy_name,
                "description": description,
                "source_order_id": str(source_order_id).strip(),
                "source_exit_quantity": min(exit_quantity, quantity),
            }
            if reconciliation_key:
                order_meta["reconciliation_key"] = str(reconciliation_key)
            self.register_order_meta(root_order_id, order_meta)
            if is_new_root_order and not reconciliation_key:
                self.register_unsettled_order(root_order_id, order_meta)

            order_info = {
                "client_ids": payload_client_ids,
                "symbol": symbol,
                "side": side,
                "quantity": quantity,
                "price": price,
                "force_zero_price": force_zero_price,
                "buffer_percent": buffer_percent,
                "exchange": exchange,
                "segment": segment,
                "strategy_name": strategy_name,
                "strike": strike,
                "expiry": expiry,
                "right": right,
                "description": description,
                "submitted_ts": submitted_ts,
                "root_order_id": root_order_id,
            }

            future = StratX.stratx_order_pool.submit(
                self.send_stratx_order_request,
                url,
                headers,
                payload,
                order_info,
            )

            if dropped_retry_quantity and net_meta:
                self.rollback_stratx_net_meta(
                    {"bucket": net_meta["bucket"], "signed_qty": self.get_signed_qty(side, dropped_retry_quantity)},
                    "itm_retry_entry_skipped",
                )
                net_meta = {**net_meta, "signed_qty": self.get_signed_qty(side, quantity)}
            self.register_future_root_id(future, root_order_id, net_meta)
            if reconciliation_key:
                reconciliation_manager = getattr(self, "reconciliation_manager", None)
                if reconciliation_manager is not None:
                    try:
                        reconciliation_manager.mark_correction_submitted(str(reconciliation_key), root_order_id, quantity, side)
                    except Exception as reconciliation_error:
                        printt(f"STRATX_RECON_SUBMIT_STATE_FAILED | root_id={root_order_id} | error={reconciliation_error}")

            callback = self.log_stratx_future_result
            if retry_quantity_limited:
                callback = partial(callback, limited_retry_quantity=quantity)
            future.add_done_callback(callback)
            submitted_future = True

            if csv_read_ts is not None:
                after_submit_ms = (time.perf_counter() - csv_read_ts) * 1000
                ctx = timing_ctx or {}

                worker_dequeue_ts = ctx.get("worker_dequeue_ts")
                broker_entry_ts = ctx.get("broker_entry_ts")
                single_order_enter_ts = ctx.get("single_order_enter_ts")

                queue_ms = (worker_dequeue_ts - csv_read_ts) * 1000 if worker_dequeue_ts else -1.0
                price_ms = ctx.get("price_calc_ms", -1.0)
                e2e_ms = after_submit_ms

                broker_total_ms = (
                    (single_order_enter_ts - broker_entry_ts) * 1000
                    if broker_entry_ts and single_order_enter_ts
                    else -1.0
                )

                broker_prep_ms = broker_total_ms
                if price_ms > 0:
                    broker_prep_ms -= price_ms

                if broker_prep_ms < 0:
                    broker_prep_ms = 0.0

                printt(f"ORDER_SUBMIT_TIMING | sym={symbol} | side={side} | qty={quantity} | price={price} | total={e2e_ms:.1f}ms | queue={queue_ms:.1f}ms | broker_prep={broker_prep_ms:.1f}ms | price_calc={price_ms:.1f}ms")
            else:
                printt(f"ORDER_SUBMIT_TIMING | sym={symbol} | side={side} | qty={quantity} | price={price} | total=-1.0ms | queue=-1.0ms | broker_prep=-1.0ms | price_calc=-1.0ms")

            return [future]

        except Exception as e:
            if root_order_id is not None and (isinstance(reserved_net_meta, dict) or isinstance(net_meta, dict)):
                self.clear_unsettled_order(root_order_id, "submit_failed")
            if reserved_net_meta and not submitted_future:
                try:
                    self.rollback_stratx_net_meta(reserved_net_meta, "stratx_submit_exception")
                except Exception as rollback_error:
                    printt(f"STRATX_NET_SUBMIT_ROLLBACK_FAILED | error={rollback_error}")
            printt(f"Error submitting {exchange} order future: {e}")
            return []


    def placeOrderStratX_NSE(self, name, side, trade, csv_read_ts=None, timing_ctx=None, strategy_name=getattr(cre, "strategy_name", None), *, source_exit_quantity=0):
        try:
            if timing_ctx is not None:
                timing_ctx["broker_entry_ts"] = time.perf_counter()
            url = f"https://{cre.stratX_url}/api/v1/orders/place-order/"

            global niftyFreeze
            global bnfFreeze
            global midcpniftyFreeze
            global finniftyFreeze

            if name.upper() == 'NIFTY':
                freez = niftyFreeze
            elif name.upper() == 'BANKNIFTY':
                freez = bnfFreeze
            elif name.upper() == 'MIDCPNIFTY':
                freez = midcpniftyFreeze
            elif name.upper() == 'FINNIFTY':
                freez = finniftyFreeze

            price = float(trade[15])
            if StratX.inst_df is None:
                self.load_instrument_master()
            normalized_name = str(name).strip().upper()

            tick_size = StratX.tick_size_by_name.get(normalized_name)
            lot_size = StratX.lot_size_by_name.get(normalized_name)
            if lot_size is None:
                if normalized_name == "NIFTY":
                    lot_size = 65
                elif normalized_name == "SENSEX":
                    lot_size = 20
                else:
                    raise ValueError(f"Lot size not found for {name}")
            if tick_size is None:
                row = StratX.inst_df.loc[
                    StratX.inst_df["name_normalized"] == normalized_name,
                    "tick_size_numeric"
                ]
                if row.empty:
                    raise ValueError(f"Tick size not found for {name}")
                tick_size = float(row.iat[0])

            description = str(trade[7]).strip()
            source_order_id = str(trade[23]).strip()
            inst_type = str(trade[2]).strip().upper()

            if inst_type.startswith("FUT"):
                right = "FUT"
                segment = "NFO-FUT"
                strike = None
            else:
                right = str(trade[6]).strip().upper()  # CE / PE
                segment = "NFO-OPT"
                strike = float(trade[5])

            expiry_yyyymmdd = self.to_yyyymmdd(trade[4])

            is_option = right in ("CE", "PE") and strike is not None
            if is_option and normalized_name == "NIFTY" and self.strike_offset != 0:
                shifted_strike = self.get_shifted_strike(name, right, strike, offset=self.strike_offset)
                if shifted_strike is None:
                    raise ValueError(f"NSE: Shifted strike unavailable | symbol={name} right={right} strike={strike}")

                shifted_description = self.get_option_description(name, expiry_yyyymmdd, right, shifted_strike)
                if not shifted_description:
                    raise ValueError(f"NSE: Shifted contract not found | symbol={name} expiry={expiry_yyyymmdd} right={right} strike={shifted_strike}")
                strike, description = shifted_strike, shifted_description

            if is_option:
                lot_size = self.get_option_lot_size(name, expiry_yyyymmdd, right, strike, lot_size)
            qty = scale_copy_quantity(trade[14], self.multiplier, lot_size)
            if qty <= 0:
                return []
            exit_qty = scale_copy_quantity(source_exit_quantity, self.multiplier, lot_size)

            cache_symbol = None
            if strike is not None:
                expiry_ddmmmyy = self.to_ddmmmyy(trade[4])
                cache_symbol = build_cache_symbol(name, expiry_ddmmmyy, strike, right)

            price_start = time.perf_counter()
            price = price_from_avg_ltp_or_fallback(
                side=side, tick_size=tick_size, cache_symbol=cache_symbol,
                redis_expiries=self.redis_option_expiries, underlying=normalized_name,
                expiry=expiry_yyyymmdd if is_option else None,
            )
            if timing_ctx is not None:
                timing_ctx["price_calc_ms"] = timing_ctx.get("price_calc_ms", 0.0) + ((time.perf_counter() - price_start) * 1000)

            return self.place_stratx_single_order(
                url, strategy_name, name, strike, expiry_yyyymmdd, side, qty, price, "NSEFO", segment,
                right, freez, lot_size, csv_read_ts, timing_ctx, description=description,
                source_order_id=source_order_id, source_exit_quantity=exit_qty,
            )

        except Exception as e:
            printt(f"Error placing StratX NSE order: {e}")
            return []


    def placeOrderStratX_BSE(self, name, side, trade, csv_read_ts=None, timing_ctx=None, strategy_name=getattr(cre, "strategy_name", None), *, source_exit_quantity=0):
        try:
            if timing_ctx is not None:
                timing_ctx["broker_entry_ts"] = time.perf_counter()
            global sensexFreeze
            global bankex

            url = f"https://{cre.stratX_url}/api/v1/orders/place-order/"

            exchange_instrument_id = str(trade[4]).strip()
            description = str(trade[5]).strip()
            source_order_id = str(trade[16]).strip()

            symbol, strike, expiry, right, tick_size, lot_size = self.get_bse_contract_details(exchange_instrument_id)

            if not symbol:
                return []

            if symbol == 'BANKEX':
                freez = bankex
                name = 'BKX'
            elif symbol == 'SENSEX':
                freez = sensexFreeze
                name = 'BSX'
            else:
                raise ValueError(f"Unknown BSE symbol for freeze qty: {symbol}")
            
            if lot_size is None:
                if symbol == "SENSEX":
                    lot_size = 20
                elif symbol == "NIFTY":
                    lot_size = 65
                else:
                    raise ValueError(f"Lot size not found for {symbol}")

            price = float(trade[8])

            # Decide segment based on instrument type
            if right == "FUT":
                segment = "BFO-FUT"
            else:
                segment = "BFO-OPT"

            is_sensex_option = symbol == "SENSEX" and right in ("CE", "PE") and strike is not None
            if is_sensex_option and self.strike_offset != 0:
                shifted_strike = self.get_shifted_strike(symbol, right, strike, offset=self.strike_offset)
                if shifted_strike is None:
                    raise ValueError(f"BSE: Shifted strike unavailable | symbol={symbol} right={right} strike={strike}")

                shifted_description = self.get_option_description(symbol, expiry, right, shifted_strike)
                if not shifted_description:
                    raise ValueError(f"BSE: Shifted contract not found | symbol={symbol} expiry={expiry} right={right} strike={shifted_strike}")
                strike, description = shifted_strike, shifted_description

            if right in ("CE", "PE") and strike is not None:
                lot_size = self.get_option_lot_size(symbol, expiry, right, strike, lot_size)
            qty = scale_copy_quantity(trade[7], self.multiplier, lot_size)
            if qty <= 0:
                return []
            exit_qty = scale_copy_quantity(source_exit_quantity, self.multiplier, lot_size)

            cache_symbol = None
            if right in ("CE", "PE"):
                expiry_ddmmmyy = self.to_ddmmmyy(expiry)
                cache_symbol = build_cache_symbol(symbol, expiry_ddmmmyy, strike, right)

            price_start = time.perf_counter()
            price = price_from_avg_ltp_or_fallback(
                side=side, tick_size=tick_size, cache_symbol=cache_symbol,
                redis_expiries=self.redis_option_expiries, underlying=symbol, expiry=expiry,
            )
            if timing_ctx is not None:
                timing_ctx["price_calc_ms"] = timing_ctx.get("price_calc_ms", 0.0) + ((time.perf_counter() - price_start) * 1000)

            return self.place_stratx_single_order(
                url, strategy_name, name, strike, expiry, side, qty, price, "BSEFO", segment, right,
                freez, lot_size, csv_read_ts, timing_ctx, description=description,
                source_order_id=source_order_id, source_exit_quantity=exit_qty,
            )

        except Exception as e:
            printt(f"Error placing StratX BSE order: {e}")
            return []


    def getOrderStatus(self, orderId):
        try:
            if not orderId:
                return None

            for i in range(10):
                try:
                    df = pd.read_csv('trades.csv')
                    res = df[df['reference_id'] == orderId].to_dict(orient='records')
                    if res:
                        return res[0]
                    time.sleep(2)
                except Exception as e:
                    printt(f"StratX order status retry {i}: {e}")
                    time.sleep(2)

            printt(f"No order update for orderId {orderId}")
            return None

        except Exception as e:
            printt(f"Error in StratX getOrderStatus: {e}")
            return None


    def getOrderBookALL(self):
        try:
            page_size = 5000
            page_number = 1
            max_pages = 100
            all_data = []

            payload = json.dumps({
                "id": cre.id,
                "secret_key": cre.secret_key,
                "status": ["REJECTED", "CANCEL", "ERROR"]
                })
            headers = {
            'Content-Type': 'application/json'
            }

            while page_number <= max_pages:
                url = f"https://{cre.stratX_url}/api/v1/reports/order/fields/?page_size={page_size}&page_number={page_number}"
                response = requests.request("POST", url, headers=headers, data=payload)
                page_response = response.json()

                if not isinstance(page_response, dict):
                    return page_response

                page_data = page_response.get("data")
                if not isinstance(page_data, list):
                    return page_response

                all_data.extend(page_data)

                if len(page_data) != page_size:
                    page_response["data"] = all_data
                    return page_response

                page_number += 1

            page_response["data"] = all_data
            return page_response

        except Exception as e:
            printt(f"Error in StratX getOrderBookALL: {e}")
            return None
