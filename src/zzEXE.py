import tkinter as tk
from tkinter import ttk, messagebox, simpledialog
from tkinter.scrolledtext import ScrolledText
import threading
import sys
import io
import os
import importlib
import queue
import time
import datetime
import math
from pathlib import Path

repository_root = str(Path(__file__).resolve().parent.parent)
if repository_root not in sys.path:
    sys.path.insert(0, repository_root)

def acquire_instance_mutex(folder):
    """Keep one GUI process per installation folder in this Windows session."""
    if os.name != "nt":
        return None
    import ctypes
    import hashlib
    from ctypes import wintypes

    kernel32 = ctypes.WinDLL("kernel32", use_last_error=True)
    kernel32.CreateMutexW.argtypes = (ctypes.c_void_p, wintypes.BOOL, wintypes.LPCWSTR)
    kernel32.CreateMutexW.restype = wintypes.HANDLE
    kernel32.CloseHandle.argtypes = (wintypes.HANDLE,)
    kernel32.CloseHandle.restype = wintypes.BOOL
    folder_key = hashlib.sha256(os.path.normcase(os.path.realpath(folder)).encode("utf-8")).hexdigest()
    ctypes.set_last_error(0)
    handle = kernel32.CreateMutexW(None, False, "Local\\CopyTrade_" + folder_key)
    error = ctypes.get_last_error()
    if not handle:
        raise ctypes.WinError(error)
    if error == 183:  # ERROR_ALREADY_EXISTS
        kernel32.CloseHandle(handle)
        messagebox.showinfo("Copy Trade", "Copy Trade is already running from this folder.")
        raise SystemExit(0)
    return handle  # Keep open until process exit; Windows also closes it after a crash.


# Acquire before loading account configuration or constructing the GUI.
_instance_mutex = acquire_instance_mutex(repository_root)

import credentials as cre
importlib.reload(cre)

from src import heading as hed
from src.utils.async_logger import printt, shutdown_logging
from src.utils.broker_helpers import STRIKE_OFFSETS, parse_copy_multiplier
from src.utils.margin_limits import calculate_margin_net_limits, format_margin_inr, parse_manual_margin, read_stratx_margin

data = hed.data
copy_trade_paused = threading.Event()
started_strike_mode = None
started_stratx_margin = None
greek_position_monitor_view = ("Start Algo to check positions", ())

GUI_LOG_QUEUE = queue.SimpleQueue()
GUI_LOG_BATCH_SIZE = 500
GUI_LOG_IDLE_POLL_MS = 10
ERROR_PREFIX_MARKERS = ("ERROR", "FAILED", "REJECTED", "FAILURE")
ERROR_EXACT_PREFIXES = {
    "GREEK_CONNECTION_RESET_RETRY",
    "GREEK_HTTP_RETRY",
    "GREEK_HTTP_RETRY_RESPONSE",
    "GREEK_NET_LIMIT_SKIP",
    "GREEK_NET_ORDER_QTY_ADJUSTED",
    "GREEK_NET_PARTIAL_ALLOWED",
    "GREEK_NET_RELEASE",
    "GREEK_NET_ROLLBACK",
    "GREEK_ORDERBOOK_RETRY_SKIP",
    "GREEK_ORDERBOOK_RETRY_ENQUEUE",
    "GREEK_PRICE_FALLBACK",
    "GREEK_MARGIN_FETCH_FAILED",
    "GREEK_STRIKE_CONTRACT_MISSING",
    "ORDERID SAVING SKIP",
    "QUEUE LOAD",
    "RATE LIMIT HIT",
    "REDIS_ACTIVE_SWITCH",
    "STRATX_NET_SYNC_SKIPPED",
    "STRATX_CONNECTION_RESET_RETRY",
    "STRATX_HTTP_RETRY_REPRICE",
    "STRATX_HTTP_RETRY_RESPONSE",
    "STRATX_NET_LIMIT_SKIP",
    "STRATX_NET_ORDERBOOK_RELEASE_SKIPPED",
    "STRATX_NET_ORDER_QTY_ADJUSTED",
    "STRATX_NET_PARTIAL_ALLOWED",
    "STRATX_NET_RELEASE",
    "STRATX_NET_RELEASE_SKIPPED",
    "STRATX_NET_ROLLBACK",
    "STRATX_ORDERBOOK_RETRY_SUBMIT",
    "STRATX_RECON_CORRECTION_SKIPPED",
    "STRATX_RECON_SKIPPED",
    "STRATX_RECON_STATE_COOLDOWN_SKIPPED",
    "STRATX_RECON_STATE_PENDING_SKIPPED",
}


def get_log_prefix(line):
    message = str(line).strip()
    if message.startswith("[") and "] : " in message:
        message = message.split("] : ", 1)[1].strip()
    return message.split(" | ", 1)[0].strip()


def is_error_log_line(line, is_stderr=False):
    if is_stderr:
        return True

    prefix = get_log_prefix(line).upper()
    if not prefix:
        return False
    if prefix.startswith(("[WARN]", "[ERROR")):
        return True
    if any(marker in prefix for marker in ERROR_PREFIX_MARKERS):
        return True
    if prefix in ERROR_EXACT_PREFIXES:
        return True
    if prefix.endswith(("_ROW_SKIPPED", "_OVER_LIMIT", "_MISSING", "_MISMATCH")):
        return True
    if prefix.startswith(("INSTRUMENT MASTER UPDATES", "INVALID TRADE DATA", "INVALID BSE TRADE DATA", "INSTRUMENT FILE NOT FOUND", "NO ORDER UPDATE", "PRICE NOT PRESENT", "SKIPPING CE BEYOND", "SKIPPING ITM CHECK", "SKIPPING PE BEYOND", "SYMBOL NOT WHITELISTED", "THE FOLDER", "THIS IS FINAL STATUS OF ORDER")):
        return True
    if "HEADER MISMATCH" in prefix or prefix.endswith("COPY FILTER CONFIGURATION MISSING"):
        return True
    if prefix.endswith(" PAUSED: SKIPPED") or " PAUSED: SKIPPED " in prefix or prefix.endswith(" SKIP DELAY"):
        return True
    return "ORDER STATUS RETRY" in prefix


class RedirectText(io.StringIO):
    def __init__(self, stream_name):
        super().__init__()
        self.stream_name = stream_name

    def write(self, string):
        if string:
            GUI_LOG_QUEUE.put((self.stream_name, str(string)))
        return len(string)

    def flush(self):
        GUI_LOG_QUEUE.put((self.stream_name, None))

def exec_script(script_name, on_complete):
    try:
        with open(script_name, 'r') as f:
            code = f.read()
        exec(code, globals())
    except Exception as e:
        print(f"[Error executing {script_name}]: {e}")
    finally:
        on_complete()

def get_start_config_errors():
    errors = []
    broker_name = cre.broker.upper()

    try:
        parse_copy_multiplier(getattr(cre, "multiplier", None))
    except ValueError as error:
        errors.append(str(error))

    if not str(getattr(cre, "copy_source_id", "") or "").strip():
        errors.append("copy_source_id is missing or empty")

    source_strategy_names = getattr(cre, "source_strategy_names", [])
    if not isinstance(source_strategy_names, (list, tuple, set)) or not any(str(name).strip() for name in source_strategy_names):
        errors.append("source_strategy_names must contain at least one strategy")

    if broker_name == "GREEK" and not str(getattr(cre, "greek_broker", "") or "").strip():
        errors.append('Add greek_broker in credentials.py (for example, greek_broker = "SHAREINDIA")')

    if broker_name == "GREEK" and not str(getattr(cre, "username", "") or "").strip():
        errors.append("GreekSoft destination username is required for margin-based net limits")

    if broker_name == "STRATX" and not str(getattr(cre, "STRATX_NET_CLIENT_ID", "") or "").strip():
        errors.append("STRATX_NET_CLIENT_ID is missing or empty")

    return errors

def prompt_for_manual_margin(fetch_error):
    amount = None
    done = threading.Event()

    def show_dialog():
        nonlocal amount
        try:
            while True:
                value = simpledialog.askstring(
                    "GreekSoft margin unavailable",
                    f"{fetch_error}\n\n"
                    "Enter the destination account's total margin in rupees, for example 48,74,123.\n"
                    "Choose OK to continue startup or Cancel to stop.",
                    parent=root,
                )
                if value is None:
                    return
                try:
                    amount = parse_manual_margin(value)
                    return
                except ValueError as error:
                    messagebox.showerror("Invalid margin", str(error), parent=root)
        finally:
            done.set()

    root.after(0, show_dialog)
    done.wait()
    return amount

def run_algo():
    global started_strike_mode, started_stratx_margin
    config_errors = get_start_config_errors()
    if config_errors:
        messagebox.showerror("Configuration Error", "Fix these settings before starting:\n\n" + "\n".join(config_errors), parent=root)
        return

    broker_name = cre.broker.upper()
    if broker_name == "STRATX":
        margin_file = Path(repository_root) / "margin.yaml"
        reference_client = str(cre.STRATX_NET_CLIENT_ID).strip()
        try:
            total_margin = read_stratx_margin(margin_file)
            margin_crores, net_limits = calculate_margin_net_limits(total_margin)
        except (OSError, ValueError) as error:
            messagebox.showerror(
                "StratX margin unavailable",
                f"{margin_file}\n\n{error}\n\nEnter the reference client's margin in rupees, then press Start Algo again.",
                parent=root,
            )
            return
        if not messagebox.askyesno(
            "Confirm StratX margin",
            f"Client: {reference_client}\n"
            f"Total margin in margin.yaml: ₹{format_margin_inr(total_margin)}\n"
            f"Margin used for limits: ₹{margin_crores:.2f} crore\n\n"
            "Start Algo with these limits?",
            default=messagebox.NO,
            parent=root,
        ):
            return
        started_stratx_margin = (reference_client, total_margin, margin_crores, net_limits)

    algo_button.config(state='disabled')
    if broker_name in ("STRATX", "GREEK"):
        started_strike_mode = strike_mode_var.get()
    thread = threading.Thread(target=exec_script, args=('src/zFinalMulti.py', on_algo_complete))
    thread.start()

def on_algo_complete():
    global started_strike_mode, started_stratx_margin
    started_strike_mode = None
    started_stratx_margin = None
    publish_greek_position_monitor("Start Algo to check positions", ())
    algo_button.config(state='normal')

def get_config_info():
    broker_name = cre.broker.upper()
    active_broker = globals().get("brokerObj") if started_strike_mode else None
    margin_net_limits = getattr(active_broker, "margin_net_limits", None)
    lines = [
        f"Broker: {broker_name}",
        f"Copy Source ID: {str(getattr(cre, 'copy_source_id', '') or '').strip() or 'Missing'}",
        f"Multiplier: {cre.multiplier}",
    ]

    if broker_name == "STRATX":
        net_client_id = str(getattr(cre, "STRATX_NET_CLIENT_ID", "") or "").strip() or "Missing"
        lines.append(f"Net Client ID: {net_client_id}")

    if broker_name in ("STRATX", "GREEK"):
        strike_mode = started_strike_mode or strike_mode_var.get()
        lines.append(f"Strike Offset: {STRIKE_OFFSETS[strike_mode]} ({strike_mode})")

    def net_range(bucket):
        pos_limit, neg_limit = margin_net_limits[bucket]
        return f"-{neg_limit} to +{pos_limit}"

    if broker_name in ("STRATX", "GREEK") and margin_net_limits is None:
        source = "margin.yaml" if broker_name == "STRATX" else "margin"
        lines.extend(["", f"Net quantity limits are calculated from {source} at Start Algo."])
    elif broker_name in ("STRATX", "GREEK"):
        lines.extend([
            "",
            "Allowed Net Quantity:",
            f"NIFTY CE:  {net_range('NIFTY_CE')}",
            f"NIFTY PE:  {net_range('NIFTY_PE')}",
            f"SENSEX CE: {net_range('SENSEX_CE')}",
            f"SENSEX PE: {net_range('SENSEX_PE')}",
        ])

    return "\n".join(lines)

info_popup = None

def show_config_info(event):
    global info_popup
    if info_popup is not None:
        return

    info_popup = tk.Toplevel(root)
    info_popup.wm_overrideredirect(True)
    info_label = tk.Label(
        info_popup,
        text=get_config_info(),
        justify=tk.LEFT,
        background="#fffbea",
        foreground="#111827",
        relief="solid",
        borderwidth=1,
        padx=10,
        pady=8,
        font=("Segoe UI", 10),
    )
    info_label.pack()
    info_popup.update_idletasks()
    x = event.widget.winfo_rootx() + event.widget.winfo_width() + 4
    y = event.widget.winfo_rooty() + event.widget.winfo_height() + 4
    info_popup.wm_geometry(f"+{x}+{y}")

def hide_config_info(_event):
    global info_popup
    if info_popup is not None:
        info_popup.destroy()
        info_popup = None

def toggle_pause():
    if copy_trade_paused.is_set():
        copy_trade_paused.clear()
        pause_button.config(text="Pause")
        printt("[INFO] Copy trade resumed")
    else:
        copy_trade_paused.set()
        pause_button.config(text="Resume")
        printt("[INFO] Copy trade paused")

def sync_broker_net():
    broker_object = globals().get("brokerObj")
    broker_name = cre.broker.upper()
    sync_method_name = "sync_stratx_net_from_traded_orders" if broker_name == "STRATX" else "sync_greek_net_from_traded_orders"
    if broker_object is None or not hasattr(broker_object, sync_method_name):
        print(f"[WARN] Start algo before syncing {broker_name} net")
        return

    def sync_worker():
        try:
            root.after(0, lambda: sync_button.config(state='disabled'))
            ok = getattr(broker_object, sync_method_name)(source="manual")
            if ok:
                print(f"[INFO] {broker_name} net sync completed")
            else:
                print(f"[WARN] {broker_name} net sync failed")
        except Exception as e:
            print(f"[WARN] {broker_name} net sync error: {e}")
        finally:
            root.after(0, lambda: sync_button.config(state='normal'))

    threading.Thread(target=sync_worker, daemon=True).start()

position_sync_ui_lock = threading.Lock()


def sync_greek_positions():
    broker_object = globals().get("brokerObj")
    if broker_object is None or not hasattr(broker_object, "position_sync"):
        print("[WARN] Start algo before syncing GreekSoft positions")
        return
    if not position_sync_ui_lock.acquire(blocking=False):
        return
    position_sync_button.config(state='disabled')
    started = time.monotonic()

    def worker():
        try:
            print(f"[INFO] GREEK Position Sync: {broker_object.position_sync.sync()}")
        except Exception as error:
            print(f"[WARN] GREEK Position Sync error: {error}")
        finally:
            def enable():
                position_sync_button.config(state='normal')
                position_sync_ui_lock.release()
            delay = max(0, int((5 - (time.monotonic() - started)) * 1000))
            root.after(delay, enable)

    threading.Thread(target=worker, daemon=True, name="greek_position_sync").start()


def publish_greek_position_monitor(status, rows):
    global greek_position_monitor_view
    greek_position_monitor_view = (status, rows)


def render_greek_position_monitor(previous=None):
    status, rows = view = greek_position_monitor_view
    if view != previous:
        monitor_status.config(text=status)
        monitor_table.delete(*monitor_table.get_children())
        for (exchange, symbol, expiry, strike, right), target, filled, pending, difference in rows:
            side = "BUY" if difference > 0 else "SELL"
            monitor_table.insert("", "end", values=(
                f"{exchange} {symbol} {expiry} {strike:g}{right}",
                target, filled, pending, f"{side} {abs(difference)}",
            ))
        label = f"Positions ({len(rows)})" if rows else "Positions"
        logs_notebook.tab(position_monitor_tab, text=label)
    root.after(500, render_greek_position_monitor, view)


def on_close():
    try:
        broker_object = globals().get("brokerObj")
        if cre.broker.upper() == "STRATX":
            if broker_object is not None and hasattr(broker_object, "save_stratx_net_state_now"):
                broker_object.save_stratx_net_state_now()
            if broker_object is not None and hasattr(broker_object, "save_retry_state_now"):
                broker_object.save_retry_state_now()
            if bool(globals().get("STRATX_RECONCILIATION_ENABLED", False)):
                reconciliation_manager = globals().get("stratx_reconciliation_manager")
                if reconciliation_manager is not None:
                    reconciliation_manager.save_state_now()
        elif cre.broker.upper() == "GREEK":
            if broker_object is not None and hasattr(broker_object, "save_greek_net_state_now"):
                broker_object.save_greek_net_state_now()
            if broker_object is not None and hasattr(broker_object, "save_retry_state_now"):
                broker_object.save_retry_state_now()
    except Exception as e:
        print(f"[WARN] Broker state final save failed: {e}")
    print("[INFO] Exiting application and terminating all threads.")
    shutdown_logging()
    root.destroy()
    os._exit(0)

def schedule_daily_close():
    """Schedule one close at 18:00 local PC time, even before Start Algo."""
    now = datetime.datetime.now()
    cutoff = now.replace(hour=18, minute=0, second=0, microsecond=0)
    delay_ms = max(0, math.ceil((cutoff - now).total_seconds() * 1000))
    root.after(delay_ms, on_close)


# GUI Setup
root = tk.Tk()
root.title("Easy Automation")
root.geometry("750x500")
root.configure(bg="#ffffff")

# Style configuration
style = ttk.Style()
style.theme_use("clam")

primary_color = "#3b82f6"
hover_color = "#2563eb"
text_color = "#ffffff"

style.configure("TButton",
                font=("Segoe UI", 12, "bold"),
                padding=14,
                background=primary_color,
                foreground=text_color)
style.map("TButton",
          background=[("active", hover_color), ("disabled", "#a0aec0")],
          foreground=[("disabled", "#f0f0f0")])
style.configure("TFrame", background="#ffffff")
style.configure("TLabel", background="#ffffff", font=("Segoe UI", 12))

style.configure("Card.TFrame", background="#f0f4f8", relief="raised", borderwidth=1)
style.configure("Save.TButton",
                font=("Segoe UI", 12, "bold"),
                padding=(12, 8),
                background="#10b981",
                foreground="white",
                borderwidth=0)
style.map("Save.TButton",
          background=[("active", "#059669"), ("disabled", "#9ca3af")])
style.configure("Start.TButton",
                font=("Segoe UI", 12, "bold"),
                padding=(12, 8),
                background="#3b82f6",
                foreground="white",
                borderwidth=0)
style.map("Start.TButton",
          background=[("active", "#2563eb"), ("disabled", "#a0aec0")])

# --- Title and Logo ---
title_frame = ttk.Frame(root)
title_frame.pack(pady=(20, 10))

inner_frame = ttk.Frame(title_frame)
inner_frame.pack()


text_container = ttk.Frame(inner_frame)
text_container.pack(side=tk.LEFT)

subtitle_label = ttk.Label(text_container,
                           text=data,
                           font=("Segoe UI", 18, 'bold'),
                           foreground="#404750")
subtitle_label.pack(anchor="center", pady=(4, 0))

info_icon = ttk.Label(root, text="ⓘ", font=("Segoe UI", 16), foreground="#3b82f6", cursor="hand2")
info_icon.place(relx=1.0, x=-16, y=12, anchor="ne")
info_icon.bind("<Enter>", show_config_info)
info_icon.bind("<Leave>", hide_config_info)

# --- Logs Display ---
logs_card = ttk.Frame(root, padding=20, style="Card.TFrame")
logs_card.pack(expand=True, fill='both', padx=20, pady=(0, 10))
logs_card.columnconfigure(0, weight=1)
logs_card.rowconfigure(0, weight=1)

logs_notebook = ttk.Notebook(logs_card)
logs_notebook.grid(row=0, column=0, sticky='nsew', padx=0, pady=0)

normal_logs_tab = ttk.Frame(logs_notebook)
error_logs_tab = ttk.Frame(logs_notebook)
logs_notebook.add(normal_logs_tab, text="Logs")
logs_notebook.add(error_logs_tab, text="Errors (0)")

if cre.broker.upper() == "GREEK":
    position_monitor_tab = ttk.Frame(logs_notebook, padding=8)
    logs_notebook.add(position_monitor_tab, text="Positions")
    position_monitor_tab.columnconfigure(0, weight=1)
    position_monitor_tab.rowconfigure(1, weight=1)
    monitor_status = ttk.Label(position_monitor_tab)
    monitor_status.grid(row=0, column=0, sticky="w", pady=(0, 6))
    columns = ("Contract", "Target qty", "Filled qty", "Pending qty", "Difference")
    monitor_table = ttk.Treeview(position_monitor_tab, columns=columns, show="headings")
    for column, width in zip(columns, (248, 76, 76, 87, 100)):
        monitor_table.heading(column, text=column)
        monitor_table.column(column, width=width, anchor="w" if column == "Contract" else "e",
                             stretch=(column == "Contract"))
    monitor_table.grid(row=1, column=0, sticky="nsew")
    monitor_scroll = ttk.Scrollbar(position_monitor_tab, orient="vertical", command=monitor_table.yview)
    monitor_scroll.grid(row=1, column=1, sticky="ns")
    monitor_table.configure(yscrollcommand=monitor_scroll.set)
    root.after_idle(render_greek_position_monitor)

normal_logs_tab.columnconfigure(0, weight=1)
normal_logs_tab.rowconfigure(0, weight=1)
error_logs_tab.columnconfigure(0, weight=1)
error_logs_tab.rowconfigure(0, weight=1)

text_area = ScrolledText(
    normal_logs_tab,
    wrap=tk.WORD,
    font=("Consolas", 12),
    background="#f9fafb",
    foreground="#111827",
    borderwidth=0,
    relief="flat"
)
text_area.grid(row=0, column=0, sticky='nsew', padx=0, pady=0)
text_area.configure(height=20)

error_text_area = ScrolledText(
    error_logs_tab,
    wrap=tk.WORD,
    font=("Consolas", 12),
    background="#fff7f7",
    foreground="#991b1b",
    borderwidth=0,
    relief="flat"
)
error_text_area.grid(row=0, column=0, sticky='nsew', padx=0, pady=0)
error_text_area.configure(height=20)

gui_log_buffers = {"stdout": "", "stderr": ""}
gui_error_count = 0


def append_gui_log_batch(widget, lines):
    if not lines:
        return
    widget.configure(state='normal')
    widget.insert(tk.END, "".join(lines))
    widget.see(tk.END)
    widget.configure(state='disabled')


def process_gui_log_queue():
    global gui_error_count
    normal_lines = []
    error_lines = []
    processed = 0

    while processed < GUI_LOG_BATCH_SIZE:
        try:
            stream_name, chunk = GUI_LOG_QUEUE.get_nowait()
        except queue.Empty:
            break

        processed += 1
        buffered = gui_log_buffers.get(stream_name, "")
        if chunk is None:
            complete_lines = [buffered] if buffered else []
            gui_log_buffers[stream_name] = ""
        else:
            combined = buffered + chunk
            complete_lines = combined.splitlines(keepends=True)
            if complete_lines and not complete_lines[-1].endswith(("\n", "\r")):
                gui_log_buffers[stream_name] = complete_lines.pop()
            else:
                gui_log_buffers[stream_name] = ""

        for line in complete_lines:
            if is_error_log_line(line, is_stderr=stream_name == "stderr"):
                error_lines.append(line)
                if line.strip():
                    gui_error_count += 1
            else:
                normal_lines.append(line)

    append_gui_log_batch(text_area, normal_lines)
    append_gui_log_batch(error_text_area, error_lines)
    if error_lines:
        logs_notebook.tab(error_logs_tab, text=f"Errors ({gui_error_count})")

    if processed == GUI_LOG_BATCH_SIZE:
        root.after_idle(process_gui_log_queue)
    else:
        root.after(GUI_LOG_IDLE_POLL_MS, process_gui_log_queue)

# --- Action Button ---
button_frame = ttk.Frame(logs_card)
button_frame.grid(row=1, column=0, pady=10)

strike_mode_var = tk.StringVar(value="Same Strike")
action_column = 0
if cre.broker.upper() in ("STRATX", "GREEK"):
    strike_mode_label = ttk.Label(button_frame, text="Strike Mode")
    strike_mode_label.grid(row=0, column=0, padx=(4, 2), pady=4)

    strike_mode_dropdown = ttk.Combobox(
        button_frame,
        textvariable=strike_mode_var,
        values=tuple(STRIKE_OFFSETS),
        state="readonly",
        width=max(map(len, STRIKE_OFFSETS))
    )
    strike_mode_dropdown.grid(row=0, column=1, padx=(2, 8), pady=4)
    action_column = 2

algo_button = ttk.Button(button_frame, text="Start Algo", command=run_algo, style="Start.TButton")
algo_button.grid(row=0, column=action_column, padx=4, pady=4)

pause_button = ttk.Button(button_frame, text="Pause", command=toggle_pause, style="Start.TButton")
pause_button.grid(row=0, column=action_column + 1, padx=4, pady=4)

if cre.broker.upper() in ("STRATX", "GREEK"):
    sync_button = ttk.Button(button_frame, text="Sync Net", command=sync_broker_net, style="Start.TButton")
    sync_button.grid(row=0, column=action_column + 2, padx=4, pady=4)

if cre.broker.upper() == "GREEK":
    position_sync_button = ttk.Button(button_frame, text="Sync Positions", command=sync_greek_positions, style="Start.TButton")
    position_sync_button.grid(row=0, column=action_column + 3, padx=4, pady=4)

# Redirect stdout/stderr
sys.stdout = RedirectText("stdout")
sys.stderr = RedirectText("stderr")
root.after(GUI_LOG_IDLE_POLL_MS, process_gui_log_queue)

root.protocol("WM_DELETE_WINDOW", on_close)
schedule_daily_close()
root.mainloop()
