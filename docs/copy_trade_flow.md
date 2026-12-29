# Copy Trade flow

Copy Trade reads executed fills from NSE and BSE CTCL `AUTOTRD` exports and sends corresponding orders to the destination selected in `credentials.py`. Supported source fills are NSE NIFTY index options and BSE SENSEX options. One installation runs either GreekSoft or StratX.

```mermaid
flowchart TD
    A[run.cmd opens the Copy Trade window] --> B[Start Algo validates configuration]
    B --> C[Initialize broker and calculate quantity limits]
    C --> D[Watch NSE and BSE AUTOTRD files]
    D --> E[Filter new fills and combine fills from the same order]
    E --> F[Resolve destination contract and apply the multiplier]
    F --> G[Apply broker order checks and Redis pricing]
    G --> H[Submit the order to the destination broker]
    H --> I[Poll the destination order book]
    I --> J[Retry eligible failures and update tracking]
```

## 1. Startup and session limits

1. `run.cmd` changes to the installation directory and opens `src.zzEXE` using the installed virtual environment. The window reads the broker, source configuration, credentials and multiplier. The strike selection is captured when you click **Start Algo**.
2. The GUI validates the required settings. Both brokers require a source ID and at least one source strategy. StratX also requires `STRATX_NET_CLIENT_ID`. GreekSoft requires the destination username for margin lookup and the GreekSoft broker name for rate limiting.
3. The selected destination determines how the copier obtains the margin and loads its instruments.

| Destination | Instrument and margin flow                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                |
| ----------- | ----------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| GreekSoft   | Authenticate, log in and load the GreekSoft instrument master. Call `/getSessionId`, then `/MarginDetailRequest` directly on GreekSoft. The API margin is `(availFund + collateralVal) × 0.99`. `/MarginDetailRequest` allows three attempts total on `ConnectTimeout`, with one second between attempts and the same portfolio session ID. Each request has a 10-second timeout setting. If the fetch fails, enter the final rupee amount in the manual popup or cancel startup. Manual input has no additional 1% deduction. |
| StratX      | Read `margin.yaml` next to `run.cmd`. Enter one rupee amount, such as `4874123` or `48_74_123`. The popup shows it as ₹48,74,123 and displays the rounded amount used for limits. Confirm to continue. The runtime checks that the confirmed reference client still matches `STRATX_NET_CLIENT_ID`. The StratX runtime starts at or after 08:50 and loads a local copy of the configured instrument master. Startup stops if no local instrument master is available.                                                          |

Both brokers divide the margin in rupees by one crore and round down to two decimal places in crores, which is equivalent to rounding down to the nearest lakh. Each side's baseline is multiplied by that factor and truncated to a whole quantity. For example, ₹48,74,123 gives a factor of `0.48`, so the NIFTY CE range is `−1,809` to `+480`.

| Bucket                | Maximum net long per ₹1 crore | Maximum net short per ₹1 crore |
| --------------------- | -----------------------------: | ------------------------------: |
| NIFTY CE or PE, each  |                          1,000 |                           3,770 |
| SENSEX CE or PE, each |                            340 |                           1,300 |

The limits apply for the session. A new **Start Algo** obtains the margin again. At startup the runtime loads valid same-day net state where available and attempts a sync from destination traded orders before the NSE and BSE workers begin. A failed sync leaves the loaded net state in use. For StratX, the sync reads traded orders for `STRATX_NET_CLIENT_ID`. See [setup and configuration](SETUP.md) and the [shared limit calculator](../src/utils/margin_limits.py).

## 2. Detect and filter source fills

- The runtime substitutes the current `MMDD` into each configured file path. The watcher responds to file events, and a five-second polling loop also checks for changes. NSE files use commas and BSE files use pipes. A confirmed header mismatch disables copying for that exchange for the run.
- With a valid file already containing today's fills at startup, the copier starts at the end of that file. StratX still uses the earlier fills to seed its source-position tracker. If the file has old or invalid dates, the runtime waits for today's data before starting at the first data row.
- When an updated file is read, the runtime takes the new rows beyond the saved row count. Live copy requires the configured source ID and strategy, the supported underlying and option type, and a timestamp dated today and within `COPY_ALLOWED_DELAY_SECONDS` of the local clock. The filter uses NSE's second `Last Modified time` field or BSE's trade date and time. The delay defaults to `0` seconds when unset. While paused, newly read fills are marked seen and skipped. StratX still tracks their source quantities, and resuming copies subsequent fills.
- Within each read batch, the runtime combines fills by exchange order number, contract description or trading symbol, and side. It sums the quantity and, for StratX, the exit quantity. It queues NSE and BSE batches separately. Five workers per exchange validate the queued trades and dispatch them to the selected broker.
- The copy workers dequeue orders from **09:15 through 15:45:00** using the local PC clock. The destination order-book poller runs independently and can still process previously submitted orders after the worker cutoff. The GUI closes at **18:00** local time and attempts a final save of net and retry state.

See the [runtime](../src/zFinalMulti.py), [file watcher](../src/utils/file_watcher.py) and [AUTOTRD behavior notes](ctcl_autotrd_behaviour.md).

## 3. Resolve the contract and quantity

The broker resolves the destination instrument from its instrument master and applies the configured quantity multiplier. The multiplier accepts positive finite decimals such as `2.5`. Both brokers round the scaled copy quantity down to whole destination lots for each processed batch. A batch that scales to less than one lot is skipped. StratX uses the same multiplier across strategies. The strike selection preserves the underlying, expiry and option right.

| Strike selection        | CE destination    | PE destination    |
| ----------------------- | ----------------- | ----------------- |
| Same Strike (`0`)     | Same strike       | Same strike       |
| 1 Strike Far (`+1`)   | One strike higher | One strike lower  |
| 1 Strike Near (`−1`) | One strike lower  | One strike higher |

One step is 50 points for NIFTY and 100 points for SENSEX. GreekSoft resolves the selected contract through its lookup maps. StratX uses the selected offset for NIFTY and SENSEX options across all strategies. It resolves the final strike before looking up its option price. If the shifted contract is missing from the instrument master, StratX logs the lookup failure and skips that copy.

### StratX source exits and ITM cap

StratX builds signed positions from the source fills, keyed by contract. When a fill opposes the current source position, the amount that reduces it counts as exit quantity. For example, after a three-lot short, a five-lot buy on the same contract has three lots of exit quantity and two lots of entry quantity. This classification uses the locally tracked source fill history.

The ITM cap is checked on the final destination strike when an order contains entry quantity. The guard uses the underlying index LTP to estimate the ATM strike. The permitted depth is two strikes for NIFTY and six for SENSEX. At the boundary, the entry remains eligible. Beyond the cap, StratX drops the entry portion and can still send the exit portion. If no usable underlying price is available, the ITM guard logs that it could not check and the order proceeds to the remaining checks. An exit can bypass the ITM cap and still has to pass the applicable quantity controls. If source history is unusable, the tracker supplies no confirmed exit quantity for that batch.

### Destination net limits and freeze quantities

Each broker reserves accepted signed quantity against its destination bucket so concurrent orders account for one another. Buys add quantity and sells subtract it. Each bucket combines positions across all strikes and expiries for that underlying and option right. If a requested order would exceed a limit, the copier can trim it to the largest permitted whole-lot quantity or skip it when no lot fits. An order that reduces an existing breach can still be eligible. GreekSoft splits quantity into freeze-sized child orders and reserves each child. StratX includes the freeze quantity in the broker payload and reserves the root quantity. Retry tracking prevents reserving the same quantity again, and failure handling releases eligible failed quantities.

See [strike mapping](../src/utils/broker_helpers.py), [StratX source positions](../src/stratx/source_positions.py), and the [GreekSoft](../src/greeksoft/broker.py) and [StratX](../src/stratx/broker.py) broker implementations.

## 4. Calculate the order price

1. **Check the destination expiry.** The instrument master supplies the two nearest unexpired option dates separately for NIFTY and SENSEX. Today's expiry is included, and the window is refreshed from the loaded dates when the date changes. The shortcut assumes the Redis publisher selects those same two dates. If the destination expiry is later than the second date for its underlying, return `0` before contacting Redis for the option price. If two valid dates cannot be established, use the ordinary lookup. This applies to original orders and retries. The separate StratX underlying-price lookup can still run for the ITM check.
2. **Read the exact destination option tick.** The cache key includes the underlying, expiry, strike and right. A successful option-price read can be reused locally for 200 ms. Otherwise the copier reads LTP and the optional `reference_price` from the active Redis source. If the read fails, the key is missing, the record is invalid or the tick is more than five seconds old, it tries the other source. The configured sources start with `DESKTOP-CLI5HO6` and fall back to `Data-KAI`. A successful fallback becomes the first source for subsequent reads.
3. **Build and clamp the price.** The shared function uses LTP and reference price, where available, to add a buy buffer or subtract a sell buffer. The default buffer is 30% with a 15-point minimum, or a 7.5-point minimum on BSE expiry day for the applicable contracts. StratX uses 20% and 10% with proportionally reduced minimums on its first two price/LPP rejection retries. It rounds to the tick size and applies available circuit and TER bounds in that order. For NIFTY and SENSEX, it checks the circuit only for the nearest unexpired date per underlying. If the current expiry cannot be determined from the instrument master, it uses the usual circuit lookup.

| Check                                   | Current behavior                                                                                                                                                                                                                     |
| --------------------------------------- | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------ |
| Redis connection and read               | One-second connection timeout and one-second read timeout per client operation.                                                                                                                                                      |
| Option LTP freshness                    | Five-second tick-age limit based on the exchange timestamp in `payload.Time`.                                                                                                                                                      |
| Underlying LTP for the StratX ITM check | Ten-second tick-age limit.                                                                                                                                                                                                           |
| Circuit freshness                       | 300-second age limit.                                                                                                                                                                                                                |
| TER                                     | The old 120-second age cutoff was removed. A correctly formed TER record can be used throughout the day. A missing or invalid record can trigger Redis failover. If no usable TER is found, pricing keeps the price from the previous stage. |

The five-second freshness limit measures how old the tick is. A stale tick can be rejected immediately upon receipt.

The local cache for successful circuit reads is ten seconds, and the TER cache is 200 ms. TER now has no age or same-day cutoff. A valid record from an earlier session is eligible if Redis still returns it.

If there is no usable option price, or an expiry is outside the Redis window, GreekSoft uses `0` as a market order. GreekSoft also uses a market order before **09:17** and when its pricing rejects an LTP outside TER. StratX sends `0` with the `LIMIT` order type. If LTP is outside TER, StratX keeps the price from the prior stage.

See the [pricing function](../src/utils/order_pricing.py) and [Redis readers](../src/utils/fetch_circuit.py).

## 5. Submit and track orders

**GreekSoft** queues each allowed child for an order worker. Before each HTTP attempt, the worker waits for a rate-limit slot and determines the price. The limit is 30 attempts per rolling 1.2 seconds for Share India, 5 for Motilal, and 9 for other configured broker names. The worker uses IOC validity and tracks the broker's `gorderid` against the copier's order metadata.

**StratX** sends the priced order to the placement HTTP pool after applying its ITM and net-limit checks. The payload uses `DELIVERY`, `LIMIT`, and `DAY`, with `lmt_price_attempt` set to `10` and `lmt_price_atmp_sleep` set to `500` ms for all placements and retries. The copier records the returned `reference_id` against its root order for later tracking.

The background loop polls the destination order book, with a 250 ms sleep between normal cycles in addition to request and processing time. It passes the rows to the broker's retry processor and writes nonempty snapshots to `Trades/trades_YYYYMMDD.csv` for GreekSoft or `trades.csv` for StratX. An HTTP submission acknowledgement identifies an order. Its later fill or rejection appears in the order book.

Retry and net tracking are saved separately from the CSV snapshots. GreekSoft uses `greek_state.json` and `greek_net_state.json`. StratX uses `state.json` and `stratx_net_state.json`.

| Retry stage                | GreekSoft                                                                                                                                            | StratX                                                                                                                                |
| -------------------------- | ---------------------------------------------------------------------------------------------------------------------------------------------------- | ------------------------------------------------------------------------------------------------------------------------------------- |
| Placement HTTP             | Up to four total attempts for eligible failures, with a fresh price evaluation.                                                                      | Up to four total attempts for eligible failures, with repricing.                                                                      |
| Tracked order-book failure | Up to three retries for eligible cancelled or exchange-rejected orders, using remaining pending quantity. Certain error codes and the final retry force market pricing. | Up to three retries per failed client on eligible cancellations or price/LPP rejections. Price/LPP rejection retries use 20% and 10% buffers. Cancellation retries use 30%. The final retry forces `LIMIT` at `0`. |

HTTP attempts and order-book retries have separate budgets. See [retry behavior](copy_trade_retry_doc.md) for statuses, rejection codes, and connection-reset rules.

## 6. Monitor and reconcile

Use the Copy Trade window's logs and `logs/DD_MM_YY.txt` for the full daily trace. The GUI's error tab highlights skip, failure, retry and fallback messages. Start with the stage where the order stopped.

| What to check                     | Where to look                                                                                                                                                                                                                                      |
| --------------------------------- | -------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| Startup margin and applied limits | `GREEK_MARGIN_NET_LIMITS`, `STRATX_MARGIN_NET_LIMITS`, or `GREEK_MARGIN_FETCH_FAILED` before manual entry.                                                                                                                                   |
| No order reached the broker       | Source header, copy ID, strategy and delay messages. For StratX, also check `STRATX_ITM_ENTRY_SKIPPED` and the CE/PE ITM skip messages. For either broker, check `*_NET_LIMIT_SKIP`.                                                           |
| Missing price or Redis switch     | `REDIS_LTP_FAILED`, `REDIS_LTP_ALL_FAILED`, `REDIS_ACTIVE_SWITCH`, `REDIS_TER_ALL_FAILED` or `GREEK_PRICE_FALLBACK`. A far-expiry shortcut intentionally produces no Redis LTP read for that order.                                      |
| Request accepted or retried       | `GREEK_ORDER_SUBMIT_DONE` or `STRATX_HTTP_SUCCESS`, then look up the `gorderid` or `reference_id` in the destination order book. StratX `ORDER_SUBMIT_TIMING` includes the queue, broker preparation and pricing timings when available. |

**Sync Net** refreshes the local destination net quantities from traded orders. GreekSoft's separate **Sync Positions** compares the full current source files with destination traded and pending quantities. It uses the source ID and strategy filters, excludes the live delay filter, applies the selected strike offset and can submit corrections through the same order controls. It requires a stable comparison during the copy window. An exchange with a missing file in an accessible source folder or no eligible source fills is skipped. A valid source history that nets to zero is a zero target. StratX's automatic position reconciliation is disabled in the current runtime. See the [GreekSoft position sync implementation](../src/greeksoft/position_sync.py).

During the GreekSoft copy window, the **Positions** tab checks roughly every 30 seconds using two consistent snapshots from the existing order-book poller. It refreshes Copy Trade's internal net quantities from destination fills and tracked pending orders and shows the current gaps to the source target after applying the multiplier and strike offset. Each check replaces the previous display. The target scales the source net position per contract and rounds toward zero to a whole destination lot. Correction orders are submitted only through the trader's **Sync Positions** button.
