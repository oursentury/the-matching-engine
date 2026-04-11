# Tide & Wave — Strategy Implementation Notes

> A multi-timeframe order flow trend-following system for Bybit BTCUSDT Perpetual Futures.

---

## Philosophy

This system is built on one foundational truth: **a trend is what happens when takers keep winning and makers keep losing — until makers stop retreating and start absorbing.**

Trends are not caused by chart patterns, indicators, or price levels. They are the cumulative consequence of order flow imbalance at the matching engine level. The matching engine itself is stateless — it has no trend awareness. It simply matches the next crossing order. Trends exist only in the sequence of who is aggressing and where makers are standing.

This strategy operates at two layers simultaneously:
- **The tide** — 15-minute order flow state, determining trend direction
- **The wave** — sub-minute taker burst timing, determining entry precision

A trade is only taken when both layers agree.

---

## Core Concepts

### Why Lagging Indicators Are Rejected

By the time a trend is visible on a candlestick chart, the order flow that caused it has already occurred. Moving averages, RSI, MACD — these measure the shadow of past matching sequences. They tell you what happened, not what is happening.

This system measures the **cause**, not the effect:
- Who is aggressing, and how hard?
- Are makers holding their ground or retreating?
- Is the book thinning or thickening in the trend direction?
- Are liquidations adding directional fuel?

These signals precede price movement. Price structure is treated as a low-weight confirmation only, never a trigger.

### Why Backtesting Is Not Used

Order flow microstructure is regime-sensitive. Liquidity conditions, participant composition, volatility regimes, and exchange behavior change continuously. A system calibrated to historical order flow data will overfit to past regimes. The only honest test is live paper trading on real market data with real order books.

---

## How Trends Form at the Matching Engine Level

Understanding this is prerequisite to understanding every signal in this system.

1. **Aggressor dominance begins** — buy-side (or sell-side) takers start hitting the book persistently. Each trade depletes a price level. The engine ticks in the aggressor's direction.

2. **Makers retreat** — rational market makers pull quotes to avoid being run over. Bids cancel below market (in an uptrend), asks reprice higher without replacement. The book thins in the trend direction.

3. **Vacuum formation** — thinned levels create gaps. When a taker hits a gap, price jumps multiple ticks with minimal volume. This produces the impulsive burst character of trends.

4. **Cascade fuel** — stop-losses and forced liquidations trigger on the move, converting passive holders into forced takers, adding more aggression in the same direction.

5. **Absorption ends the trend** — when a sufficiently large resting limit order (or cluster of orders) absorbs incoming taker flow without price moving, the trend is structurally over. Makers have stopped retreating.

A 15-minute trend is composed of dozens of micro-aggressions strung together, each separated by brief counter-waves of partial absorption. What looks like a clean trend on a chart is, at the engine level, a repeated sequence of: `micro-aggression → partial absorption failure → micro-aggression → ...`

---

## Signal Architecture

### The Four Leading Signals

All four signals are event-driven and continuous. They are computed from raw WebSocket stream data, not candle data. There is no polling interval — state updates on every relevant event.

#### 1. Cumulative Delta (CD) Slope — HIGH WEIGHT

**What it is:** Net taker buy volume minus taker sell volume, accumulated over a rolling window.

**What it measures:** Whether aggressors are net buyers or net sellers over the window, and whether that imbalance is growing or stabilizing.

**Leading mechanism:** CD begins sloping before price breaks. When institutional or algorithmic aggressors start positioning, they send waves of taker flow that accumulate in CD before price structure is visible. A rising CD with flat or range-bound price is a compression signal — force is building.

**Signal fires when:** CD slope is consistently positive (long) or consistently negative (short) over the rolling window, with slope magnitude above threshold.

**Data source:** `publicTrade.BTCUSDT` — parse `side` and `size` fields per trade event.

#### 2. Book Asymmetry — HIGH WEIGHT

**What it is:** Difference in liquidity depth between the ask side and bid side of the order book within N ticks of best bid/ask.

**What it measures:** Whether makers are quietly withdrawing from one side of the book, signaling directional intent before price moves.

**Leading mechanism:** Before a breakout, market makers who anticipate direction begin pulling quotes on the side that will be run. Ask-side thinning precedes uptrends. Bid-side thinning precedes downtrends. This withdrawal is invisible to candlestick observers but explicit in the book stream.

**Signal fires when:** Normalized ask depth / bid depth ratio falls significantly below 1.0 (long signal) or rises significantly above 1.0 (short signal), sustained for more than one book update.

**Data source:** `orderbook.50ms.BTCUSDT` — compute rolling depth within fixed tick range from mid.

#### 3. Taker Velocity Clustering — MEDIUM WEIGHT

**What it is:** Detection of repeated one-sided taker bursts — short intervals of high-intensity aggression in the same direction — occurring at increasing frequency.

**What it measures:** Whether aggressive participants are returning to the book repeatedly, indicating persistent intent rather than a single large order.

**Leading mechanism:** A single large taker hit is noise. Repeated bursts from the same side within a short window indicate an actor (or actors) systematically accumulating aggression — the early signature of an emerging trend.

**Signal fires when:** Count of same-direction taker bursts (velocity spikes above threshold) within a rolling short window exceeds N occurrences.

**Data source:** `publicTrade.BTCUSDT` — compute instantaneous taker velocity per burst, count directional clusters.

#### 4. Liquidation Skew — MEDIUM WEIGHT

**What it is:** The directional imbalance of liquidation events over a rolling window.

**What it measures:** Whether forced liquidations are disproportionately one-sided, indicating a cascade is in progress that will add fuel to the trend.

**Leading mechanism:** Liquidations create forced takers who have no choice but to transact at market. A skew toward long liquidations (forced sellers entering) accelerates downtrends. A skew toward short liquidations (forced buyers entering) accelerates uptrends. Liquidation cascades are self-reinforcing — each forced exit moves price closer to the next liquidation band.

**Signal fires when:** Ratio of long liquidations to short liquidations (or vice versa) in the rolling window exceeds threshold.

**Data source:** `allLiquidation.BTCUSDT` — aggregate by `side` over rolling window.

---

## Trend State Machine

### States

```
TRENDING_LONG
TRENDING_SHORT
NEUTRAL
```

### Transition Rules

**Entry into TRENDING_LONG:**
Both mandatory signals must be active simultaneously:
- CD Slope: positive and above magnitude threshold
- Book Asymmetry: ask side thinning (ratio below threshold)

Plus at least one confirming signal:
- Taker Velocity Clustering: buy-side bursts clustering
- Liquidation Skew: short liquidations dominant

**Entry into TRENDING_SHORT:**
Mirror of the above.

**Transition to NEUTRAL:**
Any of the following:
- CD slope flattens or reverses direction
- Book asymmetry normalizes (both sides balanced again)
- Both confirming signals go silent

**Key principle:** The system never waits for price structure to confirm. State transitions are driven by order flow alone. Price is a byproduct of what order flow already did — it is not an input here.

---

## Entry Logic

Entry is only attempted when the state machine is in `TRENDING_LONG` or `TRENDING_SHORT`. No trades are taken in `NEUTRAL`.

### Entry Trigger — Micro Pullback Exhaustion

Within a confirmed trend, price will periodically pull back as counter-aggressors temporarily push. The entry signal is the **exhaustion of this counter-move** — the moment counter-taker flow dries up and the trend is about to resume.

**In TRENDING_LONG, look for:**
1. Price pulls back (sell-side taker activity temporarily increases)
2. Sell-side taker volume decelerates sharply on the 5–10 second window
3. Bid side of the book begins absorbing without price breaking lower
4. A buy-side taker burst resumes, confirming exhaustion

**In TRENDING_SHORT:**
Mirror of the above.

### Execution

Enter as a **taker (market order)** immediately on exhaustion confirmation. At hour-plus hold durations, the spread cost is irrelevant. Speed of entry matters more than basis improvement.

---

## Exit Logic

### Primary Rule

> **If the trend state flips to NEUTRAL, exit immediately. No discretion.**

This is the only exit rule that matters. The system does not use trailing stops, time-based exits, or target levels. It holds as long as the trend state is active and exits the moment it deactivates.

This produces clean, mechanical behavior. There is no mid-trade management, no "riding through noise" decision. The signals either confirm the trend is intact or they don't.

### Re-Entry

After an exit, the system re-enters the moment:
1. Trend state re-qualifies in the same or opposite direction
2. A new micro pullback exhaustion signal fires within that state

There is no cooldown period. The market doesn't care about your last trade.

### Hard Stop

In the event of a data feed failure, feed latency spike, or WebSocket disconnection that prevents real-time state monitoring, a hard stop at a predefined tick distance is used purely as a safety net. It is not part of normal strategy operation.

---

## Position Sizing

Fixed fractional sizing based on account equity and stop distance.

```
risk_amount   = account_balance × risk_percentage
stop_distance = hard_stop_ticks × tick_value_usd
position_size = risk_amount / stop_distance
```

Where `risk_percentage` is a fixed parameter chosen based on drawdown tolerance. Starting point: 1–2% per trade.

This is recalculated fresh on each trade entry based on current account balance.

---

## Data Architecture

### WebSocket Streams Required

| Stream | Purpose |
|---|---|
| `publicTrade.BTCUSDT` | Cumulative delta, taker velocity |
| `orderbook.50ms.BTCUSDT` | Book asymmetry, absorption detection |
| `allLiquidation.BTCUSDT` | Liquidation skew signal |

### Rolling Windows

| Signal | Window |
|---|---|
| Cumulative Delta slope | 15 minutes (rolling, event-driven) |
| Book Asymmetry | Real-time per update |
| Taker Velocity Clustering | 10–30 seconds (rolling burst count) |
| Liquidation Skew | 5–15 minutes (rolling) |
| Micro entry velocity | 5–10 seconds |

All windows are time-based VecDeques that evict stale entries on each new event. No candle boundaries are used.

---

## Component Map

```
WebSocket Layer
├── publicTrade.BTCUSDT
├── orderbook.50ms.BTCUSDT
└── allLiquidation.BTCUSDT
        │
        ▼ (crossbeam bounded channel)
Stream Processors
├── TradeStreamProcessor     → raw trade events
├── BookProcessor            → order book snapshots + diffs
└── LiquidationProcessor     → liquidation events
        │
        ▼
Signal Aggregators
├── CumulativeDeltaAggregator    → rolling 15min CD + slope
├── BookAsymmetryScanner         → real-time depth ratio
├── TakerVelocityCluster         → burst count per window
└── LiquidationSkewTracker       → directional liquidation ratio
        │
        ▼
TrendStateMachine
├── Consumes all four signal outputs
├── Emits: TRENDING_LONG | TRENDING_SHORT | NEUTRAL
└── Event-driven, no polling
        │
        ▼
EntryDetector
├── Active only when state ≠ NEUTRAL
├── Monitors for micro pullback exhaustion
└── Emits: EntrySignal { direction, confidence }
        │
        ▼
ExitManager
├── Subscribes to TrendStateMachine state changes
├── On NEUTRAL: emit immediate ExitSignal
└── No trailing stop, no target management
        │
        ▼
PaperExecutionLayer
├── Fill simulator at best bid/ask on entry signal
├── Account tracker (balance, open position, unrealized PnL)
└── Trade logger (newline-delimited JSON)
```

---

## Build Order

Build and validate each component in isolation before wiring the next:

1. **Trade Stream Processor + Cumulative Delta** — this is the foundation. Validate CD behavior across known trend periods before moving on.
2. **Book Asymmetry Scanner** — validate that depth ratios respond correctly to known liquidity withdrawal events.
3. **Trend State Machine** — wire the first two signals. Run in observation-only mode and log all state transitions. Validate against price action manually.
4. **Paper Execution Layer** — add the remaining two signals and simulate fills. Begin accumulating a real trade log.
5. **Entry Detector** — add micro pullback exhaustion logic. Tune velocity thresholds against observed pullbacks from step 4.
6. **Exit Manager** — wire state machine to exit logic. Validate that exits are firing cleanly on state flip.

Do not proceed to step N+1 until step N is producing believable, validated output on live data.

---

## Logging

All events are logged as newline-delimited JSON with a `kind` field. Minimum required kinds:

| Kind | Content |
|---|---|
| `SIGNAL` | Trend state transitions with all signal values at time of transition |
| `ENTRY` | Entry fill — direction, price, size, account balance, signal snapshot |
| `EXIT` | Exit fill — price, PnL, exit reason, duration |
| `STATE` | Periodic heartbeat with current signal values |
| `ERROR` | Feed errors, reconnections, anomalous data |

Logs are the primary tool for post-session analysis. Signal values at the time of every state transition must be captured in full.

---

## Key Invariants

These must hold at all times. Violations indicate implementation bugs:

- **No entry in NEUTRAL state.** The state machine check is mandatory before any entry signal is processed.
- **No candle-based logic anywhere.** Every signal computation is event-driven from raw stream data.
- **No lagging indicators.** Moving averages, RSI, MACD, and similar constructs are not used anywhere in the signal chain.
- **Exit is unconditional on state flip.** There is no condition under which an open position is held through a NEUTRAL state transition.
- **Position sizing is recomputed on each entry.** Cached sizes from previous trades must never be reused.

---

## Exchange Details (Bybit BTCUSDT Perpetual)

- **Tick size:** 0.1 USDT
- **Mark Price** governs liquidations and unrealized PnL — distinct from Last Price
- **Matching engine:** Price-time priority (FIFO), continuous matching, no batch auctions
- **Matching engine location:** AWS Tokyo (ap-northeast-1)
- **Funding:** Every 8 hours — brief volatility and liquidity withdrawal expected around settlement
- **Book:** No hidden liquidity — resting orders are fully visible

---

*This document is a living implementation reference. Update signal thresholds and window parameters as live paper trading data accumulates. Do not freeze parameters prematurely.*
