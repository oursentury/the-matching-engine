# Critical Bug Fixes — Matching Engine Trading Bot

## Summary

Fixed three bugs that were causing signal degradation and dead code in the trading system:

1. **CRITICAL**: Order book delta updates not merged (book asymmetry signal was garbage)
2. **HIGH**: Liquidation direction inverted (bearish signals marked as bullish and vice versa)
3. **MEDIUM**: ExitManager position tracking never initialized (dead code path)

---

## Bug 1: Order Book Delta Updates Not Merged (CRITICAL)

### Problem

Bybit's `orderbook.50` WebSocket subscription sends:
- First message: `type: "snapshot"` — full 50-level order book
- All subsequent messages: `type: "delta"` — only changed levels (1-5 entries), with `size: "0"` meaning "remove this level"

The code in `websocket.rs` never checked `msg.msg_type`. It blindly treated every delta message as a complete snapshot:

```rust
// BEFORE — WRONG
let msg: BybitBookMessage = serde_json::from_str(text)?;
let snapshot = BookSnapshot {
    bids: msg.data.bids.iter().map(...).collect(),  // only 1-5 delta changes!
    asks: msg.data.asks.iter().map(...).collect(),
};
let _ = self.book_tx.send(snapshot);
```

After the first snapshot, `BookAsymmetryScanner` was computing `bid_depth` and `ask_depth` on 1-5 changed levels instead of the full 50-level book. The ratio and direction outputs were completely unreliable.

### Fix

Added `OrderBookState` struct to maintain the live order book and merge delta updates:

```rust
struct OrderBookState {
    bids: BTreeMap<u64, f64>,  // price_bits → size (integer keys avoid float issues)
    asks: BTreeMap<u64, f64>,
}

impl OrderBookState {
    fn apply(&mut self, levels: &[[String; 2]], is_bids: bool) {
        let map = if is_bids { &mut self.bids } else { &mut self.asks };
        for level in levels {
            let price: f64 = level[0].parse().unwrap_or(0.0);
            let size: f64 = level[1].parse().unwrap_or(0.0);
            let key = price.to_bits();
            if size == 0.0 { map.remove(&key); } else { map.insert(key, size); }
        }
    }
}
```

Now in `handle_message`:

```rust
// AFTER — CORRECT
let msg: BybitBookMessage = serde_json::from_str(text)?;
let mut book = self.book_state.lock().unwrap();

if msg.msg_type == "snapshot" {
    book.clear();  // Reset on snapshot
}

book.apply(&msg.data.bids, true);
book.apply(&msg.data.asks, false);

let snapshot = book.to_snapshot(ts);  // Full 50-level reconstructed book
let _ = self.book_tx.send(snapshot);
```

**Impact**: Book asymmetry signal now reflects the actual full order book state, not just the last few changed levels.

---

## Bug 2: Liquidation Direction Inverted (HIGH)

### Problem

In Bybit's liquidation stream:
- `side = "Buy"` means a **long position was liquidated** (forced sell) → price fell → bearish
- `side = "Sell"` means a **short position was liquidated** (forced buy) → price rose → bullish

The variable naming was correct:

```rust
Side::Buy => long_vol += size,   // long positions getting wiped
Side::Sell => short_vol += size, // short positions getting wiped
```

But the direction mapping was backwards:

```rust
// BEFORE — WRONG
let direction = if ratio > self.config.liquidation_ratio_threshold {
    Some(TrendDirection::Long)   // ← BUG: many longs liquidated = bearish, not bullish!
} else if ratio < (1.0 / self.config.liquidation_ratio_threshold) {
    Some(TrendDirection::Short)  // ← BUG: many shorts liquidated = bullish, not bearish!
}
```

### Fix

Swapped the direction mapping:

```rust
// AFTER — CORRECT
let direction = if ratio > self.config.liquidation_ratio_threshold {
    Some(TrendDirection::Short)  // many longs liquidated → bearish confirmation
} else if ratio < (1.0 / self.config.liquidation_ratio_threshold) {
    Some(TrendDirection::Long)   // many shorts liquidated → bullish confirmation
} else {
    None
};
```

**Impact**: Liquidation skew signal now correctly confirms trend direction instead of contradicting it.

---

## Bug 3: ExitManager Position Tracking Never Initialized (MEDIUM)

### Problem

`ExitManager` had a fully built `set_position()` / `clear_position()` API and tracked:
- `position_direction`
- `position_entry_price`
- `position_entry_time`

But nothing in `main.rs` ever called `set_position()`. So `position_direction` was permanently `None`, and the exit check always fell through to `false`:

```rust
// BEFORE — this block NEVER fired because position_direction was always None
let should_exit = match (&self.position_direction, &transition.to_state) {
    (Some(TrendDirection::Long), TrendState::Neutral) => true,
    ...
    _ => false,  // ← always hits here
};
```

In demo mode, `DemoTradingExecutor` handles its own exits, so this wasn't noticed. But if you ever switched to a non-demo execution path, there would be no exit handling.

### Fix

Made `ExitManager` subscribe to `entry_rx` and track position state itself:

```rust
// AFTER — CORRECT
pub struct ExitManager {
    transition_rx: broadcast::Receiver<StateTransition>,
    entry_rx: broadcast::Receiver<EntrySignal>,  // ← NEW
    exit_tx: broadcast::Sender<ExitSignal>,
    // ... position tracking fields
}

pub async fn run(&mut self) {
    loop {
        tokio::select! {
            // Track position state from entry signals
            Ok(entry) = self.entry_rx.recv() => {
                self.set_position(entry.entry_price, entry.timestamp, entry.direction);
            }

            // Check for exit conditions on state transitions
            Ok(transition) = self.transition_rx.recv() => {
                // ... exit logic now works because position_direction is set
            }
        }
    }
}
```

Updated `main.rs` to pass `entry_rx` to `ExitManager`:

```rust
let entry_rx_em = entry_rx.resubscribe();
let mut exit_manager = exit::ExitManager::new(state_rx_exit, entry_rx_em, exit_tx_em);
```

**Impact**: ExitManager now properly tracks position state and will emit exit signals on state transitions. This is critical for any non-demo execution mode.

---

## Testing Recommendations

1. **Book Asymmetry**: Monitor the `bid_depth` and `ask_depth` values in logs — they should now consistently show 50-level totals, not 1-5 level totals.

2. **Liquidation Skew**: Watch for liquidation signals during volatile moves — they should now **confirm** the trend direction (many long liqs during downtrends, many short liqs during uptrends).

3. **ExitManager**: If you ever disable demo mode or add a paper trading mode, verify that exits fire on state transitions.

---

## Files Changed

- `src/websocket.rs` — Added `OrderBookState` and delta merging logic
- `src/liquidation.rs` — Fixed direction mapping (one-line swap)
- `src/exit.rs` — Added `entry_rx` subscription and position tracking
- `src/main.rs` — Wired `entry_rx` to `ExitManager`
