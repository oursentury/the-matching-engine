# Entry Restrictions — Preventing Overtrading

## Problem

The entry detector was firing **immediately** on every state transition when `use_pullback_exhaustion = false`. If the state machine was flipping rapidly between `TrendingLong`, `TrendingShort`, and `Neutral`, this resulted in thousands of entry signals per second.

## Solution

Added three layers of entry restrictions to prevent overtrading:

### 1. State Stability Requirement

**Parameter**: `min_state_stability_secs` (default: 15 seconds)

The trend state must hold for at least 15 seconds before an entry is allowed. This prevents entries on brief state flickers.

```rust
// State must be stable for 15s before entry
if state_duration < self.config.min_state_stability_secs {
    return (false, "state not stable yet");
}
```

**Example**: If the state flips `Neutral → TrendingLong → Neutral → TrendingLong` within 10 seconds, no entry fires. The state must hold `TrendingLong` for a full 15 seconds.

---

### 2. Global Entry Cooldown

**Parameter**: `min_entry_cooldown_secs` (default: 30 seconds)

Minimum time between **any two entries**, regardless of direction. This is a hard rate limit on entry frequency.

```rust
// 30s minimum between any entries
if since_last_entry < self.config.min_entry_cooldown_secs {
    return (false, "global cooldown active");
}
```

**Example**: If you enter long at 10:00:00, you cannot enter again (long or short) until 10:00:30.

---

### 3. Direction Re-Entry Cooldown

**Parameter**: `min_reentry_cooldown_secs` (default: 60 seconds)

Minimum time before re-entering the **same direction** after exiting. This prevents rapid long → exit → long → exit cycles.

```rust
// 60s before re-entering same direction
if since_last_dir_entry < self.config.min_reentry_cooldown_secs {
    return (false, "direction re-entry cooldown active");
}
```

**Example**: If you enter long at 10:00:00 and exit at 10:00:15, you cannot enter long again until 10:01:00. But you could enter short at 10:00:45 (after the 30s global cooldown).

---

## Configuration

All three parameters are configurable in `config.rs`:

```rust
pub struct Config {
    // ... other fields
    
    /// Minimum seconds a trend state must hold before entry is allowed
    pub min_state_stability_secs: i64,
    
    /// Minimum seconds between any two entries (global cooldown)
    pub min_entry_cooldown_secs: i64,
    
    /// Minimum seconds before re-entering the same direction after exit
    pub min_reentry_cooldown_secs: i64,
}

impl Default for Config {
    fn default() -> Self {
        Self {
            // ... other defaults
            
            // Entry restrictions to prevent overtrading
            min_state_stability_secs: 15,      // State must hold 15s before entry
            min_entry_cooldown_secs: 30,       // 30s minimum between any entries
            min_reentry_cooldown_secs: 60,     // 60s before re-entering same direction
        }
    }
}
```

---

## Tuning Recommendations

### Conservative (Low Frequency)
```rust
min_state_stability_secs: 30,    // Wait 30s for state confirmation
min_entry_cooldown_secs: 60,     // 1 minute between entries
min_reentry_cooldown_secs: 120,  // 2 minutes before re-entry
```
**Result**: Maximum ~1 trade per minute, very selective entries.

### Moderate (Default)
```rust
min_state_stability_secs: 15,    // Wait 15s for state confirmation
min_entry_cooldown_secs: 30,     // 30s between entries
min_reentry_cooldown_secs: 60,   // 1 minute before re-entry
```
**Result**: Maximum ~2 trades per minute, balanced approach.

### Aggressive (High Frequency)
```rust
min_state_stability_secs: 5,     // Wait 5s for state confirmation
min_entry_cooldown_secs: 10,     // 10s between entries
min_reentry_cooldown_secs: 20,   // 20s before re-entry
```
**Result**: Maximum ~6 trades per minute, more responsive but higher risk of whipsaws.

---

## Implementation Details

### Entry Flow

1. **State Transition** → `TrendingLong` or `TrendingShort`
2. **State Entry Time Recorded** → `state_entered_at = now`
3. **Entry Attempt** → `send_entry(direction, confidence)`
4. **Cooldown Checks** → All three restrictions validated:
   - ✓ State stable for 15s?
   - ✓ 30s since last entry?
   - ✓ 60s since last entry in this direction?
5. **Entry Sent** (if all checks pass) → Signal broadcast, timestamps updated

### Logging

All entry blocks are logged with the specific reason:

```
EntryDetector: entry blocked for Long - state not stable yet
EntryDetector: entry blocked for Short - global cooldown active
EntryDetector: entry blocked for Long - direction re-entry cooldown active
EntryDetector: SENDING ENTRY SIGNAL - Long
```

This makes it easy to see why entries are being rejected and tune the parameters accordingly.

---

## Testing

After these changes, monitor your logs for:

1. **Entry frequency**: Should drop from thousands/sec to ~1-2 per minute (with defaults)
2. **Block reasons**: Watch which cooldown is triggering most often
3. **Missed opportunities**: If you see good trends being skipped, reduce the cooldown values
4. **Overtrading**: If still taking too many trades, increase the cooldown values

---

## Files Changed

- `src/config.rs` — Added three new cooldown parameters
- `src/entry.rs` — Added `can_enter()` validation, `send_entry()` helper, and cooldown tracking fields
