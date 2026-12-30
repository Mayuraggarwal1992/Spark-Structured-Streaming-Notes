# Counting transactions in the last five minutes

Imagine a customer makes six purchases. Spread across a day, that might be routine. Six purchases in five minutes might be worth a second look. A fraud check needs to know **how close together the purchases were**. A daily total can't tell us that.

When a batch of payments comes in, we want to answer one question for each active user.

> As of this user's latest transaction, how many purchases did they make in the last five minutes, including this one?

We use the time on the payment (event time). The example produces one result per user per micro-batch. If two payments arrive together, we report the count as of the later payment. A check that must score each payment individually would need to evaluate both timestamps separately.

## Follow one customer's purchases

Here are the six payments for `user_123` from the test data below. Assume they arrive in time order. The last column shows the running count so you can check the math. The bold counts are the three batch results.

| Batch | Payment | Event time | Amount | Five-minute count |
| --- | --- | --- | ---: | ---: |
| 1 | T1 | 10:05:00 | $50 | 1 |
| 1 | T2 | 10:05:15 | $75 | 2 |
| 1 | T3 | 10:05:30 | $100 | **3** |
| 2 | T4 | 10:07:45 | $60 | 4 |
| 2 | T5 | 10:07:50 | $85 | **5** |
| 3 | T6 | 10:11:30 | $90 | **3** |

**Why does buying something make the count go down?**

At **10:07:50**, look back to **10:02:50**. Even the first payment is only 2 minutes 50 seconds old, so all five count. Together they add up to $370.

At **10:11:30**, look back to **10:06:30**. The first three payments are now too old. T4 and T5 still count, and T6 joins them. We lost three and gained one, leaving **3 payments totaling $235**.

```text
10:05:00  10:05:15  10:05:30    10:06:30    10:07:45  10:07:50     10:11:30
   T1        T2        T3          |           T4        T5           T6
          too old                  |<-------- last five minutes ------>|
```

The sample keeps a payment exactly five minutes old (`event_time >= cutoff`). A payment at 10:06:30 would still count at 10:11:30. One at 10:06:29 would drop out.

## Why do the built-in windows give different answers?

### Tumbling windows — how many payments fell in each five-minute block?

Think of a cashier starting a fresh tally at 10:00, 10:05, 10:10 and so on. Spark includes the start of each block and excludes its end. A payment at exactly 10:05:00 starts the **10:05** block.

| Clock interval | Payments | Count |
| --- | --- | ---: |
| 10:00 up to 10:05 | None | 0 |
| 10:05 up to 10:10 | T1–T5 | 5 |
| 10:10 up to 10:15 | T6 | 1 |

At 10:07:50, the current tally happens to agree with our count of five. At 10:11:30, the cashier's fresh tally shows **1**. T4 and T5 are on the previous page even though both happened less than four minutes ago. Adding the whole previous page would give **6** and bring back three expired payments. We need just part of that page.

### Sliding windows — how many payments were there at each scheduled snapshot?

Suppose a dashboard takes a five-minute snapshot every 30 seconds. The snapshots overlap, so they can span the 10:10 boundary. That's useful for tracking trends. The catch is deciding where each snapshot ends.

T5 happened at **10:07:50**, between two scheduled endpoints.

| Five-minute snapshot (end excluded) | Payments in the sample | Count |
| --- | --- | ---: |
| 10:02:30 up to 10:07:30 | T1–T3 | 3 |
| 10:03:00 up to 10:08:00 | T1–T5 | 5 |

The earlier snapshot misses both T4 and T5. The later one gives **5** here, but it also covers another ten seconds. Imagine a sixth purchase at 10:07:55. It would change the 10:08 snapshot to **6**, even though the answer at 10:07:50 should stay **5**.

A shorter slide gives more snapshots. The endpoints still follow a schedule. Use a sliding window when a scheduled count is what you want. For this check, each user's latest payment sets the endpoint.

### Session windows — how many payments happened during one shopping visit?

Imagine we keep a visit open as long as the shopper keeps coming back within five minutes of their previous purchase. Every new purchase extends the visit.

The longest pause here is **3 minutes 40 seconds**, from T5 to T6. All six payments belong to one session, even though the visit spans **6 minutes 30 seconds**. The session total is **6**. Our five-minute count is **3**.

A session answers “Has the shopper taken a long break?” Our check asks “How old is each payment?” Someone could keep shopping for an hour without taking a five-minute break.

## Why keep state for each user?

Imagine the third batch arrives and all we saved was “5 payments totaling $370.” We know to add $90, but how much should we subtract? The total alone can't tell us which payments expired.

Instead, keep the recent payments and their timestamps for each user. When the next batch arrives, combine it with the saved payments, find the latest event time, discard payments older than the cutoff, and save the remaining ones for next time.

| Batch | New payments | Cutoff | Removed | Saved for next time | Count | Total |
| --- | --- | --- | --- | --- | ---: | ---: |
| 1 | T1–T3 | 10:00:30 | None | T1–T3 | 3 | $225 |
| 2 | T4, T5 | 10:02:50 | None | T1–T5 | 5 | $370 |
| 3 | T6 | 10:06:30 | T1–T3 | T4–T6 | 3 | $235 |

Two details matter when reading [the sample script](rolling_transaction_count_stateful.py).

- **Quiet periods.** The count changes when new data for the user is processed. If the customer stops shopping, the example doesn't publish a lower count every time a payment turns five minutes old. Cleaning up idle state is a separate task.
- **Out-of-order payments.** The script takes the last row in the batch as the latest payment. Spark doesn't guarantee that ordering. To keep the reference time from moving backward, use the maximum event time across saved and incoming payments.

See Spark's guides to [fixed and sliding windows](https://spark.apache.org/docs/latest/api/python/reference/pyspark.sql/api/pyspark.sql.functions.window.html), [session windows](https://spark.apache.org/docs/latest/api/python/reference/pyspark.sql/api/pyspark.sql.functions.session_window.html) and [group state](https://spark.apache.org/docs/latest/api/scala/org/apache/spark/sql/streaming/GroupState.html).

## Implementing the count in PySpark

The walkthrough below uses pseudocode to explain the stateful operation called `flatMapGroupsWithState` in Scala. In PySpark 3.4+, [`applyInPandasWithState`](https://spark.apache.org/docs/latest/api/python/reference/pyspark.sql/api/pyspark.sql.GroupedData.applyInPandasWithState.html) gives the function access to saved state. Plain `applyInPandas` doesn't pass that state.

Keeping individual payments takes more space than keeping a counter. The five-minute cutoff limits the time span, but a busy customer can still have many payments in that span.

## How flatMapGroupsWithState Works

### The Architecture

```
Input DataFrame:
┌─────────────────────────────────────┐
│ user_id | amount | event_time      │
├─────────────────────────────────────┤
│ user_123 | 50  | 10:05:00         │
│ user_123 | 75  | 10:05:15         │
│ user_456 | 100 | 10:05:05         │
│ user_123 | 100 | 10:05:30         │
└─────────────────────────────────────┘
           ↓
     Step 1: groupBy
           ↓
┌──────────────────────────┐
│ User 123                 │
├──────────────────────────┤
│ [50, 75, 100]            │
│ (3 transactions)         │
└──────────────────────────┘

┌──────────────────────────┐
│ User 456                 │
├──────────────────────────┤
│ [100]                    │
│ (1 transaction)          │
└──────────────────────────┘
           ↓
   Step 2: applyInPandasWithState
     (calls function for each group)
           ↓
┌─────────────────────────────────────────────┐
│ For user_123:                               │
│ ─────────────────────────────────────────   │
│ 1. Load state from checkpoint               │
│    previous_txns = [txn1, txn2, ...] (or [])│
│                                             │
│ 2. Merge with current batch                 │
│    all_txns = previous_txns + current_batch │
│                                             │
│ 3. Filter old (>5 min)                      │
│    recent_txns = filter by age              │
│                                             │
│ 4. Compute metrics                          │
│    count = len(recent_txns)                 │
│                                             │
│ 5. Yield output                             │
│    yield {user_id, count, total, ...}       │
│                                             │
│ 6. Update state                             │
│    state.update(recent_txns)                │
└─────────────────────────────────────────────┘
    (Same for user_456)
           ↓
Output DataFrame:
┌─────────────────────────────────────┐
│ user_id | count | total_amount      │
├─────────────────────────────────────┤
│ user_123 | 3    | 225.0            │
│ user_456 | 1    | 100.0            │
└─────────────────────────────────────┘
```

### The Flow Step-by-Step

**Micro-batch N (latest event 10:05:30)**

```
1. Spark receives transactions for batch N
2. Calls groupBy("user_id")
   → Creates groups: {user_123, user_456, ...}

3. For EACH group, calls the state function
   
   For group user_123:
   ┌────────────────────────────────────────┐
   │ process_transaction_state(            │
   │   key=('user_123',)                   │
   │   pdfs=<pandas_dataframe>,            │
   │   state=<state_object>                │
   │ )                                      │
   │                                        │
   │ state.exists = False (first time)     │
   │ Yield: {user_id: 'user_123',          │
   │         count: 3,                      │
   │         total: 225.0}                  │
   │                                        │
   │ state.update(new_state)               │
   └────────────────────────────────────────┘

4. Collects all yielded results
5. Writes to checkpoint directory:
   ✓ user_123 state saved
   ✓ user_456 state saved
```

**Micro-batch N+1 (latest event 10:07:50)**

```
1. Spark receives NEW transactions for batch N+1
2. Calls groupBy("user_id") again
   → Creates groups: {user_123, user_456, ...}

3. For EACH group, calls the state function

   For group user_123:
   ┌────────────────────────────────────────┐
   │ process_transaction_state(            │
   │   key=('user_123',)                   │
   │   pdfs=<pandas_dataframe>,  (NEW!)    │
   │   state=<state_object>                │
   │ )                                      │
   │                                        │
   │ state.exists = True  ← RECOVERED!     │
   │ previous_state = state.get()          │
   │   = {transactions: [txn1, txn2, txn3]}│
   │                                        │
   │ Merge with current batch              │
   │ Filter by age                         │
   │ Yield: {user_id: 'user_123',          │
   │         count: 5,                      │
   │         total: 370.0}                  │
   │                                        │
   │ state.update(new_state)               │
   └────────────────────────────────────────┘

4. Writes updated state to checkpoint
```

---

## Understanding `process_transaction_state` Function

### Function Signature

```python
def process_transaction_state(
    key: Tuple[str],
    pdfs: Iterator,
    state
) -> Iterator:
```

**Parameters:**
- `key` - Grouping key tuple. In our case: `('user_123',)`
- `pdfs` - Iterator of pandas DataFrames for this group's batch data
- `state` - State object with methods: exists(), get(), update(), remove(), setTimeoutDuration(), hasTimedOut()

**Returns:**
- Iterator/Generator (via `yield` statements)
- Yields 0, 1, or many output rows

---

### What the Function Does

#### Step 1: Load Previous State

```python
if state.exists:
    previous_state = state.get
    transactions_list = previous_state.get("transactions", [])
else:
    transactions_list = []
```

**What's happening:**
- Check if state was saved from previous batch
- If yes: Retrieve it (list of previous transactions)
- If no: Initialize empty list (first batch for this user)

**Why:** We need to combine previous transactions with new ones to check their age.

---

#### Step 2: Merge with Current Batch

```python
new_transactions = []
for pdf in pdfs:
    for row in pdf.to_dict('records'):
        new_transactions.append({
            "transaction_id": row["transaction_id"],
            "amount": row["amount"],
            "event_time": row["event_time"],
            "processing_time": row["processing_time"]
        })

all_transactions = transactions_list + new_transactions
```

**What's happening:**
- Convert pandas DataFrame(s) to dictionaries
- Combine previous transactions + new transactions
- Now we have complete history (within age limit)

**Why:** To calculate metrics and determine which transactions are within 5-minute window.

---

#### Step 3: Filter by Age (The Key Logic)

```python
if new_transactions:
    current_time = max(t["event_time"] for t in all_transactions)
    five_mins_ago = current_time - timedelta(minutes=5)
    
    filtered_transactions = [
        txn for txn in all_transactions
        if txn["event_time"] >= five_mins_ago
    ]
else:
    filtered_transactions = all_transactions
```

**What's happening:**
- Use latest transaction timestamp as reference point
- Calculate cutoff: 5 minutes before latest
- Keep transactions at or after the cutoff
- This creates the **rolling window** effect

At 10:11:30 the cutoff is 10:06:30. The filter removes T1, T2 and T3 and keeps T4, T5 and T6.

---

#### Step 4: Calculate Metrics

```python
transaction_count = len(filtered_transactions)
total_amount = sum(txn["amount"] for txn in filtered_transactions)

if filtered_transactions:
    oldest_time = min(txn["event_time"] for txn in filtered_transactions)
    newest_time = max(txn["event_time"] for txn in filtered_transactions)
else:
    oldest_time = None
    newest_time = None

if transaction_count > 10:
    risk_level = "HIGH"
elif transaction_count > 5:
    risk_level = "MEDIUM"
else:
    risk_level = "LOW"
```

**What's happening:**
- Count transactions
- Sum amounts
- Track time range
- Determine risk level based on count

**Why:** Provide fraud detection metrics to downstream systems.

---

#### Step 5: Yield Output

```python
yield {
    "user_id": user_id,
    "transaction_count": transaction_count,
    "total_amount": total_amount if total_amount else 0.0,
    "oldest_transaction_time": oldest_time,
    "newest_transaction_time": newest_time,
    "risk_level": risk_level,
    "processing_time": datetime.now()
}
```

**What's happening:**
- Emit output record as a dictionary
- `yield` makes this a generator function
- Allows 0, 1, or multiple outputs per group

**Example output:**
```python
{
    "user_id": "user_123",
    "transaction_count": 3,
    "total_amount": 225.0,
    "oldest_transaction_time": 2024-01-26 10:05:00,
    "newest_transaction_time": 2024-01-26 10:05:30,
    "risk_level": "LOW",
    "processing_time": 2024-01-26 10:05:32
}
```

**Why:** Send metrics downstream for alerts, dashboards, databases.

---

#### Step 6: Update State

```python
new_state = {
    "user_id": user_id,
    "transactions": filtered_transactions,
    "last_updated": datetime.now()
}
state.update(new_state)
state.setTimeoutDuration(900000)
```

**What's happening:**
- Save filtered transactions for next batch
- Call state.update() to persist
- Set timeout for auto-cleanup

**Why:**
- Next batch will load this state
- Auto-cleanup prevents memory buildup
- Only filtered transactions saved (not old ones)

---

## Core Components Explained

### Component 1: State Initialization

**When:** First time user appears in stream

```python
if state.exists:
    # Load existing
    transactions_list = state.get["transactions"]
else:
    # Initialize fresh
    transactions_list = []
```

**Pattern:**
```
Batch 1: state.exists = False → Initialize []
Batch 2: state.exists = True  → Load from checkpoint
Batch 3: state.exists = True  → Load from checkpoint
```

---

### Component 2: Business Logic (Age-Based Filtering)

**The Core Algorithm:**

```python
# Step A: Get reference time (latest event)
current_time = max(t["event_time"] for t in all_transactions)

# Step B: Calculate cutoff (5 minutes ago)
cutoff_time = current_time - timedelta(minutes=5)

# Step C: Filter (keep only recent)
filtered = [
    txn for txn in all_transactions
    if txn["event_time"] >= cutoff_time
]
```

**Visualization:**

```
Timeline (current time = 10:07:50):
│
├─ 10:05:00 (2:50 ago) ✓ Within 5-min window
│
├─ 10:05:15 (2:35 ago) ✓ Within 5-min window
│
├─ 10:05:30 (2:20 ago) ✓ Within 5-min window
│
├─ 10:07:45 (0:05 ago) ✓ Within 5-min window
│
└─ 10:07:50 (0:00 ago) ✓ Within 5-min window
 
All pass the filter because all are within 5 minutes.

Now, at time 10:11:30:
│
├─ 10:05:00 (6:30 ago)  ❌ Outside 5-min window
│
├─ 10:05:15 (6:15 ago)  ❌ Outside 5-min window
│
├─ 10:05:30 (6:00 ago)  ❌ Outside 5-min window
│
├─ 10:07:45 (3:45 ago) ✓ Within 5-min window
│
├─ 10:07:50 (3:40 ago) ✓ Within 5-min window
│
└─ 10:11:30 (0:00 ago) ✓ Within 5-min window
```

---

### Component 3: Timeout Configuration

**Auto-cleanup for inactive users:**

```python
state.setTimeoutDuration(900000)
```

For example, if Spark processes a user's batch at 10:05:00 and sets a 15-minute processing-time timeout, the earliest deadline is 10:20:00. When Spark invokes the timeout handler, check `state.hasTimedOut` and call `state.remove()` to clear the saved payments.

---

### Component 4: Yielding Output

**Generator function pattern:**

```python
# ❌ Wrong (returns, not yields)
def bad_function():
    return {"count": 3}
    # Error: 'dict' is not iterable

# ✅ Correct (yields, is a generator)
def good_function():
    yield {"count": 3}
    if count > 10:
        yield {"alert": "HIGH"}
    # Can yield 0, 1, or many times
```

**Why yield:**
- `flatMapGroupsWithState` expects a generator (iterator)
- Allows multiple outputs from single invocation
- Memory efficient (streaming, not buffering)

**Multiple outputs example:**
```python
def multi_output_function(key, pdfs, state):
    # Metric 1: Transaction count
    yield {
        "type": "METRICS",
        "count": count,
        "user_id": user_id
    }
    
    # Alert 1: High count alert
    if count > 10:
        yield {
            "type": "ALERT",
            "severity": "HIGH",
            "user_id": user_id
        }
    
    # Alert 2: Large amount alert
    if total_amount > 5000:
        yield {
            "type": "ALERT",
            "severity": "CRITICAL",
            "user_id": user_id
        }
```

---

## Illustrative PySpark setup with a watermark

### Full Setup

```python
from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    col, from_json, current_timestamp
)
from pyspark.sql.types import (
    StructType, StructField, StringType, DoubleType, TimestampType, LongType
)
from pyspark.sql.streaming.state import GroupStateTimeout
from datetime import datetime, timedelta
from typing import Iterator, Tuple
import pandas as pd

# ===== CREATE SPARK SESSION =====
spark = SparkSession.builder \
    .appName("RollingTransactionCount") \
    .master("local[*]") \
    .config("spark.sql.shuffle.partitions", "4") \
    .getOrCreate()

spark.sparkContext.setLogLevel("WARN")

# ===== DEFINE SCHEMAS =====
transaction_schema = StructType([
    StructField("user_id", StringType(), True),
    StructField("transaction_id", StringType(), True),
    StructField("amount", DoubleType(), True),
    StructField("timestamp", TimestampType(), True)
])

output_schema = StructType([
    StructField("user_id", StringType(), True),
    StructField("transaction_count", LongType(), True),
    StructField("total_amount", DoubleType(), True)
])

# ===== READ STREAMING DATA =====
raw_data = spark.readStream \
    .format("socket") \
    .option("host", "localhost") \
    .option("port", 9999) \
    .load()

# ===== PARSE JSON AND ADD TIMESTAMP =====
transactions = raw_data.select(
    from_json(col("value"), transaction_schema).alias("data"),
    current_timestamp().alias("processing_time")
).select(
    col("data.user_id"),
    col("data.transaction_id"),
    col("data.amount"),
    col("data.timestamp").alias("event_time"),
    col("processing_time")
)

# ===== WATERMARKING: Allow 10 min late arrivals =====
transactions_with_watermark = transactions.withWatermark(
    "event_time",
    "10 minutes"
)

# ===== DEFINE STATE FUNCTION =====
def process_transaction_state(
    key: Tuple[str],
    pdfs: Iterator,
    state
) -> Iterator:
    """Process transactions with state management."""
    
    user_id = key[0]
    
    # Check if state has timed out
    if state.hasTimedOut:
        state.remove()
        return
    
    # Load previous state
    if state.exists:
        previous_txns = state.get()
        transactions_list = previous_txns.get("transactions", [])
    else:
        transactions_list = []
    
    # Merge with current batch
    new_txns = []
    for pdf in pdfs:
        for row in pdf.to_dict('records'):
            new_txns.append({
                "transaction_id": row["transaction_id"],
                "amount": row["amount"],
                "event_time": row["event_time"]
            })
    
    all_txns = transactions_list + new_txns
    
    # Filter by age (5 minutes)
    if new_txns:
        current_time = max(t["event_time"] for t in all_txns)
        cutoff = current_time - timedelta(minutes=5)
        filtered = [t for t in all_txns if t["event_time"] >= cutoff]
    else:
        filtered = all_txns
    
    # Compute metrics
    count = len(filtered)
    total = sum(float(t["amount"]) for t in filtered) if filtered else 0.0
    
    # Yield output (return as iterator of pandas DataFrames)
    yield pd.DataFrame({
        "user_id": [user_id],
        "transaction_count": [count],
        "total_amount": [total]
    })
    
    # Update state for next batch
    state.update({"transactions": filtered})
    
    # Set timeout timestamp
    # Convert latest event timestamp to milliseconds and add 15 minutes (900,000 ms)
    # Once the watermark passes the deadline for an idle user,,
    # hasTimedOut will be True on next invocation
    if new_txns:
        latest_timestamp_ms = int(current_time.timestamp() * 1000)
        timeout_ms = latest_timestamp_ms + 900000  # 15 minutes in milliseconds
        state.setTimeoutTimestamp(timeout_ms)

# ===== DEFINE STATE SCHEMA =====
from pyspark.sql.streaming.state import GroupStateTimeout
state_schema = "user_id STRING, transactions ARRAY<STRUCT<transaction_id STRING, amount DOUBLE, event_time TIMESTAMP>>, last_updated TIMESTAMP"

# ===== APPLY STATEFUL PROCESSING =====
result = transactions_with_watermark \
    .groupBy(col("user_id")) \
    .applyInPandasWithState(
        func=process_transaction_state,
        outputStructType=output_schema,
        stateStructType=state_schema,
        outputMode="update",
        timeoutConf=GroupStateTimeout.EventTimeTimeout
    )

# ===== WRITE OUTPUT =====
query = result \
    .writeStream \
    .outputMode("update") \
    .format("console") \
    .option("truncate", False) \
    .start()

# ===== AWAIT TERMINATION =====
try:
    spark.streams.awaitAnyTermination()
except KeyboardInterrupt:
    print("\nStopping...")
    for q in spark.streams.active:
        q.stop()
```

### Which clock controls each decision?

- **Five-minute count.** Use the latest payment time for this user. At 10:11:30, keep payments from 10:06:30 onward.
- **Ten-minute watermark delay.** Spark tracks event-time progress across the stream. Suppose the watermark has reached 10:01:30. T1 at 10:05:00 is newer than the watermark, yet already too old for this user's five-minute count. The age filter still matters.
- **Fifteen-minute timeout.** Use this to clean up inactive users. Choose the timeout mode based on which clock should drive cleanup.

| Timeout mode | How to set it in PySpark | When cleanup becomes eligible |
| --- | --- | --- |
| Processing time | `state.setTimeoutDuration(900000)` | If the batch runs at 10:12:00, the processing clock must advance to at least 10:27:00. |
| Event time | `state.setTimeoutTimestamp(timeout_ms)` | For T6 at 10:11:30, set the deadline to 10:26:30 in epoch milliseconds. The watermark must pass that deadline. |

Renew the timeout on each data call. Spark checks timeouts during triggers, so the callback can run later than the deadline. If the stream stops receiving events, the watermark can stall. On timeout, remove the state and return before processing any payments.

## Why `yield` Before `state.update()`?

### The Order Matters for Correctness

Your code has this order:

```python
# Step 5: Yield output first
yield {
    "user_id": user_id,
    "transaction_count": transaction_count,
    ...
}

# Step 6: Update state second
state.update(new_state)
state.setTimeoutDuration(900000)
```

**This order is intentional and critical.**

### What If You Reverse It?

```python
# WRONG: Update state first
state.update(new_state)  # ← Checkpoint writes state to disk

# Then yield output
yield {...}  # ← Send output downstream

# If crash here between update and yield:
# ❌ State was persisted, but output never reached downstream!
# ❌ Next restart loads state, system thinks data was processed
# ❌ But fraud alert never reached the team!
```

### Why Yield First is Better

```python
# CORRECT: Yield output first
yield {...}  # ← Alert sent to fraud team immediately

# Then update state
state.update(new_state)  # ← Checkpoint writes state to disk

# If crash here between yield and update:
# ✓ Alert already reached fraud team (business action taken)
# ✓ State not yet saved (no harm)
# ✓ Next batch reprocesses and re-saves state
# ✓ Worst case: Team sees duplicate alert (not critical)
```

### The Principle: "Output > State"

| Scenario | Impact |
|----------|--------|
| Output sent, state saved | Perfect ✓ |
| Output sent, state NOT saved | Okay (state saved next batch) ✓ |
| Output NOT sent, state saved | **Disaster** (business action lost) ❌ |

**By yielding first, you guarantee:** "If this function executes, the downstream system will know about it."

---

## Understanding At-Most-Once Semantics

Spark Structured Streaming with state provides **at-most-once** delivery for each micro-batch. Here's what it means:

### What "At-Most-Once" Means

Your data is processed **0 or 1 time, never more than once per source batch.**

```
Possible outcomes for a single micro-batch:

1. Process SUCCESSFULLY
   Input: [txn1, txn2, txn3]
   ↓ (yield and state.update both succeed)
   Output: Alert sent to downstream ✓
   State: Saved to checkpoint ✓
   Result: Data processed exactly once ✓

2. Process PARTIALLY (output succeeds, state fails)
   Input: [txn1, txn2, txn3]
   ↓ (yield succeeds)
   Output: Alert sent to downstream ✓
   ↓ (state.update fails - crash)
   State: NOT saved ❌
   Next restart: Reprocesses same batch
   Result: Output duplicated, state consistent ✓

3. Process FAILS (both output and state fail)
   Input: [txn1, txn2, txn3]
   ↓ (crash before yield)
   Output: Alert NEVER sent ❌
   State: NOT saved ❌
   Next restart: Reprocesses entire batch
   Result: Data processed eventually ✓
```

### What It Does NOT Guarantee

- **Exactly-once:** Not guaranteed (may see duplicate outputs)
- **All-or-nothing:** Not guaranteed per batch (some outputs may succeed, state may fail)
- **Ordered delivery:** Not guaranteed (batches may be reordered)

### Why Yield Before Update Implements At-Most-Once Correctly

```python
Micro-batch execution:

Time 1: yield(output)          ← Output committed
        ↓
Time 2: state.update(state)    ← State committed
        ↓
Time 3: Checkpoint written

If crash at Time 2 (between output and state):
- Output is already downstream (can't undo)
- State will be reprocessed next batch
- Worst case: Duplicate output (but output>state, so acceptable)

If crash at Time 1 (before output):
- Output never reached (can redo)
- State never saved (can redo)
- Next batch starts fresh
- At-most-once: No output sent, so 0 times ✓
```

### Real-World Example

**Your fraud system:**

```python
# Scenario: User 123 has 15 transactions (HIGH RISK)

Batch execution:
1. Load state: [txn1-txn10]
2. Merge with new: [txn11-txn15]
3. Filter by age: All 15 within 5 minutes
4. Yield HIGH RISK alert
   ↓
   Alert reaches Kafka topic ✓
   Fraud team receives notification ✓
   
5. state.update({transactions: [txn1-txn15]})
   ↓
   Checkpoint writes ✓
   
6. [SYSTEM CRASH]

Result:
- Fraud team saw the alert ✓ (action taken)
- State saved on recovery ✓
- At-most-once: Alert sent 1 time ✓
```

**Why this is better than reverse order:**

```python
# WRONG ORDER: Update first
1. state.update({transactions: [txn1-txn15]})
   ↓
   Checkpoint writes ✓
   
2. Yield HIGH RISK alert
   ↓
   [SYSTEM CRASH HERE]
   Alert NEVER sent ❌
   
3. Next restart loads state
   State says: [txn1-txn15] already processed
   Function skips (thinks already handled)
   Alert never reaches fraud team ❌
```

---

### Terminal 1: Start netcat (data source)

```bash
nc -lk localhost 9999
```

### Terminal 2: Run the code

```bash
python rolling_transaction_count_stateful.py
```

### Terminal 3: Send test data

**Batch 1 (10:05:00 - 10:05:30):**
```
{"user_id": "user_123", "transaction_id": "txn_1", "amount": 50.0, "timestamp": "2024-01-26 10:05:00"}
{"user_id": "user_123", "transaction_id": "txn_2", "amount": 75.0, "timestamp": "2024-01-26 10:05:15"}
{"user_id": "user_123", "transaction_id": "txn_3", "amount": 100.0, "timestamp": "2024-01-26 10:05:30"}
```

**Expected Output:**
```
+--------+------------------+---------------+
|user_id |transaction_count |total_amount   |
+--------+------------------+---------------+
|user_123|3                 |225.0          |
+--------+------------------+---------------+
```

**Batch 2 (10:07:45 - 10:07:50):**
```
{"user_id": "user_123", "transaction_id": "txn_4", "amount": 60.0, "timestamp": "2024-01-26 10:07:45"}
{"user_id": "user_123", "transaction_id": "txn_5", "amount": 85.0, "timestamp": "2024-01-26 10:07:50"}
```

**Expected Output:**
```
+--------+------------------+---------------+
|user_id |transaction_count |total_amount   |
+--------+------------------+---------------+
|user_123|5                 |370.0          |
+--------+------------------+---------------+
```

**Batch 3 (10:11:30):**
```
{"user_id": "user_123", "transaction_id": "txn_6", "amount": 90.0, "timestamp": "2024-01-26 10:11:30"}
```

**Expected Output:**
```
+--------+------------------+---------------+
|user_id |transaction_count |total_amount   |
+--------+------------------+---------------+
|user_123|3                 |235.0          | ← COUNT DECREASED!
+--------+------------------+---------------+
```

**Note:** Count decreased from 5 to 3 because transactions 1, 2, 3 are now older than 5 minutes!

---

## Summary

Use tumbling windows for fixed reporting periods, sliding windows for overlapping snapshots, and sessions for visits separated by inactivity. Here the latest payment sets the end of the five-minute interval. Saving recent payments per user lets us subtract exactly the ones that have expired. That's how six payments in one visit become **three payments worth $235** at 10:11:30.
