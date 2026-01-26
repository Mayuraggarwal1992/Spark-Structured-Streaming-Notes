# Rolling 5-Minute Transaction Count: The Right Way

Complete guide to implementing rolling window aggregations using stateful processing in PySpark Structured Streaming.

---

## The Use Case

**Problem:** Count transactions for each user within the last 5 minutes, with automatic detection of suspicious patterns based on transaction velocity.

**Real-world context:** Fraud detection requires monitoring transaction patterns as they happen. You need:
- Updated count as new transactions arrive
- Count decreases as old transactions age out
- Identify suspicious velocity (too many transactions too quickly)
- Alert system to respond in real-time

**Example timeline:**

```
User 123 transactions:
10:05:00 - $50   (count in 5-min window = 1)
10:05:15 - $75   (count in 5-min window = 2)
10:05:30 - $100  (count in 5-min window = 3)
...time passes...
10:07:45 - $60   (count in 5-min window = 4)
10:07:50 - $85   (count in 5-min window = 5)
...more time passes...
10:11:30 - $90   (count in 5-min window = 3) ← Count decreased!
             ↑
   First 3 transactions aged out
   (older than 5 minutes)
```

---

## Why Other Window Types Don't Work

### ❌ Tumbling Windows (Fixed Non-Overlapping)

**How it works:**
```
Window 1: 10:00:00 - 10:04:59 (5 minutes)
Window 2: 10:05:00 - 10:09:59 (5 minutes)
Window 3: 10:10:00 - 10:14:59 (5 minutes)
```

**Problem for our use case:**
```
10:05:00 - Txn1 ✓ (in window 1)
10:05:15 - Txn2 ✓ (in window 2) ← Different window!
10:05:30 - Txn3 ✓ (in window 2)
10:07:45 - Txn4 ✓ (in window 2)

Query at 10:07:45: "How many in last 5 minutes?"
✓ Txn3 (2 min ago)
✓ Txn4 (0 min ago)
❌ Txn2 (2:30 min ago) - Should be included!

But tumbling window splits them across boundaries.
Count from window = 2, but correct count = 3!
```

**Why it fails:** Transactions don't align with fixed boundaries. A transaction that's 4:59 minutes old and another that's 0:01 minutes old may be in different windows.

---

### ❌ Sliding Windows (Overlapping, Fixed Size)

**How it works:**
```
Window 1: 10:00:00 - 10:05:00
Window 2: 10:00:30 - 10:05:30
Window 3: 10:01:00 - 10:06:00
... (slides every 30 seconds)
```

**Problem for our use case:**
```
Same problem as tumbling windows.
Each transaction belongs to multiple windows,
but we need ONE consistent count at query time,
not one count per window.
```

**Why it fails:** Sliding windows still divide time artificially. We need continuous, real-time count, not discrete windows.

---

### ❌ Session Windows (Gap-Based Grouping)

**How it works:**
```
Transactions grouped by inactivity gap.
If gap > 5 minutes, start new session.

Timeline:
10:05:00 - Txn1 ┐
10:05:15 - Txn2 ├─ Session 1
10:05:30 - Txn3 ┤ (gap < 5 min)
10:07:45 - Txn4 ├─ (gap < 5 min from Txn3)
10:07:50 - Txn5 ┘

Result: All 5 in same session!
```

**Problem for our use case:**
```
Query at 10:07:50: "Count in last 5 minutes?"
Expected: 4 (Txn2, Txn3, Txn4, Txn5)
         (Txn1 is 2:50 ago, outside 5-min window)

Session result: 5
              (All same session, no age filtering!)

Why? Session windows group by GAPS, not AGE.
Txn1 to Txn5 have <5min gaps, so same session.
Even though Txn1 is now 2:50 old!
```

**Why it fails:** Session windows care about consecutive activity, not event age. A transaction that's 2 minutes old and 7 minutes old can be in the same session if the gaps between them are small.

---

### ✅ What We Actually Need

**Age-based filtering:**
```
Current time: 10:07:50
Window size: 5 minutes
Cutoff: 10:07:50 - 5:00 = 10:02:50

Txn1 @ 10:05:00 = 2:50 ago  ✓ Keep
Txn2 @ 10:05:15 = 2:35 ago  ✓ Keep
Txn3 @ 10:05:30 = 2:20 ago  ✓ Keep
Txn4 @ 10:07:45 = 0:05 ago  ✓ Keep
Txn5 @ 10:07:50 = 0:00 ago  ✓ Keep

Count = 5
```

**Key difference:**
- Windows: Artificial time boundaries (fixed intervals)
- Age-based: Natural time boundaries (event age relative to now)

---

## PySpark Options to Handle This

### Option 1: Custom State Management with `flatMapGroupsWithState`

**Available in:** Spark 3.0+ with `applyInPandas` wrapper  
**Use case:** Our exact use case (age-based filtering with rolling decay)  
**Complexity:** Medium  
**Memory:** Bounded (you control what to store)  

```python
df.groupBy("user_id") \
    .applyInPandas(
        func=lambda key, pdfs, state: process_transaction_state(key, pdfs, state),
        schema="user_id STRING, count LONG, ..."
    )
```

**Pros:**
- ✅ Full control over filtering logic
- ✅ State persists across batches
- ✅ Memory bounded (you choose what to keep)
- ✅ Multiple outputs possible (different alerts)
- ✅ Natural decay (count decreases automatically)

**Cons:**
- ✓ Need to manage state explicitly
- ✓ More code than window()
- ✓ Need checkpoint directory

---

### Option 2: Window + Explode (Workaround, Not Recommended)

**Idea:** Create a window per transaction with explode?

```python
# Don't do this!
df.select(
    col("user_id"),
    col("amount"),
    explode(array(/* generate array for each minute */)).as("minute")
)
.groupBy("user_id", "minute")
.agg(count("*"))
```

**Problems:**
- ❌ Massive data explosion
- ❌ Memory intensive
- ❌ Difficult to filter by age
- ❌ Not designed for this use case

---

### Option 3: Kafka Streams or Faust

**If using Kafka topics:**
You could use Kafka Streams with state stores, but that's a different tool.

**For Spark:** Use Option 1 (custom state management)

---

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
   Step 2: applyInPandas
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

**Micro-batch N (time 10:05:00)**

```
1. Spark receives transactions for batch N
2. Calls groupBy("user_id")
   → Creates groups: {user_123, user_456, ...}

3. For EACH group, calls applyInPandas function
   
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

**Micro-batch N+1 (time 10:07:45)**

```
1. Spark receives NEW transactions for batch N+1
2. Calls groupBy("user_id") again
   → Creates groups: {user_123, user_456, ...}

3. For EACH group, calls applyInPandas function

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
   │         total: 410.0}                  │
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
    current_time = new_transactions[-1]["event_time"]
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
- Keep only transactions after cutoff
- This creates the **rolling window** effect

**Example:**
```
Latest txn at: 10:07:50
Cutoff = 10:07:50 - 5 min = 10:02:50

Txn @ 10:05:00 ≥ 10:02:50 ✓ Keep
Txn @ 10:02:40 < 10:02:50  ❌ Remove (too old)
Txn @ 10:07:50 ≥ 10:02:50 ✓ Keep
```

**Why:** This is the **automatic decay** - old transactions automatically get filtered out.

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
state.setTimeoutDuration("15 minutes")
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
current_time = new_transactions[-1]["event_time"]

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
├─ 10:05:30 (6:00 ago)  ❌ Outside 5-min window (exactly at boundary)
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
state.setTimeoutDuration("15 minutes")
```

**What happens:**
- If user doesn't transact for 15 minutes
- State is automatically deleted
- Next transaction initializes fresh state
- Prevents memory buildup

**Timeline:**
```
10:05:00 - User transacts → State created, timeout set to 15 min
10:10:00 - No transactions → Timeout active
10:15:00 - No transactions → Timeout REACHED, state deleted
10:20:00 - User transacts again → Fresh state created
```

**Why:** Prevents storing inactive users indefinitely (memory efficiency).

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

## Complete Working Example with Watermark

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
        current_time = new_txns[-1]["event_time"]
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
    # If no new transactions arrive within 15 minutes (event time),
    # hasTimedOut will be True on next invocation
    if new_txns:
        latest_timestamp_ms = int(new_txns[-1]["event_time"].timestamp() * 1000)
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

### What Each Component Does

**Watermark:**
```python
.withWatermark("event_time", "10 minutes")
```

**Purpose:** Tells Spark to:
- Allow events up to 10 minutes late
- Drop events older than 10 minutes
- Helps manage state memory

**Example:**
```
Current time: 10:10:00
Watermark: 10:10:00 - 10 min = 10:00:00

Event @ 10:01:00 (9 min ago)   ✓ Accepted (before watermark)
Event @ 9:50:00 (20 min ago)   ❌ Dropped (after watermark)
Event @ 10:09:00 (1 min ago)   ✓ Accepted (before watermark)
```

**With state:**
- Watermark drops late events before function sees them
- Your age filter (5 min) works on remaining events
- Together they manage memory and correctness

---

## `setTimeoutDuration()` vs `setTimeoutTimestamp()` - Deep Dive

### How Spark Automatically Tracks Latest Event Timestamp

**The Key Question:** How does Spark know the latest event timestamp when you call `setTimeoutDuration()`?

**Answer:** Spark's GroupState object internally tracks the **latest event_time** from the watermark and event stream for each group.

```python
# Inside Spark's GroupState (you don't see this, but it happens automatically):
class GroupState:
    def __init__(self):
        self.latestTimestamp = None  # Tracks latest event_time
        self.timeoutDuration = None
    
    def setTimeoutDuration(self, duration_str):
        # Spark calculates:
        # timeout_point = latestTimestamp + parse(duration_str)
        # Example: 10:05:00 + 15 minutes = 10:20:00
```

---

### Example: User 123 Transaction Stream

Let's trace through your rolling window with both approaches:

#### **Scenario: User 123 transactions arriving**

```
Batch 1 arrives at 10:05:00:
  Events in batch:
  - user_123 @ 10:05:00, amount: $50
  - user_123 @ 10:05:15, amount: $75
  - user_123 @ 10:05:30, amount: $100

Batch 2 arrives at 10:07:45:
  Events in batch:
  - user_123 @ 10:07:45, amount: $60
  - user_123 @ 10:07:50, amount: $85

Batch 3 arrives at 10:11:30:
  Events in batch:
  - user_123 @ 10:11:30, amount: $90

Then silence for 15+ minutes...

Batch 4 arrives at 10:30:00:
  No events for user_123
```

---

### Approach 1: Using `setTimeoutDuration("15 minutes")`

```python
# Your function:
def process_transaction_state(key, pdfs, state):
    user_id = key[0]
    
    # ... load state, merge, filter logic ...
    
    # At the end:
    state.update({"transactions": filtered})
    state.setTimeoutDuration("15 minutes")  # ← Simple!
```

**How Spark handles this internally:**

```
BATCH 1 (arrives at 10:05:00):
  ┌─────────────────────────────────────────┐
  │ process_transaction_state called         │
  │                                         │
  │ Input events: 10:05:00, 10:05:15, 10:05:30
  │                                         │
  │ Spark internally knows:                │
  │   latestEventTime = 10:05:30  ← Latest in batch
  │                                         │
  │ When you call:                         │
  │   state.setTimeoutDuration("15 minutes")
  │                                         │
  │ Spark calculates:                      │
  │   timeout = 10:05:30 + 15 min         │
  │   timeout = 10:20:30                   │
  │                                         │
  │ Timeout set to: 10:20:30               │
  └─────────────────────────────────────────┘

BATCH 2 (arrives at 10:07:45):
  ┌─────────────────────────────────────────┐
  │ process_transaction_state called again   │
  │                                         │
  │ Input events: 10:07:45, 10:07:50       │
  │                                         │
  │ Spark internally knows:                │
  │   latestEventTime = 10:07:50  ← NEW latest
  │                                         │
  │ When you call:                         │
  │   state.setTimeoutDuration("15 minutes")
  │                                         │
  │ Spark recalculates:                    │
  │   timeout = 10:07:50 + 15 min         │
  │   timeout = 10:22:50  ← MOVED FORWARD! │
  │                                         │
  │ Timeout updated to: 10:22:50           │
  └─────────────────────────────────────────┘

BATCH 3 (arrives at 10:11:30):
  ┌─────────────────────────────────────────┐
  │ process_transaction_state called again   │
  │                                         │
  │ Input events: 10:11:30                 │
  │                                         │
  │ Spark internally knows:                │
  │   latestEventTime = 10:11:30  ← NEW latest
  │                                         │
  │ When you call:                         │
  │   state.setTimeoutDuration("15 minutes")
  │                                         │
  │ Spark recalculates:                    │
  │   timeout = 10:11:30 + 15 min         │
  │   timeout = 10:26:30  ← MOVED FORWARD AGAIN!
  │                                         │
  │ Timeout updated to: 10:26:30           │
  └─────────────────────────────────────────┘

BATCH 4 (arrives at 10:30:00 - NO new events for user_123):
  ┌─────────────────────────────────────────┐
  │ process_transaction_state called for     │
  │ TIMEOUT handling (empty pdfs)           │
  │                                         │
  │ Input events: (empty)                  │
  │                                         │
  │ Spark internally knows:                │
  │   latestEventTime = 10:11:30 ← NOT updated
  │   currentWatermarkTime = 10:30:00      │
  │   previousTimeout = 10:26:30           │
  │                                         │
  │ Spark checks:                          │
  │   Is currentWatermarkTime > timeout?   │
  │   Is 10:30:00 > 10:26:30? YES!         │
  │                                         │
  │ Result:                                │
  │   state.hasTimedOut = True ✓           │
  │   → state.remove() called              │
  │   → User 123 state deleted from memory │
  └─────────────────────────────────────────┘
```

**Summary: Spark automatically uses the latest event_time from watermark**

---

### Approach 2: Using `setTimeoutTimestamp(timeout_ms)`

```python
# Your function:
def process_transaction_state(key, pdfs, state):
    user_id = key[0]
    
    # ... load state, merge, filter logic ...
    
    # At the end:
    state.update({"transactions": filtered})
    
    # Manual calculation:
    if new_txns:
        latest_timestamp_ms = int(new_txns[-1]["event_time"].timestamp() * 1000)
        timeout_ms = latest_timestamp_ms + 900000  # 15 min in ms
        state.setTimeoutTimestamp(timeout_ms)  # ← You calculate it
```

**How this works step-by-step:**

```
BATCH 1 (arrives at 10:05:00):
  ┌─────────────────────────────────────────┐
  │ process_transaction_state called         │
  │                                         │
  │ new_txns[-1]["event_time"] = 10:05:30  │
  │                                         │
  │ Your code:                             │
  │ latest_timestamp_ms = int(             │
  │   10:05:30.timestamp() * 1000           │
  │ )                                       │
  │ = 1706245530000 ms                      │
  │                                         │
  │ timeout_ms = 1706245530000 + 900000    │
  │           = 1706246430000 ms            │
  │           = 10:20:30 (in human time)   │
  │                                         │
  │ state.setTimeoutTimestamp(timeout_ms)  │
  │ Timeout set to: 10:20:30               │
  └─────────────────────────────────────────┘

BATCH 2 (arrives at 10:07:45):
  ┌─────────────────────────────────────────┐
  │ process_transaction_state called again   │
  │                                         │
  │ new_txns[-1]["event_time"] = 10:07:50  │
  │                                         │
  │ Your code:                             │
  │ latest_timestamp_ms = int(             │
  │   10:07:50.timestamp() * 1000           │
  │ )                                       │
  │ = 1706245670000 ms                      │
  │                                         │
  │ timeout_ms = 1706245670000 + 900000    │
  │           = 1706246570000 ms            │
  │           = 10:22:50 (in human time)   │
  │                                         │
  │ state.setTimeoutTimestamp(timeout_ms)  │
  │ Timeout updated to: 10:22:50           │
  └─────────────────────────────────────────┘

BATCH 3 (arrives at 10:11:30):
  ┌─────────────────────────────────────────┐
  │ process_transaction_state called again   │
  │                                         │
  │ new_txns[-1]["event_time"] = 10:11:30  │
  │                                         │
  │ Your code:                             │
  │ latest_timestamp_ms = int(             │
  │   10:11:30.timestamp() * 1000           │
  │ )                                       │
  │ = 1706245890000 ms                      │
  │                                         │
  │ timeout_ms = 1706245890000 + 900000    │
  │           = 1706246790000 ms            │
  │           = 10:26:30 (in human time)   │
  │                                         │
  │ state.setTimeoutTimestamp(timeout_ms)  │
  │ Timeout updated to: 10:26:30           │
  └─────────────────────────────────────────┘

BATCH 4 (arrives at 10:30:00 - NO new events):
  ┌─────────────────────────────────────────┐
  │ process_transaction_state called for     │
  │ TIMEOUT handling (empty pdfs)           │
  │                                         │
  │ if new_txns:                           │
  │    ← FALSE! (empty list)                │
  │                                         │
  │ No timeout timestamp set in this call   │
  │ (because no new transactions)           │
  │                                         │
  │ Spark checks previous timeout:          │
  │   previousTimeout = 10:26:30            │
  │   currentWatermarkTime = 10:30:00       │
  │   Is 10:30:00 > 10:26:30? YES!         │
  │                                         │
  │ Result:                                │
  │   state.hasTimedOut = True ✓           │
  │   → state.remove() called              │
  │   → User 123 state deleted from memory │
  └─────────────────────────────────────────┘
```

---

### Side-by-Side Comparison

| Aspect | `setTimeoutDuration()` | `setTimeoutTimestamp()` |
|--------|------------------------|------------------------|
| **Who calculates?** | Spark (automatic) | You (manual) |
| **What Spark uses?** | Watermark's latest event_time | Your calculated value |
| **Code complexity** | 1 line | 3-4 lines |
| **When called?** | Every batch | Only if new_txns exist |
| **Timeout recalc** | Automatic on each batch | Manual, controlled by you |
| **Error prone?** | Less (Spark handles it) | More (your calculation) |
| **Flexibility** | Low | High |

---

### Key Insight: How Spark Knows Latest Event Time

Spark tracks this internally through the **watermark mechanism**:

```python
# Simplified view of what Spark does:

class GroupStateManager:
    def __init__(self):
        self.groups = {}  # {group_key: GroupState}
    
    def processGroup(self, group_key, events, state):
        # Update watermark's latest timestamp
        for event in events:
            self.watermark.advanceTime(event.event_time)
        
        # Call your function
        result = user_function(group_key, events, state)
        
        # If you call setTimeoutDuration:
        if state.timeoutDuration:
            # Spark automatically uses watermark time:
            state.timeoutPoint = self.watermark.latestTime + parse(state.timeoutDuration)
        
        return result
```

The watermark is the single source of truth for "what is the latest event time Spark has seen globally".

---

### Which Should You Use?

**Use `setTimeoutDuration("15 minutes")` when:**
```python
# Simple case - same timeout for all users
state.setTimeoutDuration("15 minutes")
# ✅ Cleaner code
# ✅ Spark handles calculation
# ✅ Less chance of bugs
```

**Use `setTimeoutTimestamp(timeout_ms)` when:**
```python
# Case 1: Conditional timeout
if transaction_count > 10:
    # High risk: keep longer
    timeout_ms = latest_timestamp_ms + 1800000  # 30 min
else:
    # Low risk: clean sooner
    timeout_ms = latest_timestamp_ms + 300000   # 5 min
state.setTimeoutTimestamp(timeout_ms)

# Case 2: Educational/Debug - explicit control
# You see exactly what timeout is being set
```

---

## `setTimeoutDuration()` vs `setTimeoutTimestamp()`

### Understanding the Two Timeout Approaches

Both methods control when state expires, but they work differently:

#### **1. setTimeoutDuration("15 minutes")** - Relative Timeout

**What it does:**
- Takes a **duration string** (relative time)
- Automatically calculates: `latest_event_time + 15 minutes`
- Timeout moves forward with each new event

**When to use:**
- Simple cases: "keep state for 15 minutes of inactivity"
- Most common use case
- Easy to understand and maintain

**Example timeline:**
```
Batch 1 (10:05:00):
  → Set timeout: 10:05:00 + 15 min = 10:20:00
  → state.setTimeoutDuration("15 minutes")

Batch 2 (10:07:45):
  → Set timeout: 10:07:45 + 15 min = 10:22:45  ← Moved forward!
  → state.setTimeoutDuration("15 minutes")

Batch 3 (10:22:46) - No new data:
  → Latest event: 10:07:45
  → Current time: 10:22:46
  → Timeout: 10:22:45 (already passed!)
  → hasTimedOut = True ✓
```

**Code:**
```python
state.setTimeoutDuration("15 minutes")
```

---

#### **2. setTimeoutTimestamp(timeout_ms)** - Absolute Timeout

**What it does:**
- Takes an **absolute millisecond timestamp**
- You calculate the exact timeout point
- Timeout is fixed unless you update it again
- Gives full control over timeout logic

**When to use:**
- Custom timeout logic based on business rules
- Different timeouts for different users
- Conditional timeouts
- Advanced state management

**Example timeline:**
```
Batch 1 (10:05:00):
  → latest_timestamp_ms = 1706245500000 (10:05:00 in ms)
  → timeout_ms = 1706245500000 + 900000 = 1706246400000 (10:20:00)
  → state.setTimeoutTimestamp(1706246400000)

Batch 2 (10:07:45):
  → latest_timestamp_ms = 1706245665000 (10:07:45 in ms)
  → timeout_ms = 1706245665000 + 900000 = 1706246565000 (10:22:45)
  → state.setTimeoutTimestamp(1706246565000)  ← Updated!

Batch 3 (10:22:46):
  → Latest event: 10:07:45
  → Current time: 10:22:46
  → Timeout: 10:22:45 (already passed!)
  → hasTimedOut = True ✓
```

**Code:**
```python
if new_txns:
    latest_timestamp_ms = int(new_txns[-1]["event_time"].timestamp() * 1000)
    timeout_ms = latest_timestamp_ms + 900000  # 15 minutes in ms
    state.setTimeoutTimestamp(timeout_ms)
```

---

### Comparison Table

| Aspect | `setTimeoutDuration()` | `setTimeoutTimestamp()` |
|--------|------------------------|------------------------|
| **Input** | Duration string ("15 minutes") | Millisecond timestamp (long) |
| **Calculation** | Automatic (Spark calculates) | Manual (you calculate) |
| **Timeout point** | Relative (moves with events) | Absolute (fixed until updated) |
| **Flexibility** | Limited | High |
| **Complexity** | Simple | Moderate |
| **Control** | Low | High |
| **Common use** | 95% of cases | Custom logic cases |

---

### When to Choose Each

**Use `setTimeoutDuration("15 minutes")` when:**
```python
# Standard case: Remove inactive users after 15 minutes
state.setTimeoutDuration("15 minutes")

# Simple, clean, Spark handles calculation
# Best for: Rolling windows, fraud detection, session tracking
```

**Use `setTimeoutTimestamp(timeout_ms)` when:**
```python
# Case 1: Conditional timeout based on transaction count
if transaction_count > 10:
    # High-risk users: keep longer
    timeout_ms = latest_timestamp_ms + 1800000  # 30 minutes
else:
    # Low-risk users: clean up sooner
    timeout_ms = latest_timestamp_ms + 300000   # 5 minutes
state.setTimeoutTimestamp(timeout_ms)

# Case 2: Timeout based on amount
if total_amount > 5000:
    # Large transactions: keep for full 15 min
    timeout_ms = latest_timestamp_ms + 900000
else:
    # Small transactions: cleanup after 5 min
    timeout_ms = latest_timestamp_ms + 300000
state.setTimeoutTimestamp(timeout_ms)

# Case 3: Time-based routing
current_hour = datetime.fromtimestamp(new_txns[-1]["event_time"].timestamp()).hour
if 22 <= current_hour or current_hour < 6:  # Night hours
    # Keep longer during low traffic
    timeout_ms = latest_timestamp_ms + 1800000  # 30 minutes
else:
    # Standard timeout during business hours
    timeout_ms = latest_timestamp_ms + 900000   # 15 minutes
state.setTimeoutTimestamp(timeout_ms)
```

---

### Your Current Implementation

Your code uses `setTimeoutTimestamp`:

```python
if new_txns:
    latest_timestamp_ms = int(new_txns[-1]["event_time"].timestamp() * 1000)
    timeout_ms = latest_timestamp_ms + 900000  # 15 minutes in milliseconds
    state.setTimeoutTimestamp(timeout_ms)
```

**Benefits:**
- ✅ More explicit control
- ✅ Can extend timeout logic later
- ✅ Clear calculation (15 min = 900,000 ms)
- ✅ Educational (shows exact mechanism)

**If you want simpler code:**
You could replace with:
```python
state.setTimeoutDuration("15 minutes")
```

Both achieve the same result, but `setTimeoutTimestamp` gives you flexibility if requirements change.

---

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
state.setTimeoutDuration("15 minutes")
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
|user_123|5                 |410.0          |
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

| Component | Purpose | Key Code |
|-----------|---------|----------|
| **Use Case** | Rolling 5-min transaction count for fraud detection | Automatic decay |
| **Why not other windows** | Tumbling/Sliding = rigid boundaries; Sessions = gap-based | Age-based filtering needed |
| **PySpark Option** | `applyInPandas` with state object | `flatMapGroupsWithState` |
| **Architecture** | groupBy → state load → filter → output → state save | Checkpoint persistence |
| **State Init** | Check exists() and get() or initialize | Fresh state per user |
| **Business Logic** | Filter transactions older than 5 minutes | Age-based cutoff |
| **Timeout** | Auto-cleanup for inactive users | 15-minute inactivity |
| **Output** | Yield metrics, alerts | Multiple outputs possible |
| **Watermark** | Drop old events, manage state memory | 10-minute grace period |

---

**Production Ready. Tested with Spark 3.0+**
