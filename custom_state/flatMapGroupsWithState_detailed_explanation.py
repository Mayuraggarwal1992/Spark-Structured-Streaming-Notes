"""
DETAILED EXPLANATION: flatMapGroupsWithState with Real Example

This file answers:
1. What functions are available with state object
2. Why we need groupBy
3. Why we use yield
4. How to actually use flatMapGroupsWithState
5. Step-by-step example with 10 records for 3 users
"""

# ============================================================================
# PART 1: STATE OBJECT FUNCTIONS & METHODS
# ============================================================================
"""
The 'state' parameter in flatMapGroupsWithState has these methods:

1. state.exists
   ├─ Type: Boolean
   ├─ Purpose: Check if state already exists for this group
   ├─ Example:
   │  if state.exists:
   │      print("User has been seen before")
   │  else:
   │      print("First time seeing this user")

2. state.get
   ├─ Type: Returns the stored state object
   ├─ Purpose: Retrieve previous state
   ├─ Example:
   │  previous_state = state.get
   │  count = previous_state["count"]

3. state.update(new_state)
   ├─ Type: Method to store new state
   ├─ Purpose: Update state for next micro-batch
   ├─ Example:
   │  state.update({
   │      "transactions": filtered_txns,
   │      "total_count": len(filtered_txns)
   │  })

4. state.remove()
   ├─ Type: Method to delete state
   ├─ Purpose: Clean up when user becomes inactive
   ├─ Example:
   │  if no_activity_for_15_mins:
   │      state.remove()  # Free up memory

5. state.setTimeoutDuration(duration)
   ├─ Type: Method to set auto-cleanup
   ├─ Purpose: Auto-delete state if no activity
   ├─ Example:
   │  state.setTimeoutDuration("15 minutes")
   │  # State auto-deletes if user quiet for 15 mins

6. state.hasTimedOut()
   ├─ Type: Boolean
   ├─ Purpose: Check if timeout has occurred
   ├─ Example:
   │  if state.hasTimedOut():
   │      state.remove()
"""

# ============================================================================
# PART 2: WHY WE DO groupBy IN STEP 4
# ============================================================================
"""
groupBy(col("user_id")) is MANDATORY because:

1. PARTITIONING:
   - It tells Spark to group all transactions by user_id
   - All transactions for user_123 go to same executor
   - All transactions for user_456 go to same executor
   
2. STATE ISOLATION:
   - Each user gets their OWN state object
   - User 123's state is completely separate from user 456's state
   - This is how we maintain per-user transaction history

3. FUNCTION INVOCATION:
   - flatMapGroupsWithState calls your function ONCE PER GROUP
   - So for 3 users, your function is called 3 times per batch
   - Each call has: key=(user_id,), pdfs=(transactions for that user)

Example with 3 users:
   Input: user_123, user_456, user_789 all have new transactions
   
   Spark executes:
   ├─ Call 1: process_transaction_state(
   │     key=("user_123",),
   │     pdfs=[DataFrame with 3 user_123 txns],
   │     state=state_for_user_123
   │  )
   ├─ Call 2: process_transaction_state(
   │     key=("user_456",),
   │     pdfs=[DataFrame with 2 user_456 txns],
   │     state=state_for_user_456
   │  )
   └─ Call 3: process_transaction_state(
         key=("user_789",),
         pdfs=[DataFrame with 1 user_789 txns],
         state=state_for_user_789
      )
   
   Without groupBy: All transactions mixed together, state management impossible!
"""

# ============================================================================
# PART 3: WHY WE USE yield (NOT return)
# ============================================================================
"""
yield is used instead of return because:

1. MULTIPLE OUTPUTS:
   - Your function might emit MULTIPLE output rows
   - yield allows you to emit 0, 1, or many rows
   - return would only let you return one value

2. LAZY EVALUATION:
   - yield doesn't execute immediately
   - Spark collects all yielded values efficiently
   - Memory efficient for large outputs

Example:

   # Using yield (CORRECT):
   def process_transaction_state(key, pdfs, state):
       for i in range(5):
           yield {"user_id": key[0], "batch": i}
       # Produces 5 output rows

   # Using return (WRONG):
   def process_transaction_state(key, pdfs, state):
       return {"user_id": key[0]}  # Only 1 output row possible!

3. GENERATOR FUNCTION:
   - yield makes your function a "generator"
   - Spark consumes outputs one at a time
   - Efficient for streaming scenarios

   Without yield:
   ├─ Must collect all outputs in list first
   └─ Return [row1, row2, row3]
   
   With yield:
   ├─ Emit row1 → Spark processes
   ├─ Emit row2 → Spark processes
   └─ Emit row3 → Spark processes
"""

# ============================================================================
# PART 4: MISSING CODE - ACTUAL flatMapGroupsWithState USAGE
# ============================================================================
"""
The previous code used applyInPandas (workaround).
Here's the PROPER way to use flatMapGroupsWithState:
"""

from pyspark.sql import SparkSession
from pyspark.sql.functions import col, from_json, current_timestamp
from pyspark.sql.types import StructType, StructField, StringType, DoubleType, TimestampType, LongType
from datetime import datetime, timedelta
from typing import Iterator, Tuple

spark = SparkSession.builder \
    .appName("FlatMapGroupsWithStateful") \
    .master("local[*]") \
    .getOrCreate()

transaction_schema = StructType([
    StructField("user_id", StringType(), True),
    StructField("transaction_id", StringType(), True),
    StructField("amount", DoubleType(), True),
    StructField("timestamp", TimestampType(), True)
])

# Read streaming data
raw_transactions = spark.readStream \
    .format("socket") \
    .option("host", "localhost") \
    .option("port", 9999) \
    .load()

transactions = raw_transactions.select(
    from_json(col("value"), transaction_schema).alias("data"),
    current_timestamp().alias("processing_time")
).select(
    col("data.user_id"),
    col("data.transaction_id"),
    col("data.amount"),
    col("data.timestamp").alias("event_time"),
    col("processing_time")
).withWatermark("event_time", "10 minutes")

# ========================= STEP 4: GROUP BY USER =========================
grouped = transactions.groupBy(col("user_id"))

# =================== STEP 5: DEFINE STATE FUNCTION ======================
def process_transaction_state(
    key: Tuple[str],
    pdfs: Iterator,
    state
) -> Iterator:
    """
    Args:
        key: Tuple like ("user_123",)
        pdfs: Iterator of pandas DataFrames with new transactions
        state: GroupedAggregateState object
    
    Yields:
        Dict rows with aggregated results
    """
    import pandas as pd
    
    user_id = key[0]
    
    # ===== LOAD PREVIOUS STATE =====
    if state.exists:
        old_state = state.get
        transactions_list = old_state["transactions"]  # List of dicts
    else:
        transactions_list = []
    
    # ===== COLLECT NEW TRANSACTIONS FROM BATCH =====
    new_transactions = []
    for pdf in pdfs:  # Iterate over pandas DataFrames
        for row in pdf.to_dict('records'):
            new_transactions.append({
                "transaction_id": row["transaction_id"],
                "amount": row["amount"],
                "event_time": row["event_time"]
            })
    
    # ===== MERGE OLD + NEW =====
    all_transactions = transactions_list + new_transactions
    
    # ===== FILTER OLD TRANSACTIONS (>5 mins) =====
    if new_transactions:
        current_time = new_transactions[-1]["event_time"]
        five_mins_ago = current_time - timedelta(minutes=5)
        filtered = [t for t in all_transactions if t["event_time"] >= five_mins_ago]
    else:
        filtered = all_transactions
    
    # ===== CALCULATE METRICS =====
    count = len(filtered)
    total = sum(t["amount"] for t in filtered)
    oldest = min(t["event_time"] for t in filtered) if filtered else None
    newest = max(t["event_time"] for t in filtered) if filtered else None
    
    # ===== EMIT OUTPUT (using yield!) =====
    yield {
        "user_id": user_id,
        "transaction_count": count,
        "total_amount": total,
        "oldest_transaction_time": oldest,
        "newest_transaction_time": newest,
        "processing_time": datetime.now()
    }
    
    # ===== UPDATE STATE FOR NEXT BATCH =====
    state.update({"transactions": filtered})
    
    # ===== OPTIONAL: AUTO-CLEANUP AFTER 15 MINS OF INACTIVITY =====
    state.setTimeoutDuration("15 minutes")


# ================= STEP 6: APPLY flatMapGroupsWithState =================
"""
This is the KEY LINE that was missing!
"""

output_schema = """
    user_id STRING,
    transaction_count LONG,
    total_amount DOUBLE,
    oldest_transaction_time TIMESTAMP,
    newest_transaction_time TIMESTAMP,
    processing_time TIMESTAMP
"""

result_df = grouped.flatMapGroupsWithState(
    outputMode="update",
    timeoutConf="10 minutes",
    func=process_transaction_state
)(output_schema)

# ================= STEP 7: WRITE TO CONSOLE =================
query = result_df \
    .writeStream \
    .outputMode("update") \
    .format("console") \
    .option("truncate", False) \
    .start()

query.awaitTermination()


# ============================================================================
# PART 5: DETAILED EXAMPLE - 10 RECORDS, 3 USERS
# ============================================================================
"""
Let's trace through exactly what happens:

INITIAL DATA (10 records for 3 users):
━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━

Batch 1 (t=10:05:00 to 10:05:30):
┌────┬──────────┬───────────────┬────────┬───────────────┐
│ ID │ User     │ TXN ID        │ Amount │ Time          │
├────┼──────────┼───────────────┼────────┼───────────────┤
│ 1  │ user_123 │ txn_101       │ 50.0   │ 10:05:00      │
│ 2  │ user_456 │ txn_201       │ 75.0   │ 10:05:05      │
│ 3  │ user_789 │ txn_301       │ 100.0  │ 10:05:10      │
│ 4  │ user_123 │ txn_102       │ 60.0   │ 10:05:15      │
│ 5  │ user_456 │ txn_202       │ 80.0   │ 10:05:20      │
└────┴──────────┴───────────────┴────────┴───────────────┘

PROCESSING IN BATCH 1:
━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━

Spark executes your function 3 times (once per user):

CALL 1: process_transaction_state for USER_123
├─ key = ("user_123",)
├─ pdfs = DataFrame with rows [1, 4]
│  ├─ Row 1: txn_101, 50.0, 10:05:00
│  └─ Row 4: txn_102, 60.0, 10:05:15
│
├─ state.exists = False  (first time)
├─ Load state: transactions_list = []
│
├─ Collect new: new_transactions = [
│    {txn_101, 50.0, 10:05:00},
│    {txn_102, 60.0, 10:05:15}
│  ]
│
├─ Merge: all_transactions = [] + new = 2 txns
│
├─ Filter (5-min window from 10:05:15): Both within!
│  ├─ 10:05:00 → 10:05:15 = 15 secs ago ✓
│  └─ 10:05:15 → 10:05:15 = 0 secs ago ✓
│
├─ Metrics:
│  ├─ count = 2
│  ├─ total = 110.0
│  ├─ oldest = 10:05:00
│  └─ newest = 10:05:15
│
├─ EMIT (yield):
│  {
│    "user_id": "user_123",
│    "transaction_count": 2,
│    "total_amount": 110.0,
│    "oldest_transaction_time": 10:05:00,
│    "newest_transaction_time": 10:05:15,
│    "processing_time": 10:05:30
│  }
│
└─ UPDATE STATE:
   state.update({
       "transactions": [
           {txn_101, 50.0, 10:05:00},
           {txn_102, 60.0, 10:05:15}
       ]
   })

CALL 2: process_transaction_state for USER_456
├─ key = ("user_456",)
├─ pdfs = DataFrame with rows [2, 5]
│  ├─ Row 2: txn_201, 75.0, 10:05:05
│  └─ Row 5: txn_202, 80.0, 10:05:20
│
├─ state.exists = False (first time)
├─ Load state: transactions_list = []
│
├─ Collect new: new_transactions = [
│    {txn_201, 75.0, 10:05:05},
│    {txn_202, 80.0, 10:05:20}
│  ]
│
├─ Merge: all_transactions = 2 txns
├─ Filter: Both within 5-min window
│
├─ Metrics:
│  ├─ count = 2
│  ├─ total = 155.0
│  ├─ oldest = 10:05:05
│  └─ newest = 10:05:20
│
├─ EMIT:
│  {
│    "user_id": "user_456",
│    "transaction_count": 2,
│    "total_amount": 155.0,
│    "oldest_transaction_time": 10:05:05,
│    "newest_transaction_time": 10:05:20,
│    "processing_time": 10:05:30
│  }
│
└─ UPDATE STATE: 2 txns stored

CALL 3: process_transaction_state for USER_789
├─ key = ("user_789",)
├─ pdfs = DataFrame with row [3]
│  └─ Row 3: txn_301, 100.0, 10:05:10
│
├─ state.exists = False
├─ Collect new: 1 txn
├─ Merge: 1 txn
├─ Filter: 1 txn (within window)
│
├─ Metrics:
│  ├─ count = 1
│  ├─ total = 100.0
│
├─ EMIT:
│  {
│    "user_id": "user_789",
│    "transaction_count": 1,
│    "total_amount": 100.0,
│    ...
│  }
│
└─ UPDATE STATE: 1 txn stored

CONSOLE OUTPUT AFTER BATCH 1:
┌──────────┬──────────────────┬─────────────┐
│ user_id  │ transaction_count │ total_amount│
├──────────┼──────────────────┼─────────────┤
│ user_123 │ 2                │ 110.0       │
│ user_456 │ 2                │ 155.0       │
│ user_789 │ 1                │ 100.0       │
└──────────┴──────────────────┴─────────────┘

━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━

Batch 2 (t=10:05:30 to 10:06:00):
NEW INCOMING RECORDS (5 more):
┌────┬──────────┬───────────────┬────────┬───────────────┐
│ ID │ User     │ TXN ID        │ Amount │ Time          │
├────┼──────────┼───────────────┼────────┼───────────────┤
│ 6  │ user_123 │ txn_103       │ 70.0   │ 10:05:45      │
│ 7  │ user_456 │ txn_203       │ 90.0   │ 10:05:50      │
│ 8  │ user_123 │ txn_104       │ 55.0   │ 10:05:55      │
│ 9  │ user_789 │ txn_302       │ 120.0  │ 10:06:00      │
│ 10 │ user_456 │ txn_204       │ 65.0   │ 10:06:05      │
└────┴──────────┴───────────────┴────────┴───────────────┘

PROCESSING IN BATCH 2:
━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━

CALL 1: USER_123
├─ key = ("user_123",)
├─ pdfs = Rows [6, 8]  (new transactions in this batch)
│  ├─ txn_103, 70.0, 10:05:45
│  └─ txn_104, 55.0, 10:05:55
│
├─ state.exists = True  (we have state from Batch 1!)
├─ Load state: 2 txns from before
│  ├─ {txn_101, 50.0, 10:05:00}
│  └─ {txn_102, 60.0, 10:05:15}
│
├─ Merge old + new:
│  ├─ txn_101, 50.0, 10:05:00  ← Old
│  ├─ txn_102, 60.0, 10:05:15  ← Old
│  ├─ txn_103, 70.0, 10:05:45  ← NEW
│  └─ txn_104, 55.0, 10:05:55  ← NEW
│
├─ Current time = 10:05:55 (latest event)
├─ Filter (5-min window: 10:00:55 - 10:05:55):
│  ├─ txn_101 (10:05:00) = 55 secs old ✓ KEEP
│  ├─ txn_102 (10:05:15) = 40 secs old ✓ KEEP
│  ├─ txn_103 (10:05:45) = 10 secs old ✓ KEEP
│  └─ txn_104 (10:05:55) = 0 secs old ✓ KEEP
│
├─ Metrics:
│  ├─ count = 4 (INCREASED!)
│  ├─ total = 235.0
│
├─ EMIT:
│  {
│    "user_id": "user_123",
│    "transaction_count": 4,  ← Changed from 2!
│    "total_amount": 235.0,    ← Changed!
│    ...
│  }
│
└─ UPDATE STATE: All 4 txns saved

CALL 2: USER_456
├─ state.exists = True
├─ Load state: 2 txns from Batch 1
├─ New txns: txn_203, txn_204 (rows 7, 10)
├─ Merge: 4 txns total
├─ Filter (5-min window from 10:06:05): All 4 within
│
├─ Metrics:
│  ├─ count = 4
│  ├─ total = 310.0
│
├─ EMIT:
│  {
│    "user_id": "user_456",
│    "transaction_count": 4,
│    "total_amount": 310.0,
│    ...
│  }
│
└─ UPDATE STATE: 4 txns saved

CALL 3: USER_789
├─ state.exists = True
├─ Load state: 1 txn (txn_301, 100.0, 10:05:10)
├─ New txns: txn_302 (row 9)
├─ Merge: 2 txns
├─ Filter (5-min window from 10:06:00): Both within
│
├─ Metrics:
│  ├─ count = 2
│  ├─ total = 220.0
│
├─ EMIT:
│  {
│    "user_id": "user_789",
│    "transaction_count": 2,
│    "total_amount": 220.0,
│    ...
│  }
│
└─ UPDATE STATE: 2 txns saved

CONSOLE OUTPUT AFTER BATCH 2:
┌──────────┬──────────────────┬─────────────┐
│ user_id  │ transaction_count │ total_amount│
├──────────┼──────────────────┼─────────────┤
│ user_123 │ 4                │ 235.0       │ ← Increased!
│ user_456 │ 4                │ 310.0       │ ← Increased!
│ user_789 │ 2                │ 220.0       │ ← Increased!
└──────────┴──────────────────┴─────────────┘

━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━

Batch 3 (t=10:11:00):
NEW RECORD - SHOWS COUNT DECAYING:
┌────┬──────────┬───────────────┬────────┬───────────────┐
│ ID │ User     │ TXN ID        │ Amount │ Time          │
├────┼──────────┼───────────────┼────────┼───────────────┤
│ 11 │ user_123 │ txn_105       │ 45.0   │ 10:11:00      │
└────┴──────────┴───────────────┴────────┴───────────────┘

CALL 1: USER_123
├─ state.exists = True
├─ Load state: 4 txns
│  ├─ {txn_101, 50.0, 10:05:00}
│  ├─ {txn_102, 60.0, 10:05:15}
│  ├─ {txn_103, 70.0, 10:05:45}
│  └─ {txn_104, 55.0, 10:05:55}
│
├─ New txn: txn_105, 45.0, 10:11:00
├─ Merge: 5 txns
│
├─ Current time = 10:11:00
├─ Filter (5-min window: 10:06:00 - 10:11:00):
│  ├─ txn_101 (10:05:00) = 6 mins old ❌ TOO OLD! REMOVE
│  ├─ txn_102 (10:05:15) = 5:45 mins old ❌ TOO OLD! REMOVE
│  ├─ txn_103 (10:05:45) = 5:15 mins old ✓ KEEP (just barely)
│  ├─ txn_104 (10:05:55) = 5:05 mins old ✓ KEEP (just barely)
│  └─ txn_105 (10:11:00) = 0 secs old ✓ KEEP
│
├─ Metrics:
│  ├─ count = 3 (DECREASED from 4!)  ← This is the rolling decay!
│  ├─ total = 180.0
│
├─ EMIT:
│  {
│    "user_id": "user_123",
│    "transaction_count": 3,  ← Went DOWN!
│    "total_amount": 180.0,
│    ...
│  }
│
└─ UPDATE STATE: Only 3 txns (old ones removed)
   [txn_103, txn_104, txn_105]

CONSOLE OUTPUT AFTER BATCH 3:
┌──────────┬──────────────────┬─────────────┐
│ user_id  │ transaction_count │ total_amount│
├──────────┼──────────────────┼─────────────┤
│ user_123 │ 3                │ 180.0       │ ← DECREASED! (rolling window)
└──────────┴──────────────────┴─────────────┘

^ THIS is what makes rolling window work!
  Count naturally decreases as old transactions age out.
"""

# ============================================================================
# SUMMARY TABLE
# ============================================================================
"""
                           BATCH 1         BATCH 2         BATCH 3
User        count total   count total     count total
────────────────────────────────────────────────────────────────
user_123      2   110.0  →  4  235.0  →   3  180.0  (decay!)
user_456      2   155.0  →  4  310.0  →   (no new data)
user_789      1   100.0  →  2  220.0  →   (no new data)

Key observations:
1. Count INCREASES when new transactions arrive
2. Count DECREASES when old transactions age out (>5 mins)
3. Each user maintains independent state
4. No explicit cleanup needed - age-based filtering handles it
"""
