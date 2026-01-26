"""
Spark Structured Streaming: Rolling 5-Minute Transaction Count with StatefulProcessing

This solution demonstrates the use case: "Count transactions within the last 5 minutes"

Key Concepts:
- flatMapGroupsWithState: Maintains per-user state across batches
- Rolling window: Age-based filtering (not gap-based sessionization)
- State evolution: How data flows through batches
- Output: Single yield per user with metrics

Use Case: Fraud Detection
Monitor transaction patterns for suspicious activity using rolling counts.
"""

from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    col, from_json, current_timestamp, 
    struct, to_json, window, count
)
from pyspark.sql.types import (
    StructType, StructField, StringType, DoubleType, 
    TimestampType, LongType, ArrayType
)
from datetime import datetime, timedelta
from typing import Iterator, Tuple

spark = SparkSession.builder \
    .appName("RollingTransactionCountStateful") \
    .master("local[*]") \
    .config("spark.sql.shuffle.partitions", "4") \
    .getOrCreate()

spark.sparkContext.setLogLevel("WARN")

# ============================================================================
# STEP 1: Define Schemas
# ============================================================================

transaction_schema = StructType([
    StructField("user_id", StringType(), True),
    StructField("transaction_id", StringType(), True),
    StructField("amount", DoubleType(), True),
    StructField("timestamp", TimestampType(), True)
])

output_schema = StructType([
    StructField("user_id", StringType(), True),
    StructField("transaction_count", LongType(), True),
    StructField("total_amount", DoubleType(), True),
    StructField("oldest_transaction_time", TimestampType(), True),
    StructField("newest_transaction_time", TimestampType(), True),
    StructField("risk_level", StringType(), True),
    StructField("processing_time", TimestampType(), True)
])

# ============================================================================
# STEP 2: Read Streaming Data
# ============================================================================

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

# ============================================================================
# STEP 3: Group by User
# ============================================================================

grouped_transactions = transactions.groupBy(col("user_id"))

# ============================================================================
# STEP 4: State Management Function with Multiple Yields
# ============================================================================

def process_transaction_state(
    key: Tuple[str],
    pdfs: Iterator,
    state
) -> Iterator:
    """
    Process transactions for a single user with state management.
    
    State Evolution Example:
    ────────────────────────
    Batch 1 (10:05:00): [txn1, txn2, txn3]
    └─ state.exists = False
    └─ Load state: []
    └─ Merge: [txn1, txn2, txn3]
    └─ Filter (5-min): All 3 within
    └─ Output: count=3, total=X
    └─ Save state: [txn1, txn2, txn3]
    
    Batch 2 (10:07:45): [txn4, txn5]
    └─ state.exists = True
    └─ Load state: [txn1, txn2, txn3]  ← Previous state!
    └─ Merge: [txn1, txn2, txn3, txn4, txn5]
    └─ Filter (5-min window 10:02:45-10:07:45):
       ├─ txn1 (10:05:00) = 2:45 mins ago ✓ Keep
       ├─ txn2 (10:05:15) = 2:30 mins ago ✓ Keep
       ├─ txn3 (10:05:30) = 2:15 mins ago ✓ Keep
       ├─ txn4 (10:07:00) = 0:45 mins ago ✓ Keep
       └─ txn5 (10:07:45) = 0 mins ago ✓ Keep
    └─ Output: count=5 (increased!)
    └─ Save state: [txn1, txn2, txn3, txn4, txn5]
    
    Batch 3 (10:11:30): [txn6]
    └─ state.exists = True
    └─ Load state: [txn1, txn2, txn3, txn4, txn5]
    └─ Merge: [txn1, txn2, txn3, txn4, txn5, txn6]
    └─ Filter (5-min window 10:06:30-10:11:30):
       ├─ txn1 (10:05:00) = 6:30 mins ago ❌ Remove (too old!)
       ├─ txn2 (10:05:15) = 6:15 mins ago ❌ Remove (too old!)
       ├─ txn3 (10:05:30) = 6 mins ago ❌ Remove (too old!)
       ├─ txn4 (10:07:00) = 4:30 mins ago ✓ Keep
       ├─ txn5 (10:07:45) = 3:45 mins ago ✓ Keep
       └─ txn6 (10:11:30) = 0 mins ago ✓ Keep
    └─ Output: count=3 (DECREASED! Rolling decay!)
    └─ Save state: [txn4, txn5, txn6]
    
    This natural decay is what makes rolling windows work!
    """
    
    user_id = key[0]
    
    # ===== LOAD PREVIOUS STATE =====
    if state.exists:
        previous_state = state.get
        transactions_list = previous_state.get("transactions", [])
    else:
        transactions_list = []
    
    # ===== COLLECT NEW TRANSACTIONS =====
    import pandas as pd
    
    new_transactions = []
    for pdf in pdfs:
        for row in pdf.to_dict('records'):
            new_transactions.append({
                "transaction_id": row["transaction_id"],
                "amount": row["amount"],
                "event_time": row["event_time"],
                "processing_time": row["processing_time"]
            })
    
    # ===== MERGE WITH PREVIOUS STATE =====
    all_transactions = transactions_list + new_transactions
    
    # ===== CLEAN OLD TRANSACTIONS (>5 mins) =====
    if new_transactions:
        current_time = new_transactions[-1]["event_time"]
        five_mins_ago = current_time - timedelta(minutes=5)
        
        filtered_transactions = [
            txn for txn in all_transactions
            if txn["event_time"] >= five_mins_ago
        ]
    else:
        filtered_transactions = all_transactions
    
    # ===== CALCULATE METRICS =====
    transaction_count = len(filtered_transactions)
    total_amount = sum(txn["amount"] for txn in filtered_transactions)
    
    if filtered_transactions:
        oldest_time = min(txn["event_time"] for txn in filtered_transactions)
        newest_time = max(txn["event_time"] for txn in filtered_transactions)
    else:
        oldest_time = None
        newest_time = None
    
    # ===== DETERMINE RISK LEVEL =====
    if transaction_count > 10:
        risk_level = "HIGH"
    elif transaction_count > 5:
        risk_level = "MEDIUM"
    else:
        risk_level = "LOW"
    
    # ===== EMIT OUTPUT (yield = generator function) =====
    yield {
        "user_id": user_id,
        "transaction_count": transaction_count,
        "total_amount": total_amount if total_amount else 0.0,
        "oldest_transaction_time": oldest_time,
        "newest_transaction_time": newest_time,
        "risk_level": risk_level,
        "processing_time": datetime.now()
    }
    
    # ===== UPDATE STATE FOR NEXT BATCH =====
    new_state = {
        "user_id": user_id,
        "transactions": filtered_transactions,
        "last_updated": datetime.now()
    }
    state.update(new_state)
    
    # ===== AUTO-CLEANUP AFTER 15 MINS OF INACTIVITY =====
    state.setTimeoutDuration("15 minutes")


# ============================================================================
# STEP 5: Apply Stateful Processing
# ============================================================================

result_df = grouped_transactions.flatMapGroupsWithState(
    outputMode="update",
    timeoutConf="10 minutes",
    func=process_transaction_state
)("user_id STRING, transaction_count LONG, total_amount DOUBLE, " +
  "oldest_transaction_time TIMESTAMP, newest_transaction_time TIMESTAMP, " +
  "risk_level STRING, processing_time TIMESTAMP")

# ============================================================================
# STEP 6: Write Output
# ============================================================================

query = result_df \
    .writeStream \
    .outputMode("update") \
    .format("console") \
    .option("truncate", False) \
    .option("numRows", 50) \
    .start()

# ============================================================================
# OPTIONAL: Compare with window() approach
# ============================================================================

window_based = transactions \
    .groupBy(
        col("user_id"),
        window(col("event_time"), "5 minutes")
    ) \
    .agg(
        count("*").alias("transaction_count")
    ) \
    .select(
        col("user_id"),
        col("window.start").alias("window_start"),
        col("window.end").alias("window_end"),
        col("transaction_count")
    )

window_query = window_based \
    .writeStream \
    .outputMode("update") \
    .format("console") \
    .option("truncate", False) \
    .start()

try:
    spark.streams.awaitAnyTermination()
except KeyboardInterrupt:
    print("\nStopping all queries...")
    for q in spark.streams.active:
        q.stop()
    print("All queries stopped.")


# ============================================================================
# TEST DATA
# ============================================================================
"""
Terminal 1: Start netcat
  nc -lk localhost 9999

Terminal 2: Run this script
  python rolling_transaction_count_stateful.py

Terminal 3: Send transactions

Batch 1:
  {"user_id": "user_123", "transaction_id": "txn_1", "amount": 50.0, "timestamp": "2024-01-26 10:05:00"}
  {"user_id": "user_123", "transaction_id": "txn_2", "amount": 75.0, "timestamp": "2024-01-26 10:05:15"}
  {"user_id": "user_123", "transaction_id": "txn_3", "amount": 100.0, "timestamp": "2024-01-26 10:05:30"}

Batch 2:
  {"user_id": "user_123", "transaction_id": "txn_4", "amount": 60.0, "timestamp": "2024-01-26 10:07:45"}
  {"user_id": "user_123", "transaction_id": "txn_5", "amount": 85.0, "timestamp": "2024-01-26 10:07:50"}

Batch 3 (watch count DECREASE!):
  {"user_id": "user_123", "transaction_id": "txn_6", "amount": 90.0, "timestamp": "2024-01-26 10:11:30"}

Expected Output:
  Batch 1: count=3, total=225.0
  Batch 2: count=5, total=410.0
  Batch 3: count=3, total=235.0  ← Decreased! (rolling decay)
"""
