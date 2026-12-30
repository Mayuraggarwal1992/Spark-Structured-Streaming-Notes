"""Local socket demo. The Databricks notebook uses the same state function."""

import json

import pandas as pd


def process_transaction_state(key, pdfs, state):
    """One user's new chunks and saved history, or a timeout callback."""
    if state.hasTimedOut:
        state.remove()
        return

    user_id = key[0]
    # PySpark state is a tuple matching the one-field state schema.
    previous = json.loads(state.get[0]) if state.exists else []

    # Deliberately simple teaching implementation. Consume every pandas chunk.
    new_transactions = []
    for pdf in pdfs:
        for row in pdf.to_dict("records"):
            new_transactions.append({
                "transaction_id": row["transaction_id"],
                "amount": float(row["amount"]),
                "event_ms": int(row["event_ms"]),
            })

    all_transactions = previous + new_transactions
    if not all_transactions:
        return

    # Neither chunk order nor arrival order guarantees event-time order.
    latest_ms = max(t["event_ms"] for t in all_transactions)
    five_minutes = 5 * 60 * 1000
    cutoff_ms = latest_ms - five_minutes
    recent = [t for t in all_transactions if t["event_ms"] >= cutoff_ms]

    count = len(recent)
    total = sum(t["amount"] for t in recent)
    risk = "HIGH" if count > 10 else "MEDIUM" if count > 5 else "LOW"

    # Update the history and renew this key's event-time deadline before yielding.
    state.update((json.dumps(recent),))
    state.setTimeoutTimestamp(latest_ms + five_minutes)

    yield pd.DataFrame([{
        "user_id": user_id,
        "transaction_count": count,
        "total_amount": total,
        "oldest_ms": min(t["event_ms"] for t in recent),
        "latest_ms": latest_ms,
        "risk_level": risk,
    }])


def rolling_counts(transactions):
    """Input columns: user_id, transaction_id, amount, event_time (timestamp)."""
    from pyspark.sql import functions as F
    from pyspark.sql.streaming.state import GroupStateTimeout

    valid = transactions.dropna(subset=[
        "user_id", "transaction_id", "amount", "event_time"
    ])
    # Keep the timestamp for Spark's watermark. Use epoch milliseconds inside
    # the worker so the deadline doesn't depend on the worker's time zone.
    return (
        valid.withColumn("event_ms", F.expr("unix_millis(event_time)"))
        .withWatermark("event_time", "10 minutes")
        .groupBy("user_id")
        .applyInPandasWithState(
            func=process_transaction_state,
            outputStructType=(
                "user_id string, transaction_count long, total_amount double, "
                "oldest_ms long, latest_ms long, risk_level string"
            ),
            stateStructType="transactions_json string",
            outputMode="Update",
            timeoutConf=GroupStateTimeout.EventTimeTimeout,
        )
        .selectExpr(
            "user_id", "transaction_count", "total_amount",
            "timestamp_millis(oldest_ms) AS oldest_transaction_time",
            "timestamp_millis(latest_ms) AS newest_transaction_time",
            "risk_level", "current_timestamp() AS processing_time",
        )
    )


def main():
    from pyspark.sql import SparkSession, functions as F

    spark = (SparkSession.builder.appName("RollingPayments")
             .master("local[2]").config("spark.sql.shuffle.partitions", "2")
             .getOrCreate())
    raw = spark.readStream.format("socket").option("host", "localhost").option(
        "port", 9999
    ).load()
    schema = "user_id string, transaction_id string, amount double, timestamp timestamp"
    transactions = raw.select(F.from_json("value", schema).alias("p")).selectExpr(
        "p.user_id", "p.transaction_id", "p.amount", "p.timestamp AS event_time"
    )
    query = (rolling_counts(transactions).writeStream.outputMode("update")
             .format("console").option("truncate", False).start())
    try:
        query.awaitTermination()
    finally:
        query.stop()


if __name__ == "__main__":
    main()
