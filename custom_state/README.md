# How many payments did this customer make in the last five minutes?

A bank wants to flag bursts of purchases. Six payments in a day might be routine. Six in five minutes could justify a second look. Before choosing a Spark API, ask **when does the customer need an answer?**

Here we publish one summary per active user per micro-batch, as of that user's latest payment. If two purchases arrive together, we publish one summary. A bank deciding whether to authorize each purchase would need a separate decision for each one.

[Run the Databricks notebook](rolling_payments.ipynb) · [Read the PySpark implementation](rolling_transaction_count_stateful.py)

## Why did the count go down when someone bought something?

Follow user A. A payment exactly five minutes old still counts.

| Batch | New payments | Look back to | Payments kept | Count | Total |
|---|---|---|---|---:|---:|
| 1 | T1 10:05:00 $50, T2 10:05:15 $75, T3 10:05:30 $100 | 10:00:30 | T1–T3 | 3 | $225 |
| 2 | T4 10:07:45 $60, T5 10:07:50 $85 | 10:02:50 | T1–T5 | 5 | $370 |
| 3 | T6 10:11:30 $90 | 10:06:30 | T4–T6 | 3 | $235 |

At 10:11:30 we add one payment and lose three. If we had saved only “5 payments, $370”, how would we know to subtract $225? **State is the part of the previous calculation we need for the next one.** Here it includes the time and amount of each recent payment.

## Can't we just use `partitionBy` and `rangeBetween`?

Yes, if the payments have landed in a table and a batch calculation is fast enough. For these whole-second timestamps, the natural solution is:

```python
from pyspark.sql import Window, functions as F

frame = (Window.partitionBy("user_id")
         .orderBy(F.col("event_time").cast("long"))
         .rangeBetween(-300, 0))

per_payment = landed.withColumn("count_5m", F.count("*").over(frame))
```

That gives a result per payment. Spark [doesn't support this analytical frame directly on a streaming DataFrame](https://spark.apache.org/docs/latest/sql-error-conditions.html#non_time_window_not_supported_in_streaming). Inside `foreachBatch` the same code runs, but batch 3 contains only T6. You'd get **1** unless you also retrieved T4 and T5. Reading history from Delta is a valid alternative if the extra reads and handling of retries fit your workload.

## Spark already remembers window counts. Why write a custom function?

Ask which payments each built-in window would include.

| Option | When it fits | What happens here |
|---|---|---|
| Tumbling, five minutes | A report per clock block | At 10:11:30 the block starting at 10:10 contains only T6. T4 and T5 are across the boundary. The block gives **1**, we need **3**. |
| Sliding, every 30 seconds | A dashboard refreshed on a schedule | T5 arrives at 10:07:50. The snapshot ending at 10:07:30 has **3**. The one ending at 10:08 has **5** here, but it would also include a purchase at 10:07:55. That later purchase shouldn't change the answer at T5. |
| Session, five-minute gap | A total for one shopping visit | The longest pause is 3 minutes 40 seconds. All **6** belong to one visit, even though only **3** are recent at T6. |

The endpoint we need comes from the latest payment for each user. We let Spark keep each user's history and supply the rule that decides what stays.

## What happens when batch 3 arrives?

```text
Delta input → watermark → group by user_id → process_transaction_state → Delta audit table
                                                      ↕
                                           Spark state store
                                           backed by a checkpoint
```

1. **Which user?** Spark brings A's rows together. Grouping can cost a shuffle, but `groupBy` alone creates no second history. There is one stateful operator here.
2. **What came in?** Spark passes `key=("A",)`, an iterator of pandas chunks for A and a state handle. One user can span several chunks in one call. Read every chunk.
3. **What did we remember?** Read T1–T5, append T6 and find the maximum event time across both lists. The last row can arrive out of order.
4. **What survives?** Keep payments at or after 10:06:30. Save T4–T6, renew A's deadline, then yield one pandas DataFrame with the metrics. Writing state first makes the code easy to follow. Python statement order doesn't guarantee sink delivery.

**Why Update mode?** A's summary changed. We emit that revision and leave idle users alone. The notebook appends each revision to an audit table so you can compare them. Update mode doesn't perform a database upsert. Use a keyed merge if you want one stored row per user.

**Where did `flatMapGroupsWithState` go?** In Scala and Java, `mapGroupsWithState` produces exactly one record per call. `flatMapGroupsWithState` allows zero or more. Here a payment produces one summary and a timeout produces none. PySpark's [`applyInPandasWithState`](https://spark.apache.org/docs/latest/api/python/reference/pyspark.sql/api/pyspark.sql.GroupedData.applyInPandasWithState.html) supports that pattern from Spark 3.4. Plain `applyInPandas` passes grouped data without saved history.

## Which clock decides what to drop?

At the end of batch 3, A's latest payment is at **10:11:30**. Assume that's also the latest event in the stream.

| Decision | Rule | Example |
|---|---|---|
| Can an incoming event reach the callback? | With event-time timeout, Spark filters late rows against the effective watermark. The target is the stream maximum minus 10 minutes. | Once the watermark reaches **10:01:30**, a payment at 09:40 is too late. |
| Does it count for A? | Our Python filter keeps payments within five minutes of A's latest event. | A payment at 10:04 passes the watermark but misses the **10:06:30** cutoff. A late payment at 10:09 counts. |
| When can we forget A entirely? | Set A's event-time deadline to the latest payment plus five minutes. | After the watermark passes **10:16:30**, a trigger can invoke A with empty input. The handler calls `state.remove()` and returns. |

**Why event time?** Imagine ingestion pauses for 20 minutes while the next payment is only one minute later on the receipt. A processing-time deadline could throw away history we still need. Event time follows the payments. If another user advances the stream to 10:27:30, the watermark target becomes 10:17:30 and A can expire. If the whole stream stalls, cleanup can stall too.

`timeoutConf` chooses the clock. `setTimeoutTimestamp` sets a deadline per user. The watermark already accounts for lateness, so adding ten more minutes to the deadline would keep history longer than this calculation needs. Spark checks [timeouts during triggers](https://spark.apache.org/docs/latest/api/scala/org/apache/spark/sql/streaming/GroupState.html). Cleanup doesn't publish a zero or erase previous output.

## How do I prove it?

In [the notebook](rolling_payments.ipynb), run each input cell and then its trigger. Compare the audit rows, watermark and [checkpoint state](https://docs.databricks.com/aws/en/structured-streaming/read-state). In the final step A's last summary is still visible in the audit table, but **only B remains in state**.

This is a teaching implementation. Dictionaries make the merge easy to inspect, but materializing every row and encoding JSON costs memory. For a busy key, profile it and try narrower state and vectorized pandas operations. The lab assumes unique payments, uses whole-dollar examples and revises only the latest summary. Production work would need a duplicate policy, exact currency representation and explicit rules for historical corrections.
