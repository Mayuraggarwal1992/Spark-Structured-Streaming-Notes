# Custom state in PySpark Structured Streaming

[Open the executed Databricks notebook](custom_state/rolling_payments_processed.ipynb) · [Download the notebook](https://raw.githubusercontent.com/Mayuraggarwal1992/Spark-Structured-Streaming-Notes/main/custom_state/rolling_payments_processed.ipynb)

For a payment velocity check, I wanted to answer one question each time a customer's transactions arrived. **How many payments did they make in the five minutes up to and including their latest purchase, and how much did they spend?**

I used `applyInPandasWithState` to keep recent payments for each customer. After each input step I read the checkpoint and compared it with the summaries written to Delta. The notebook includes the code, the input rows and the results from a Databricks Free Edition run.

## What changed between batches?

Start with customer A. Each step adds payments to the same stream. All times are UTC.

| Step | New payments | Payments saved for A | Count | Total | A's timeout |
|---|---|---|---:|---:|---|
| 1 | T1, T2, T3 | T1, T2, T3 | 3 | $225 | 10:10:30 |
| 2 | T4, T5 | T1 through T5 | 5 | $370 | 10:12:50 |
| 3 | T6 at 10:11:30 | T4, T5, T6 | 3 | $235 | 10:16:30 |
| 4 | Three late payments, including one for X | T4, T5, T8, T6 | 4 | $255 | 10:16:30 |

In step 3, A spends another $90 and the total **drops**. Counting back from 10:11:30 gives a cutoff of 10:06:30. The first three payments have aged out, taking $225 off the previous total. If all we had saved was the count and total, we wouldn't know how much to subtract.

## Why not use a window?

On a landed table, an analytical window with `partitionBy` and `rangeBetween` is a good fit for a result per payment. Spark [doesn't support that frame directly on a streaming DataFrame](https://spark.apache.org/docs/latest/sql-error-conditions.html#non_time_window_not_supported_in_streaming). Running it inside `foreachBatch` would give us only T6 in step 3 unless we also read previous payments.

| Option | When it fits | What happens here |
|---|---|---|
| Tumbling, five minutes | A report per clock block | At 10:11:30 the block starting at 10:10 contains only T6. T4 and T5 are across the boundary. The block gives **1**, we need **3**. |
| Sliding, every 30 seconds | A dashboard refreshed on a schedule | T5 arrives at 10:07:50. The snapshot ending at 10:07:30 has **3**. The one ending at 10:08 has **5** here, but it would also include a purchase at 10:07:55. That later purchase shouldn't change the answer at T5. |
| Session, five-minute gap | A total for one shopping visit | The longest pause is 3 minutes 40 seconds. All **6** belong to one visit, even though only **3** are recent at T6. |

## Why do all five payments show the same deadline?

In step 2, Spark passes the Python function A's key, an iterator containing T4 and T5, and the state saved from step 1. The function combines the incoming payments with T1 through T3, finds the latest event time and saves the filtered list.

The [checkpoint](https://docs.databricks.com/aws/en/structured-streaming/read-state) has one entry for A in partition 106. The notebook expands the list into five rows for display. They all show 10:12:50 because the deadline belongs to A. T1 at 10:05:00 still ages out after 10:10:00. T5 at 10:07:50 keeps the entry useful until 10:12:50.

That's why three payments disappear in step 3 while Spark reports `removed 0`. We shortened the list. The key survived.

## Can a late payment change the count without moving the deadline?

Yes. In step 4, A's latest payment is still 10:11:30. The previous watermark is 10:01:30 and A's five-minute cutoff is 10:06:30.

| Incoming payment | What happens |
|---|---|
| X at 09:40 | Older than the watermark. Spark filters it before the callback. |
| A's T7 at 10:04 | Reaches Python but falls outside A's five-minute interval. |
| A's T8 at 10:09 | Adds $20 without changing A's latest event or deadline. |

The saved progress lines in steps 4 and 5 say `watermark None`. The surrounding progress lines give the watermark context. The checkpoint shows which payments survived.

## If the deadline keeps moving, when does A disappear?

A stops shopping. The deadline stays at **10:16:30**, five minutes after A's latest payment. B can still advance the stream's watermark. In step 6 B buys something at 10:27:30. Subtract the ten-minute watermark delay and the new target is 10:17:30.

| Spark batch in this run | Watermark used | A's deadline | What the progress log shows |
|---|---|---|---|
| 9 | 10:15:30 | 10:16:30 | 2 keys, 0 removed |
| 10 | 10:17:30 | 10:16:30 | 1 key, 1 removed |

Spark can invoke the timeout callback once the effective watermark **passes** 10:16:30. Equality isn't enough. The callback receives empty input and runs:

```python
if state.hasTimedOut:
    state.remove()
    return
```

Compare the two tables in step 6. The checkpoint contains only B. The audit table still says A had four payments worth $255. Cleanup changes what Spark remembers for next time. It doesn't retract a published result or emit a zero.

**Why choose event time?** If ingestion pauses for twenty minutes, the next payment could still be just one minute later on the receipt. A processing-time timeout could discard useful history. The trade-off is that cleanup can stall when event time stops advancing. Spark documents both clocks and the strict deadline comparison in [GroupState](https://spark.apache.org/docs/latest/api/scala/org/apache/spark/sql/streaming/GroupState.html).

## Why did one trigger produce two Spark batches?

Batch 9 processes B's payment using the earlier watermark. [AvailableNow](https://spark.apache.org/docs/3.5.6/structured-streaming-programming-guide.html#triggers) runs a final batch without new input to use the advanced watermark. In this run, that extra pass is where A disappears.

## Run it yourself

1. Import the [notebook](custom_state/rolling_payments_processed.ipynb) into Databricks Free Edition on serverless compute. Use a Unity Catalog schema where you can create two Delta tables and a volume.
2. Clear the saved outputs and run setup once. Each run gets fresh names. Keep the same checkpoint for all seven steps.
3. Run each `land(...)` cell followed by its trigger before inserting more data. Compare the audit table with the state store. Batch IDs and partition numbers can vary.
4. Use the optional cleanup cell after you've finished inspecting the results.

The notebook produces one summary per active user per micro-batch. It assumes unique payments and whole-dollar amounts. The dictionary loop makes the merge easy to inspect, but a busy user's history still has to fit in memory. Late payments can revise the current summary without rewriting past decisions.
