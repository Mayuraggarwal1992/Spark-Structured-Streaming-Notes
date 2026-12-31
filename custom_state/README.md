# How many payments did this customer make in the last five minutes?

A bank wants to flag bursts of purchases. Six payments in a day might be routine. Six in five minutes could justify a second look. Before choosing a Spark API, ask **when does the customer need an answer?**

Here we publish one summary per active user per micro-batch, as of that user's latest payment. If two purchases arrive together, we publish one summary. A bank deciding whether to authorize each purchase would need a separate decision for each one.

[See the executed notebook](rolling_payments_processed.ipynb) · [Run the lab](rolling_payments.ipynb) · [Read the PySpark implementation](rolling_transaction_count_stateful.py)

## Why did the count go down when someone bought something?

Follow user A. A payment exactly five minutes old still counts. Each step below is one manual delivery. Spark can run more than one micro-batch per step.

| Input step | New payments | Look back to | Payments kept | Count | Total |
|---|---|---|---|---:|---:|
| 1 | T1 10:05:00 $50, T2 10:05:15 $75, T3 10:05:30 $100 | 10:00:30 | T1–T3 | 3 | $225 |
| 2 | T4 10:07:45 $60, T5 10:07:50 $85 | 10:02:50 | T1–T5 | 5 | $370 |
| 3 | T6 10:11:30 $90 | 10:06:30 | T4–T6 | 3 | $235 |

At 10:11:30 we add one payment and lose three. If we had saved only “5 payments, $370”, how would we know to subtract $225? That's why we keep the time and amount of each recent payment.

## Can't we just use `partitionBy` and `rangeBetween`?

Yes, if the payments have landed in a table and a batch calculation is fast enough. For these whole-second timestamps, the natural solution is:

```python
from pyspark.sql import Window, functions as F

frame = (Window.partitionBy("user_id")
         .orderBy(F.col("event_time").cast("long"))
         .rangeBetween(-300, 0))

per_payment = landed.withColumn("count_5m", F.count("*").over(frame))
```

That gives a result per payment. Spark [doesn't support this analytical frame directly on a streaming DataFrame](https://spark.apache.org/docs/latest/sql-error-conditions.html#non_time_window_not_supported_in_streaming). Inside `foreachBatch` the same code runs, but the input at step 3 contains only T6. You'd get **1** unless you also retrieved T4 and T5. Reading history from Delta is a valid alternative if the extra reads and handling of retries fit your workload.

## Spark already remembers window counts. Why write a custom function?

Ask which payments each built-in window would include.

| Option | When it fits | What happens here |
|---|---|---|
| Tumbling, five minutes | A report per clock block | At 10:11:30 the block starting at 10:10 contains only T6. T4 and T5 are across the boundary. The block gives **1**, we need **3**. |
| Sliding, every 30 seconds | A dashboard refreshed on a schedule | T5 arrives at 10:07:50. The snapshot ending at 10:07:30 has **3**. The one ending at 10:08 has **5** here, but it would also include a purchase at 10:07:55. That later purchase shouldn't change the answer at T5. |
| Session, five-minute gap | A total for one shopping visit | The longest pause is 3 minutes 40 seconds. All **6** belong to one visit, even though only **3** are recent at T6. |

The endpoint we need comes from the latest payment for each user. We let Spark keep each user's history and supply the rule that decides what stays.

## Does grouping by user create a second state store?

Look at the metadata under **Batch 1** in the [executed notebook](rolling_payments_processed.ipynb). There's one operator, `applyInPandasWithState`, with 200 partitions. A's key landed in partition 106. Later, B landed in 49.

`groupBy("user_id")` tells Spark which rows belong together. Bringing them together costs a shuffle. The grouped state function is the part that remembers data across batches. The partition ID tells you where the checkpoint stores a key. Several users can share a partition.

```text
land() → input Delta table → readStream → watermark → group by user
                                                            ↓
                                  previous state ↔ process_transaction_state
                                                            ↓
                                          foreachBatch → audit Delta table
```

**Why does the Python code say pandas when the design says flatMap?** Scala and Java offer `mapGroupsWithState` for exactly one output per call and `flatMapGroupsWithState` for zero or more. Here a payment update produces a summary, while cleanup produces nothing. PySpark's [applyInPandasWithState](https://spark.apache.org/docs/latest/api/python/reference/pyspark.sql/api/pyspark.sql.GroupedData.applyInPandasWithState.html) supports both patterns. Plain `applyInPandas` doesn't pass a state handle.

## Why do all five payments show the same timeout?

In **step 2**, Spark passes [our callback](rolling_transaction_count_stateful.py) three things.

| Argument | What it contains for A |
|---|---|
| `key` | `("A",)` |
| `pdfs` | T4 and T5, possibly split across several pandas DataFrames in the same call |
| `state` | A handle to the saved history containing T1, T2 and T3 |

The function reads every chunk, combines the rows with the saved list and finds the maximum event time. Taking the last row would break when a late payment arrives. It then saves the filtered list, renews the deadline and yields a summary. The order makes the code easy to follow. Delivery guarantees depend on how the sink handles retries.

Here's what the [checkpoint reader](https://docs.databricks.com/aws/en/structured-streaming/read-state) gives us, abbreviated for A.

```text
key.user_id                           A
value.groupState.transactions_json    [T1, T2, T3, T4, T5]
value.timeoutTimestamp                1735726370000  (10:12:50 UTC)
partition_id                          106
```

We chose to save a JSON string inside a one-field state tuple. That's where the escaped quotes come from. `inspect_state()` parses that string and expands the list into five rows. **There is one deadline for A.** Expanding the list repeats it on every row.

T1 at 10:05:00 still counts at 10:10:00. T5 at 10:07:50 still counts at 10:12:50. Giving A a later deadline doesn't extend T1's life. When T6 arrives at 10:11:30, the Python filter removes T1–T3 and keeps T4–T6. Spark reports `removed 0` in **batch 4** because we updated A's value. A's key still exists.

## If we keep renewing the deadline, when will A ever disappear?

As long as A keeps buying things, the key can stay alive. Each new call prunes the list. The timeout solves a different problem. **Who calls the function when A stops buying things?**

Three calculations from step 3 explain the rest of the run. At this point A owns the latest event in the stream, so the same time appears in all three.

| Question | Calculation | Result |
|---|---|---|
| Which payments count for A? | A's latest payment − 5 minutes | Keep 10:06:30 onward |
| When can we forget A? | A's latest payment + 5 minutes | A's deadline is 10:16:30 |
| How far has the stream progressed? | Maximum across users − 10 minutes | Watermark target is 10:01:30 |

`timeoutConf=GroupStateTimeout.EventTimeTimeout` chooses the clock. Our callback calls `state.setTimeoutTimestamp(latest_ms + 300000)` to set the deadline for this key. The watermark already allows for delayed events. Adding the ten-minute delay again would keep history longer than this count requires.

**Step 4 tests the two filters.** A's latest event is still 10:11:30. Read the three incoming rows alongside the checkpoint.

| Payment | What happens |
|---|---|
| X at 09:40, ID `too_late` | Older than the preceding watermark of 10:01:30. With event-time timeout Spark filters it before the callback. No X key appears. |
| A's T7 at 10:04 | Clears the watermark but misses A's cutoff of 10:06:30. Our code filters it out. |
| A's T8 at 10:09 | Adds $20. A now has **4 payments totaling $255**. The latest event and deadline are unchanged. |

The export shows `watermark None` for the progress lines saved in steps 4 and 5. Those lines don't report a late-row count. The explanation above uses the preceding watermark and the input times. The saved payment list confirms which rows survived.

**Steps 5 and 6 separate the clocks.** B makes two purchases. A makes none. B can advance the stream watermark but cannot renew A's deadline.

| Spark batch in this run | Watermark used | A's deadline | What the progress log shows |
|---|---|---|---|
| 9 | 10:15:30 | 10:16:30 | 2 keys, 0 removed |
| 10 | 10:17:30 | 10:16:30 | 1 key, 1 removed |

B's second purchase at 10:27:30 moves the watermark target to 10:17:30. Spark can invoke the timeout callback once the effective watermark **passes** 10:16:30. Equality isn't enough. The callback receives empty input and runs:

```python
if state.hasTimedOut:
    state.remove()
    return
```

Compare the two tables in step 6. The checkpoint contains only B. The audit table still says A had four payments worth $255. Cleanup changes what Spark remembers for next time. It doesn't retract a published result or emit a zero.

**Why choose event time?** If ingestion pauses for twenty minutes, the next payment could still be just one minute later on the receipt. A processing-time timeout could discard useful history. The trade-off is that cleanup can stall when event time stops advancing. Spark documents both clocks and the strict deadline comparison in [GroupState](https://spark.apache.org/docs/latest/api/scala/org/apache/spark/sql/streaming/GroupState.html).

## Why did I run one trigger and get two batch IDs?

Look back at step 2. Spark batch 2 reads T4 and T5 using the earlier watermark of 09:55:30. T5 advances the target to 09:57:50. [AvailableNow](https://spark.apache.org/docs/3.5.6/structured-streaming-programming-guide.html#triggers) can run a final batch without new input so the operator can use that advanced watermark. Batch 3 publishes no summary. In step 6 that same extra pass is where A disappears.

`land()` simulates the producer. `trigger()` resumes the same checkpoint. Update mode lets our function publish revised summaries. The [Delta audit writer](https://docs.databricks.com/aws/en/structured-streaming/delta-lake#use-foreachbatch-for-idempotent-table-writes) appends those revisions with their Spark batch IDs, using the run ID and batch ID to guard against retrying a committed write. For a table with one current row per user, use an explicit keyed merge.

## What would change in production?

The list of dictionaries makes the merge visible. Every call materializes the rows and rewrites the JSON, so a busy user can still consume substantial memory in five minutes. Profile that cost before choosing narrower state or vectorized pandas operations. This example assumes unique payments and whole-dollar amounts. It doesn't deduplicate business events or revise past authorization decisions.
