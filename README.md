# Counting payments in the last five minutes with PySpark Structured Streaming

A bank wants to flag bursts of spending. When a payment comes in, the fraud team wants to know **how many payments this customer made in the five minutes ending at that purchase, and how much they spent**.

The phrase *ending at that purchase* drove the design. If the latest payment was at 10:07:50, we need to look back to 10:02:50. If the next one is at 10:11:30, we start counting from 10:06:30 instead.

I used six purchases by customer A to test the calculation. Times are UTC. A payment exactly five minutes old still counts.

| Payment | Time | Amount | Count at that time |
|---|---|---:|---:|
| T1 | 10:05:00 | $50 | 1 |
| T2 | 10:05:15 | $75 | 2 |
| T3 | 10:05:30 | $100 | 3 |
| T4 | 10:07:45 | $60 | 4 |
| T5 | 10:07:50 | $85 | 5 |
| T6 | 10:11:30 | $90 | 3 |

Why does buying something bring the count down? At T6, the first three payments are more than five minutes old. T4 and T5 still count. Add T6 and we have **three payments worth $235**.

The table shows the calculation at each purchase. The streaming job publishes **one summary per active customer per micro-batch**. When T4 and T5 arrive together, we publish the result at T5. A system that authorizes every payment individually would need a decision for each row.

## Could we do this with a window?

### A SQL window over the last five minutes

If the payments have already landed in a table, I'd start with a [range frame](https://spark.apache.org/docs/latest/api/python/reference/pyspark.sql/api/pyspark.sql.Window.rangeBetween.html). For these whole-second timestamps, the frame runs from 300 seconds before the current row through the row itself.

```python
from pyspark.sql import Window, functions as F

frame = (Window.partitionBy("user_id")
         .orderBy(F.col("event_time").cast("long"))
         .rangeBetween(-300, 0))

counts = landed.withColumn("count_5m", F.count("*").over(frame))
```

Spark [doesn't support this analytical window directly on a streaming DataFrame](https://spark.apache.org/docs/latest/sql-error-conditions.html#non_time_window_not_supported_in_streaming). We could run it inside `foreachBatch`, but the third delivery contains only T6. We'd count **one** unless we also read earlier payments from storage.

### Tumbling windows — start a fresh tally every five minutes

Picture a cashier starting a new page at 10:05 and another at 10:10. T1 through T5 go on the first page. T6 goes on the next.

At 10:11:30, the current page gives us **one**. Adding the previous page gives us **six**. We need only the last two purchases from that page. A fixed block works for a report covering 10:10 to 10:15, but the lookback for T6 begins at 10:06:30.

### Sliding windows — take a five-minute snapshot every 30 seconds

Overlapping windows can reach across 10:10. The question is where each snapshot ends. Look at T5, which happened at **10:07:50**.

| Snapshot ends at | What it includes |
|---|---|
| 10:07:30 | T1–T3. Both T4 and T5 are missing. |
| 10:08:00 | T1–T5. The count happens to be right for this sample. |

Now imagine another purchase at 10:07:55. The second snapshot would include it, even though it happened **after** T5. A dashboard updated every 30 seconds could use that snapshot. For this check the purchase determines the endpoint. A shorter slide gives us more [scheduled windows](https://spark.apache.org/docs/latest/api/python/reference/pyspark.sql/api/pyspark.sql.functions.window.html) to maintain.

### Session windows — keep a visit open until the shopper takes a break

With a five-minute inactivity gap, each purchase keeps the visit going. The longest pause here is 3 minutes 40 seconds, between T5 and T6. All **six** purchases belong to one [session](https://spark.apache.org/docs/latest/api/python/reference/pyspark.sql/api/pyspark.sql.functions.session_window.html). Only **three** are recent enough for the fraud check.

## What can we use for custom state?

We could look up recent payments in Delta each time a batch arrives. That can make sense if another application already maintains the history. Here the stream itself has everything we need, so I let Spark keep a separate history for each customer.

| API | When it fits |
|---|---|
| Scala or Java · `mapGroupsWithState` | Each call returns exactly one record. |
| Scala or Java · `flatMapGroupsWithState` | A call can return zero, one or several records. |
| PySpark 3.4+ · `applyInPandasWithState` | The notebook uses this API. A payment update produces one summary. Cleanup produces none. |
| Spark 4+ · [`transformWithStateInPandas`](https://spark.apache.org/docs/latest/streaming/structured-streaming-transform-with-state.html) | A newer option to consider when a processor needs several state variables or timers. |

### What should we remember?

Suppose all we saved after T5 was “five payments totaling $370.” When T6 arrives, we know to add $90. How do we know to subtract $225? We need the time and amount of each earlier payment. Keeping the transaction ID also lets us check exactly which payments survived.

Here's A's state after T6, with timestamps shortened for readability.

```text
Key       A
History   T4   10:07:45   $60
          T5   10:07:50   $85
          T6   10:11:30   $90
Deadline       10:16:30
```

Spark stores **one entry for A**. The notebook saves the list of dictionaries as a JSON string in `value.groupState.transactions_json`. That's why the raw checkpoint shows escaped quotes. `inspect_state()` parses the string and expands the list into three rows, repeating A's deadline on each one.

The checkpoint metadata shows one stateful operator with 200 partitions in this run. A was in partition 106 and B in 49. `groupBy("user_id")` brings the rows for each customer together. It doesn't create a second state store.

## How does Spark call our Python code?

The notebook connects the stream to the callback with these settings. Here `output_schema` stands for the list of fields the function returns.

```python
from pyspark.sql.streaming.state import GroupStateTimeout

result = (
    transactions.withColumn("event_ms", F.expr("unix_millis(event_time)"))
    .withWatermark("event_time", "10 minutes")
    .groupBy("user_id")
    .applyInPandasWithState(
        func=process_transaction_state,
        outputStructType=output_schema,
        stateStructType="transactions_json string",
        outputMode="Update",
        timeoutConf=GroupStateTimeout.EventTimeTimeout,
    )
)
```

Plain `applyInPandas` lets us process grouped rows. [`applyInPandasWithState`](https://spark.apache.org/docs/latest/api/python/reference/pyspark.sql/api/pyspark.sql.GroupedData.applyInPandasWithState.html) also gives our function access to what we saved last time. When T6 arrives, Spark supplies three arguments.

| Argument | What the function receives |
|---|---|
| `key` | `("A",)`, the grouping key as a tuple |
| `pdfs` | The new rows for A, here just T6. One customer can span multiple pandas DataFrames in a single call. |
| `state` | A handle to A's saved value, which still contains T1–T5 |

The state schema describes what we keep. The output schema describes what we publish, including the count, total, time range and risk level. Update mode lets us publish a revised summary for A. The notebook appends those revisions to an audit table so we can compare them later.

### What does `process_transaction_state` do?

Here's the flow in pseudocode. The notebook has the full Python implementation.

```python
def process_transaction_state(key, pdfs, state):
    if state.hasTimedOut:
        state.remove()
        return

    payments = json.loads(state.get[0]) if state.exists else []
    for pdf in pdfs:
        payments.extend(extract_payments(pdf))

    latest = max(p["event_ms"] for p in payments)
    recent = [p for p in payments if p["event_ms"] >= latest - 300_000]

    state.update((json.dumps(recent),))
    state.setTimeoutTimestamp(latest + 300_000)
    yield summary_dataframe(key[0], recent)
```

For T6 we read five saved payments, add one, discard three and save the remaining three. We take the maximum across saved and incoming rows because a late payment could be the last row we read. The dictionary loop makes the merge easy to follow. A busy customer can still have a large history, so profile memory and serialization before using this approach at scale.

## If every payment renews the timeout, when does anything expire?

There are two separate jobs. **While A is active, our Python code removes old payments. When A goes quiet, Spark needs a way to call us again to remove A's entire entry.**

Consider the moment just after T6. A's latest payment is at 10:11:30. It also happens to be the latest payment in the stream.

| Decision | Which time matters? | Result |
|---|---|---|
| Which payments count for A? | A's latest payment minus five minutes | Keep payments from **10:06:30** onward. |
| When could we forget A? | A's latest payment plus five minutes | Set A's deadline to **10:16:30**. |
| How far has the stream progressed? | Latest event across all customers minus the ten-minute delay | Watermark target **10:01:30**. |

### A late payment arrives

The next delivery tests both filters. With event-time timeout enabled, Spark filters incoming rows against the effective watermark. Our code then checks the age of the remaining payments.

| Incoming payment | What happens |
|---|---|
| X at 09:40 | Older than the 10:01:30 watermark. Spark filters it before the callback. |
| A's T7 at 10:04 | Reaches Python but falls before A's 10:06:30 cutoff. |
| A's T8 at 10:09 | Adds $20. A now has four payments totaling $255. |

T8 changes the count. It doesn't move the deadline because A's latest payment is still T6 at 10:11:30.

### A stops shopping, but B keeps going

B buys something at 10:25:30. Subtract ten minutes and the watermark target is 10:15:30. That's one minute short of A's deadline. B buys again at 10:27:30. The target moves to 10:17:30. **B can advance the watermark without extending A's deadline.**

Spark checks whether `watermark > timeoutTimestamp`. Equality isn't enough. On an eligible trigger, Spark invokes A's function with empty input and `state.hasTimedOut` set. We call `state.remove()` and return without publishing a zero. [Spark's timeout guarantees](https://spark.apache.org/docs/latest/api/scala/org/apache/spark/sql/streaming/GroupState.html) explain the timing.

Why use event time? A twenty-minute ingestion pause could separate two purchases made a minute apart. A processing-time timeout could clear useful history during that pause. The trade-off is that if the whole stream stops advancing, event-time cleanup can stall too.

## Follow the seven batches in the recorded run

Each notebook batch is one manual delivery. The **Spark ID** column shows the micro-batch that wrote the audit row. Spark may also run a batch with no new input to apply an advanced watermark.

| Notebook batch | Spark ID | What arrived | New summary | A's deadline or state |
|---|---:|---|---|---|
| 1 | 0 | A's T1–T3 | A · 3 · $225 | 10:10:30 |
| 2 | 2 | A's T4 and T5 | A · 5 · $370 | 10:12:50 |
| 3 | 4 | A's T6 | A · 3 · $235 | 10:16:30. T1–T3 leave, A stays. |
| 4 | 6 | T7, T8 and X's late payment | A · 4 · $255 | Still 10:16:30 |
| 5 | 7 | B1 at 10:25:30 | B · 1 · $10 | A and B both remain. |
| 6 | 9 | B2 at 10:27:30 | B · 2 · $25 | Spark batch 10 removes A. |
| 7 | 11 | B3 at 10:28:00 | B · 3 · $30 | A's earlier summaries remain in the audit table. |

**Compare notebook batches 3 and 6.** In batch 3, three payments disappear but Spark reports `removed 0`. We replaced the list under A's key. In batch 6, the [AvailableNow trigger](https://spark.apache.org/docs/3.5.6/structured-streaming-programming-guide.html#triggers) produces two progress lines, shown here with just the relevant fields.

```text
Spark batch 9    watermark 10:15:30    keys 2    removed 0
Spark batch 10   watermark 10:17:30    keys 1    removed 1
```

That second line is where A disappears. Compare the [checkpoint](https://docs.databricks.com/aws/en/structured-streaming/read-state) with the audit table directly below it. The checkpoint contains only B. The audit table still shows A's last published total of $255.

The export shows `watermark None` for steps 4 and 5. Use the surrounding progress lines for the watermark values and the saved payment lists to check which rows survived.

## Run it on Databricks Free Edition

[View the executed notebook](custom_state/rolling_payments_processed.ipynb) · [Download the notebook](https://raw.githubusercontent.com/Mayuraggarwal1992/Spark-Structured-Streaming-Notes/main/custom_state/rolling_payments_processed.ipynb)

1. Import the notebook and attach serverless compute. Use a Unity Catalog schema where you can create two Delta tables and a volume.
2. Clear the saved outputs and run setup once. Keep the same checkpoint for all seven steps.
3. Run one `land(...)` cell, then `trigger()` and `inspect_state()` before adding the next delivery. Compare the payments and deadlines with the table above. Spark IDs and partition numbers can vary.
4. When you're done inspecting the results, the optional cleanup cell removes the objects created by that run.
