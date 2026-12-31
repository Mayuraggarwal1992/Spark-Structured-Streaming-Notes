# Spark Structured Streaming | When does a payment leave state?

In one micro-batch, three purchases disappeared from the checkpoint. Spark reported `removed 0`. A few batches later, another customer bought something and Spark reported `removed 1`.

Both numbers were right. The first time, our Python function shortened the list of payments saved for user A. The second time, Spark called the timeout handler and we removed A's entire entry.

[Read the executed Databricks notebook](custom_state/rolling_payments_processed.ipynb) · [Walk through the design](custom_state/README.md) · [Run a fresh copy](custom_state/rolling_payments.ipynb)

## Where to look in the run

| Notebook step | What to compare |
|---|---|
| 1 and 2 | One state key, several payments, one deadline. Why do all five payments show 10:12:50? |
| 3 and 4 | The count falls from 5 to 3, then a late payment takes it back to 4 without moving the deadline. |
| 5 and 6 | B keeps shopping. A's deadline stays fixed. Watch the watermark cross it in Spark batch 10. |
| 7 | A's last summary is still in the audit table even though the checkpoint showed only B in step 6. |

## Reproduce it on Databricks Free Edition

Import the [fresh notebook](custom_state/rolling_payments.ipynb) on serverless compute. Choose a writable Unity Catalog schema where you can create two managed Delta tables and a volume. Run setup once. At each step, run `land(...)` and then `trigger()` before adding more rows. Keep the same checkpoint throughout. The optional cleanup cell removes that run's objects.

The [executed copy](custom_state/rolling_payments_processed.ipynb) preserves the original code and captured results with updated explanations. The fresh lab also prints input counts, checks expected results and compares a batch SQL window with the streaming calculation. Spark batch IDs and state partition numbers can vary across runs.

## Follow the Python code

Start with [process_transaction_state](custom_state/rolling_transaction_count_stateful.py). The companion examples let you [trace the callback](custom_state/flatMapGroupsWithState_detailed_explanation.py), [compare one output with several](custom_state/mapgroupswithstate_explained.py) and [compare the two timeout clocks](custom_state/state_object_reference.py).

With Python and pandas installed, run the callback tests from the repository root.

```sh
python -m unittest discover -s custom_state -v
```

These tests use a stand-in for Spark state. The notebook exercises the actual stream, watermark and state store.

## Optional socket demo

Use a compatible Java runtime and PySpark 3.4+ with pandas and PyArrow. Start a listener such as `nc -lk 9999` in one terminal. In another run:

```sh
python custom_state/rolling_transaction_count_stateful.py
```

Paste one JSON payment per line into the listener.

```json
{"user_id":"A","transaction_id":"T1","amount":50.0,"timestamp":"2025-01-01T10:05:00Z"}
```

The console prints updates. Stop with Ctrl+C. The socket demo uses temporary state and cannot replay lost input. Use the notebook for repeatable batches and checkpoint inspection.
