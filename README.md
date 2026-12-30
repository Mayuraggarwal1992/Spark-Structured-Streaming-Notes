# Spark Structured Streaming notes

A customer makes another purchase and their five-minute transaction count falls from **5 to 3**. This repo shows why that happens and how Spark remembers the right payments across micro-batches.

1. [Read the design questions](custom_state/README.md) to compare SQL window frames, streaming windows and per-user state.
2. [Download the notebook](custom_state/rolling_payments.ipynb) and import the `.ipynb` into Databricks Free Edition. Use serverless compute and a writable Unity Catalog schema with permission to create tables and a volume. Run setup once, then alternate the input and trigger cells. The notebook is self-contained.
3. [Inspect the Python implementation](custom_state/rolling_transaction_count_stateful.py). It uses the same callback with a local socket source for experimentation.

The lab creates two managed Delta tables and a managed volume per run. An optional final cell removes that run's objects. It uses [AvailableNow](https://docs.databricks.com/aws/en/compute/serverless/limitations) to advance manually and [reads the checkpoint](https://docs.databricks.com/aws/en/structured-streaming/read-state) after each run.

## Local checks

With Python and pandas installed, run the callback tests from the repository root.

```sh
python -m unittest discover -s custom_state -v
```

These tests use a stand-in for Spark state. The notebook exercises the actual stream, watermark and state store.

For a short exercise, [trace three callback calls](custom_state/flatMapGroupsWithState_detailed_explanation.py), [compare one output with several](custom_state/mapgroupswithstate_explained.py), or [compare timeout clocks](custom_state/state_object_reference.py). Run any of the three files directly with Python.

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
