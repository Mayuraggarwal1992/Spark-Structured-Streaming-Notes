# Spark Structured Streaming Notes

This repository contains learning notes and PySpark examples about stateful
processing in Spark Structured Streaming. The examples focus on tracking a
user's transactions over a rolling five-minute period, including how per-key
state is read, updated, and expired between streaming batches.

## Repository contents

All current materials are in [`custom_state/`](custom_state/):

- [`README.md`](custom_state/README.md) — detailed walkthrough of the rolling
  transaction-count use case and stateful processing concepts.
- [`rolling_transaction_count_stateful.py`](custom_state/rolling_transaction_count_stateful.py)
  — end-to-end example that reads JSON transactions from a local socket,
  maintains per-user state, and writes results to the console.
- [`flatMapGroupsWithState_detailed_explanation.py`](custom_state/flatMapGroupsWithState_detailed_explanation.py)
  — step-by-step explanation of the state function, grouping, and yielded
  results.
- [`mapgroupswithstate_explained.py`](custom_state/mapgroupswithstate_explained.py)
  — notes comparing `mapGroupsWithState`, `flatMapGroupsWithState`, and
  alternative approaches in PySpark.
- [`state_object_reference.py`](custom_state/state_object_reference.py)
  — reference notes for state operations such as `exists`, `get`, `update`,
  and timeout handling.

## Run the streaming example

The runnable example expects a Python environment with a PySpark/Spark version
that supports the stateful API used by the script, a compatible Java runtime,
and a local TCP listener on port `9999`.

1. Start a TCP listener in one terminal (for example, `nc -lk localhost 9999`
   where netcat is available).
2. From the repository root, start the example in another terminal:

   ```powershell
   python .\custom_state\rolling_transaction_count_stateful.py
   ```

3. Send one JSON object per line to the listener. For example:

   ```json
   {"user_id":"user_123","transaction_id":"txn_1","amount":50.0,"timestamp":"2024-01-26T10:05:00Z"}
   ```

The script prints the per-user rolling transaction count and related metrics
to the console. Stop it with `Ctrl+C`.

## Scope and limitations

These files are educational notes, not a packaged application. The socket
source is intended for local experimentation; it is not a durable production
ingestion source. Review the API availability and behavior for your installed
Spark/PySpark version before running the examples, and configure durable input,
checkpointing, and production output sinks for real workloads.

**Research note:** Some explanations and recommendations in these notes are
based on older research and may no longer reflect current Spark/PySpark APIs
or best practices. Verify them against the documentation for the version you
use; examples may need changes to run with newer releases.