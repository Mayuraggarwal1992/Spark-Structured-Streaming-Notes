"""Trace the real callback without starting Spark. Requires pandas.

Run from this directory with python flatMapGroupsWithState_detailed_explanation.py.
The small test fixture feeds each transaction in a different pandas chunk.
Spark would group by user, provide the state handle and invoke the callback.
Here we supply the inputs manually so we can pause after each step.
"""

from datetime import datetime, timezone

from test_rolling_payments import State, invoke


def trace():
    state = State()
    batches = [
        [("A", "T1", "10:05:00", 50), ("A", "T2", "10:05:15", 75),
         ("A", "T3", "10:05:30", 100)],
        [("A", "T4", "10:07:45", 60), ("A", "T5", "10:07:50", 85)],
        [("A", "T6", "10:11:30", 90)],
    ]
    for number, rows in enumerate(batches, 1):
        print("Batch", number, "previous", state.ids() if state.exists else [])
        print("New", [r[1] for r in rows])
        for frame in invoke(state, rows):
            print(frame[["user_id", "transaction_count", "total_amount"]])
        print("Saved", state.ids())
        print("Deadline", datetime.fromtimestamp(state.deadline / 1000, timezone.utc))

    # The notebook demonstrates an actual watermark-driven callback.
    state.hasTimedOut = True
    print("Timeout output", list(invoke(state, [])))
    print("State still present?", state.exists)


if __name__ == "__main__":
    trace()
