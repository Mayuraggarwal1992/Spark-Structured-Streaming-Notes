"""GroupState quick reference for applyInPandasWithState.

state.exists                 Is there a saved value for this key?
state.get                    Read the tuple matching stateStructType.
state.update((value,))       Replace a one-field state tuple.
state.hasTimedOut            Is this a timeout callback with empty input?
state.remove()               Remove this key's state.
state.getCurrentWatermarkMs()  Inspect the effective watermark in milliseconds.

Choose one timeout mode for the operator. Renew the deadline on each data call.
NoTimeout schedules no callbacks. ProcessingTimeTimeout uses a duration in
milliseconds. EventTimeTimeout uses an absolute epoch timestamp in milliseconds
and needs a watermark. Spark invokes the callback on an eligible trigger.

Run this file to see the difference between the clocks in the notebook example.
"""

from datetime import datetime, timedelta, timezone


def compare_clocks():
    last_payment = datetime(2025, 1, 1, 10, 11, 30, tzinfo=timezone.utc)
    processed_at = last_payment + timedelta(minutes=20)
    interval = timedelta(minutes=5)
    print("ProcessingTimeTimeout with state.setTimeoutDuration(300000)")
    print("Earliest processing deadline", processed_at + interval)

    deadline = last_payment + interval
    print("EventTimeTimeout with state.setTimeoutTimestamp",
          int(deadline.timestamp() * 1000))
    print("Watermark must pass", deadline)
    for minute in [25, 27]:
        maximum = last_payment.replace(minute=minute)
        target = maximum - timedelta(minutes=10)
        print("Watermark target", target, "past deadline?", target > deadline)


if __name__ == "__main__":
    compare_clocks()
