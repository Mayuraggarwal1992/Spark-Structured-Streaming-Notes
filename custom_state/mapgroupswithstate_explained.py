"""Compare output counts. Run with Python alone.

Scala and Java mapGroupsWithState require one output per callback.
flatMapGroupsWithState allows zero or more. Both have access to stored state.
In PySpark applyInPandasWithState yields pandas DataFrames. Count their rows,
not the number of yield statements. Plain applyInPandas has no GroupState.

These pure Python functions illustrate the output choices only. Spark handles
the actual grouping and state in rolling_transaction_count_stateful.py.
"""


def one_summary(user, count):
    return (user, "summary", count)


def summaries_and_alerts(user, count, timed_out=False):
    if timed_out:
        return
    yield one_summary(user, count)
    if count > 10:
        yield (user, "velocity_alert", count)


if __name__ == "__main__":
    print("One summary:", one_summary("A", 12))
    print("Quiet cleanup:", list(summaries_and_alerts("A", 0, timed_out=True)))
    print("Ordinary payment:", list(summaries_and_alerts("A", 3)))
    print("Busy user:", list(summaries_and_alerts("A", 12)))
