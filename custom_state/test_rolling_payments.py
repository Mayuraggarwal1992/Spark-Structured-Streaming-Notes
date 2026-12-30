"""Run with python -m unittest discover -s custom_state. Requires pandas only."""
import ast
import json
import unittest
from datetime import datetime
from pathlib import Path

import pandas as pd

from rolling_transaction_count_stateful import process_transaction_state


HERE = Path(__file__).parent
CELLS = ["".join(cell["source"]) for cell in
         json.loads((HERE / "rolling_payments.ipynb").read_text(encoding="utf-8"))["cells"]
         if cell["cell_type"] == "code"]


def millis(clock):
    return int(datetime.fromisoformat(f"2025-01-01T{clock}+00:00").timestamp() * 1000)


class State:
    # Test double for the callback only. Spark handles watermark advancement.
    get = None
    hasTimedOut = False
    deadline = None

    @property
    def exists(self):
        return self.get is not None

    def update(self, value):
        self.get = value

    def setTimeoutTimestamp(self, deadline):
        self.deadline = deadline

    def remove(self):
        self.get = self.deadline = None

    def ids(self):
        return sorted(t["transaction_id"] for t in json.loads(self.get[0]))


def invoke(state, rows):
    # Give every payment its own chunk to catch code that reads only the first.
    chunks = (pd.DataFrame([dict(transaction_id=txn, event_ms=millis(clock), amount=amount)])
              for user, txn, clock, amount in rows)
    return process_transaction_state(("A",), chunks, state)


class LabTests(unittest.TestCase):
    def test_notebook_and_module_agree(self):
        for cell in CELLS:
            compile(cell, "rolling_payments.ipynb", "exec")
        code = (HERE / "rolling_transaction_count_stateful.py").read_text(encoding="utf-8")
        self.assertIn(next(c for c in CELLS if "def process_transaction_state" in c), code)

    def test_notebook_payments(self):
        steps = [ast.literal_eval(ast.parse(c).body[0].value.args[1])
                 for c in CELLS if c.startswith("land(")]
        self.assertEqual(len(steps), 7)
        state = State()
        for rows, ids, total, deadline in zip(steps, ["123", "12345", "456", "4568"],
                                              [225, 370, 235, 255],
                                              ["10:10:30", "10:12:50", "10:16:30", "10:16:30"]):
            payments = [r for r in rows if r[0] == "A"]
            output = invoke(state, reversed(payments))
            record = next(output).iloc[0]
            self.assertEqual(state.ids(), ["T" + n for n in ids])
            self.assertEqual(state.deadline, millis(deadline))
            self.assertEqual(record.transaction_count, len(ids))
            self.assertEqual(record.total_amount, total)
            self.assertEqual(record.risk_level, "LOW")
            self.assertEqual(list(output), [])
        targets = [millis(rows[0][2]) - 600000 for rows in steps[4:]]
        self.assertLess(targets[0], state.deadline)
        self.assertGreater(targets[1], state.deadline)
        state.hasTimedOut = True
        self.assertEqual(list(invoke(state, [])), [])
        self.assertFalse(state.exists)

    def test_inclusive_boundary_and_risk(self):
        state = State()
        rows = [("A", "old", "10:04:59", 100), ("A", "edge", "10:05:00", 1)]
        for n, risk in [(5, "MEDIUM"), (10, "HIGH")]:
            state = State()
            data = rows + [("A", str(i), "10:10:00", 1) for i in range(n)]
            output = next(invoke(state, data)).iloc[0]
            self.assertEqual(output.total_amount, n + 1)
            self.assertEqual(output.risk_level, risk)
            self.assertIn("edge", state.ids())
            self.assertNotIn("old", state.ids())
