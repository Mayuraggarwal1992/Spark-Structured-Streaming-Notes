"""
MAPGROUPSWITHSTATE vs FLATMAPGROUPSWITHSTATE

Understanding the Alternative Approach and Why Python Workarounds Exist

Key Question: If flatMapGroupsWithState works, why do we need MapGroupsWithState?
Answer: PYTHON LIMITATIONS and SCALA/JAVA differences!
"""

# ============================================================================
# PART 1: THE FUNDAMENTAL DIFFERENCE
# ============================================================================
"""
Both are stateful stream processing functions, but they work differently:

flatMapGroupsWithState:
├─ "flatMap" = can emit 0, 1, or MANY outputs per group
├─ Used when: 1 input group → multiple output rows
├─ Example: 1 user → emit summary + multiple alerts
└─ Available in: Scala, Java, Python (with limitations)

MapGroupsWithState:
├─ "Map" = transforms state based on new data
├─ Used when: 1 input group → 1 output (state transformation)
├─ Example: 1 user → update internal state, no immediate output
├─ Available in: Scala, Java (NOT DIRECTLY in Python!)
└─ Python workaround: Use applyInPandas or groupedApply

Key difference:
├─ flatMap: Focuses on OUTPUTS (yields)
└─ Map: Focuses on STATE UPDATES (transformations)
"""

# ============================================================================
# PART 2: WHY PYTHON DOESN'T HAVE DIRECT MapGroupsWithState
# ============================================================================
"""
Spark was built in Scala/Java first. Python support came later via PySpark.

Scala/Java (Full support):
├─ flatMapGroupsWithState ✓
├─ mapGroupsWithState ✓
└─ flatMapGroupsWithState + applyInPandas ✓

Python 3.x Evolution:
├─ Spark 2.4: Only had applyInPandas (basic)
├─ Spark 3.0: Added flatMapGroupsWithState support
├─ Spark 3.1+: Still NO direct mapGroupsWithState!
│  └─ (Has to use workarounds)
└─ Solution: Use applyInPandas as a substitute

Why? Python execution is different:
├─ Scala/Java: Compiled, runs on JVM
└─ Python: Interpreted, has overhead, JNI conversion costs
   └─ Complex state management = overhead
   └─ So Spark simplified Python's API
"""

# ============================================================================
# PART 3: THREE APPROACHES - COMPARISON TABLE
# ============================================================================
"""
┌─────────────────────────────┬──────────────────┬──────────────────┬──────────────────┐
│ Approach                    │ Available In     │ State Mgmt        │ Use Case         │
├─────────────────────────────┼──────────────────┼──────────────────┼──────────────────┤
│ flatMapGroupsWithState      │ Scala/Java/Py    │ Full control      │ Multiple outputs │
│ (with yield)                │ (Python: 3.0+)   │ Per-group state   │ alerts           │
├─────────────────────────────┼──────────────────┼──────────────────┼──────────────────┤
│ mapGroupsWithState          │ Scala/Java ONLY  │ Full control      │ Pure state       │
│ (not in Python)             │ (NO Python!)     │ Advanced timeouts │ updates          │
├─────────────────────────────┼──────────────────┼──────────────────┼──────────────────┤
│ applyInPandas               │ All languages    │ Limited           │ Pandas transform │
│ (Python workaround)         │ (Python native)  │ No built-in state │ Simple agg       │
└─────────────────────────────┴──────────────────┴──────────────────┴──────────────────┘
"""

# ============================================================================
# PART 4: YOUR CODE'S "ALTERNATIVE APPROACH" EXPLAINED
# ============================================================================
"""
Looking at your rolling_transaction_count_stateful.py, there's this section:

    def calculate_rolling_count(key, pdf):
        # Process transactions per user
        # Filter 5-min window
        # Return aggregated result
    
    result_df = transactions.groupby("user_id").applyInPandas(
        calculate_rolling_count,
        schema="..."
    )

This is NOT true MapGroupsWithState!
It's using applyInPandas as a WORKAROUND because:

1. Python 3.5-2.4: No flatMapGroupsWithState → use applyInPandas
2. Python 3.0+: Has flatMapGroupsWithState but people still use applyInPandas
   Reason: applyInPandas works with regular DataFrames (simpler)

The comment says:
    "Since Python's flatMapGroupsWithState is limited, we use this pattern"

But that's partially outdated! Modern Spark 3.0+ Python DOES support 
flatMapGroupsWithState. The code just uses applyInPandas for simplicity.
"""

# ============================================================================
# PART 6: MAPGROUPSWITHSTATE DETAILED EXPLANATION
# ============================================================================
"""
MapGroupsWithState (Scala/Java only):

Purpose: Update internal state based on new data, similar to a database transaction

Structure:
    def mapGroupsWithState[K, V, S](func: (K, Iterator[V], GroupState[S]) => U): DataFrame

Key difference from flatMapGroupsWithState:
├─ Returns 1 value per group (not multiple yields)
├─ Focuses on STATE TRANSFORMATION, not OUTPUT
├─ State is THE MAIN THING
└─ Output is just a side effect

Use case: User session state machine

Example (in Scala):
    case class Transaction(user: String, amount: Double, time: Long)
    case class SessionState(txnCount: Int, totalAmount: Double, lastUpdateTime: Long)
    
    def updateSession(user: String, txns: Iterator[Transaction], state: GroupState[SessionState]): User = {
        // Pseudo code
        val currentState = state.get
        val newState = SessionState(
            txnCount = currentState.txnCount + txns.size,
            totalAmount = currentState.totalAmount + txns.map(_.amount).sum,
            lastUpdateTime = System.currentTimeMillis()
        )
        state.update(newState)  // Update state
        
        // Return 1 user record (output)
        User(user, newState.txnCount, newState.totalAmount)
    }

Output: 1 row per user (state transformation result)
"""

# ============================================================================
# PART 7: PYTHON WORKAROUNDS FOR MapGroupsWithState
# ============================================================================
"""
Since Python doesn't have direct mapGroupsWithState, here are options:

OPTION 1: Use applyInPandas (loses state management)
    transactions.groupby("user_id").applyInPandas(func, schema)
    ✓ Simple
    ✗ No state between batches
    ✗ No timeouts
    ✗ Can't track state evolution

OPTION 2: Use flatMapGroupsWithState (emulate map with single yield)
    grouped.flatMapGroupsWithState(
        outputMode="update",
        timeoutConf="10 minutes",
        func=your_function
    )
    ✓ Full state support
    ✓ Timeouts work
    ✓ Can yield multiple times if needed
    ✗ More complex API

OPTION 3: Use external state store (Redis, DynamoDB)
    # Manual state management outside Spark
    def process_with_external_state(key, pdfs, state_client):
        previous_state = state_client.get(key)  # External DB
        new_state = calculate(previous_state, pdfs)
        state_client.set(key, new_state)        # External DB
        return output
    ✓ Infinite state lifetime
    ✓ Queryable from anywhere
    ✗ Network overhead
    ✗ Consistency issues

YOUR CODE uses OPTION 1 (applyInPandas)
├─ Reason: Simplicity for demo/learning
├─ Trade-off: No state between batches
└─ Better approach: Switch to OPTION 2 (flatMapGroupsWithState)
"""

# ============================================================================
# PART 8: COMPARING YOUR TWO APPROACHES
# ============================================================================
"""
Your code has TWO implementations:

1. CURRENT (lines ~200-260): Using applyInPandas
    def calculate_rolling_count(key, pdf):
        # pdf = current batch only
        current_time = pdf['event_time'].max()
        five_mins_ago = current_time - pd.Timedelta(minutes=5)
        within_window = pdf[pdf['event_time'] >= five_mins_ago]
        return pd.DataFrame({...})
    
    result_df = transactions.groupby("user_id").applyInPandas(...)

2. EARLIER (lines ~90-180): Using flatMapGroupsWithState
    def process_transaction_state(key, pdfs, state):
        # state = previous state from last batch!
        if state.exists:
            previous_txns = state.get["transactions"]
        
        all_txns = previous_txns + new_txns
        filtered = [t for t in all_txns if age < 5_mins]
        
        yield {...}
        state.update({...})

DIFFERENCE:

applyInPandas version:
├─ Only sees current batch [txn4, txn5] at time 10:07:15
├─ Calculates 5-min window: 10:02:15 - 10:07:15
├─ Both txn4, txn5 are within this window
├─ Output: count=2 (only current batch)
└─ Problem: Lost txn1, txn2, txn3 from previous batches!

flatMapGroupsWithState version:
├─ Loads state [txn1, txn2, txn3] from previous batch
├─ Merges with current [txn4, txn5] → [txn1, txn2, txn3, txn4, txn5]
├─ Calculates 5-min window: 10:02:15 - 10:07:15
├─ Filters: txn1 (10:05:00) is 7:15 mins old → REMOVE
├─ Keeps: txn2, txn3, txn4, txn5
├─ Output: count=4 (includes previous batches)
└─ Benefit: Rolling count works correctly!
"""

# ============================================================================
# PART 9: VISUAL COMPARISON
# ============================================================================
"""
Timeline: Transaction events arriving in batches

BATCH 1 (t=10:05:00):
Data: [txn1@10:05:00(50), txn2@10:05:15(60), txn3@10:05:30(70)]

applyInPandas output:
  pdf = [txn1, txn2, txn3]
  current_time = 10:05:30
  window: 10:00:30 - 10:05:30
  count = 3 ✓

flatMapGroupsWithState output:
  state.exists = False
  previous_txns = []
  all = [] + [txn1, txn2, txn3] = [txn1, txn2, txn3]
  window: 10:00:30 - 10:05:30
  count = 3 ✓

BATCH 2 (t=10:07:45):
Data: [txn4@10:07:00(55), txn5@10:07:45(65)]

applyInPandas output:
  pdf = [txn4, txn5]  ← LOST txn1, txn2, txn3!
  current_time = 10:07:45
  window: 10:02:45 - 10:07:45
  both within window
  count = 2  ❌ WRONG! Should be 4 or 5

flatMapGroupsWithState output:
  state.exists = True
  previous_txns = [txn1, txn2, txn3]  ← KEPT FROM BATCH 1!
  all = [txn1, txn2, txn3] + [txn4, txn5]
  window: 10:02:45 - 10:07:45
  txn1 (10:05:00) is 2:45 mins old ✓ KEEP
  txn2 (10:05:15) is 2:30 mins old ✓ KEEP
  txn3 (10:05:30) is 2:15 mins old ✓ KEEP
  txn4 (10:07:00) is 0:45 mins old ✓ KEEP
  txn5 (10:07:45) is 0:00 mins old ✓ KEEP
  count = 5 ✓ CORRECT!

BATCH 3 (t=10:11:30):
Data: [txn6@10:11:00(70)]

applyInPandas output:
  pdf = [txn6]  ← LOST EVERYTHING!
  current_time = 10:11:30
  window: 10:06:30 - 10:11:30
  txn6 within window
  count = 1  ❌ WRONG!

flatMapGroupsWithState output:
  state.exists = True
  previous_txns = [txn1, txn2, txn3, txn4, txn5]
  all = [txn1, txn2, txn3, txn4, txn5] + [txn6]
  window: 10:06:30 - 10:11:30
  txn1 (10:05:00) is 6:30 mins old ❌ REMOVE (too old)
  txn2 (10:05:15) is 6:15 mins old ❌ REMOVE (too old)
  txn3 (10:05:30) is 6:00 mins old ❌ REMOVE (too old)
  txn4 (10:07:00) is 4:30 mins old ✓ KEEP
  txn5 (10:07:45) is 3:45 mins old ✓ KEEP
  txn6 (10:11:00) is 0:30 mins old ✓ KEEP
  count = 3 ✓ CORRECT! (and naturally decreased!)
"""
