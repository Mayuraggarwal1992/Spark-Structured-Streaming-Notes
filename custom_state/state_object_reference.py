"""
STATE OBJECT REFERENCE

Available methods on the 'state' parameter in flatMapGroupsWithState:

1. state.exists
   - Type: Boolean
   - Returns: True if state exists for this group, False otherwise
   - Usage: Check before loading state
   - Example:
       if state.exists:
           previous_data = state.get
       else:
           previous_data = []

2. state.get
   - Type: Returns stored object (dict, list, etc.)
   - Returns: The state object you previously saved
   - Usage: Retrieve previous state
   - Example:
       previous_state = state.get
       previous_txns = previous_state["transactions"]

3. state.update(new_state)
   - Type: Method (no return value)
   - Argument: new_state (any Python object)
   - Purpose: Save state for next batch
   - Usage: Call at end of your function
   - Example:
       state.update({
           "transactions": filtered_txns,
           "last_update": datetime.now()
       })

4. state.remove()
   - Type: Method (no return value)
   - Purpose: Delete state (cleanup)
   - Usage: When user becomes inactive
   - Example:
       if no_transactions_for_30_mins:
           state.remove()

5. state.setTimeoutDuration(duration)
   - Type: Method (no return value)
   - Argument: duration (string: "15 minutes", "1 hour", etc.)
   - Purpose: Auto-delete state after inactivity
   - Usage: Call before returning from function
   - Example:
       state.setTimeoutDuration("20 minutes")

6. state.hasTimedOut()
   - Type: Boolean
   - Returns: True if timeout has occurred, False otherwise
   - Usage: Check if state should be cleaned up
   - Example:
       if state.hasTimedOut():
           state.remove()


EXAMPLE: Using all state methods
═════════════════════════════════

def process_with_full_state(key, pdfs, state):
    user_id = key[0]
    
    # 1. Check if state exists
    if state.exists:
        print(f"User {user_id} has been seen before")
        previous_data = state.get  # 2. Load state
        previous_count = previous_data.get("count", 0)
    else:
        print(f"First time seeing user {user_id}")
        previous_count = 0
    
    # Process new data...
    new_count = len(list(pdfs))
    
    # 3. Emit output
    yield {
        "user_id": user_id,
        "count": previous_count + new_count
    }
    
    # 4. Update state for next batch
    new_state = {
        "count": previous_count + new_count,
        "last_update": datetime.now()
    }
    state.update(new_state)
    
    # 5. Set timeout: auto-delete if quiet for 30 mins
    state.setTimeoutDuration("30 minutes")
    
    # 6. Check if timeout already occurred
    if state.hasTimedOut():
        print(f"User {user_id} has been inactive, cleaning up")
        state.remove()  # Delete state


KEY POINTS
═════════════════════════════════

✓ Always check state.exists before calling state.get
✓ Always call state.update() to save state for next batch
✓ Use state.setTimeoutDuration() to prevent memory buildup
✓ state.remove() manually deletes state (optional with timeout)
✓ yield is required (generator function)
✓ State is per-group, not global


COMPARISON: With vs Without State Management
═════════════════════════════════════════════

WITHOUT state (applyInPandas - only sees current batch):
  Batch 1: [txn1, txn2, txn3] → count=3
  Batch 2: [txn4, txn5]       → count=2 ❌ Lost previous txns!
  Batch 3: [txn6]             → count=1 ❌ Lost all previous!

WITH state (flatMapGroupsWithState - carries data):
  Batch 1: [txn1, txn2, txn3]           → count=3
  Batch 2: [txn4, txn5] + state[1,2,3] → count=5 ✓
  Batch 3: [txn6] + state[2,3,4,5]     → count=4 ✓


COMMON PATTERNS
═════════════════════════════════════════════════════════

Pattern 1: Simple Counter
def simple_counter(key, pdfs, state):
    user_id = key[0]
    
    if state.exists:
        total = state.get["count"] + len(list(pdfs))
    else:
        total = len(list(pdfs))
    
    yield {"user_id": user_id, "total_count": total}
    state.update({"count": total})
    state.setTimeoutDuration("20 minutes")


Pattern 2: Filtering with Age
def filter_by_age(key, pdfs, state):
    user_id = key[0]
    
    # Load previous
    if state.exists:
        all_items = state.get["items"]
    else:
        all_items = []
    
    # Add new
    for pdf in pdfs:
        for row in pdf.to_dict('records'):
            all_items.append(row)
    
    # Filter old (>5 mins)
    current_time = datetime.now()
    cutoff = current_time - timedelta(minutes=5)
    filtered = [item for item in all_items if item["time"] >= cutoff]
    
    # Emit
    yield {"user_id": user_id, "recent_items": len(filtered)}
    
    # Update
    state.update({"items": filtered})
    state.setTimeoutDuration("10 minutes")


Pattern 3: Multiple Outputs
def multiple_alerts(key, pdfs, state):
    user_id = key[0]
    previous = state.get if state.exists else {"count": 0}
    new_count = len(list(pdfs))
    total = previous["count"] + new_count
    
    # Output 1: Summary
    yield {"type": "summary", "count": total}
    
    # Output 2: Alert if high
    if total > 100:
        yield {"type": "alert", "message": "count > 100"}
    
    # Output 3: Alert if spike
    if new_count > previous["count"] * 2:
        yield {"type": "alert", "message": "spike detected"}
    
    state.update({"count": total})
    state.setTimeoutDuration("15 minutes")
"""
