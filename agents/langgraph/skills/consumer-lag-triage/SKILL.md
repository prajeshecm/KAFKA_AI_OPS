---
name: consumer-lag-triage
description: Use when a ConsumerLagHigh alert fires or a consumer group shows growing or stuck lag. Checks group state, lag per partition, and what to verify before any restart. Not for broker-down or disk-full alerts.
---

# Consumer lag triage

## When to use
- A ConsumerLagHigh alert, or a user reports a consumer is "behind" or "stuck".
- **Not for:** broker unavailable, under-replicated partitions, disk full. Those need other runbooks.

## Steps
1. Call `describe_consumer_group`. Record the state (STABLE, EMPTY, DEAD, PREPARING_REBALANCE) and the active member count.
2. If the state is EMPTY or DEAD, the consumer is down. Go to step 4. Lag is not the root cause, it is the symptom.
3. Call `get_consumer_lag`. Compare lag across partitions:
   - Lag high on ALL partitions: the consumer is too slow or stopped.
   - Lag high on ONE partition: a stuck consumer or a hot key on that partition.
4. Note where the consumer will resume on restart: from committed offsets if they exist and are still in retention; otherwise `auto.offset.reset` applies.

## Don'ts
- Don't treat zero lag as healthy when the group is DEAD or has no committed offsets. There is nothing left to measure.
- Don't recommend a restart without stating where the consumer will resume: from committed offsets if they exist and are still in retention; otherwise `auto.offset.reset` applies (`earliest` may reprocess a backlog, `latest` may silently skip messages).
- Don't retry a tool that returned "unavailable". Report it in could_not_check.
- Don't take write actions (reset offsets, restart). This skill is read-only.

## Verification (how to know it's fixed)
- The group state is STABLE with at least 1 active member.
- Lag is falling across two checks a few minutes apart.

## Output
- One finding per claim, each with the actual tool value as evidence.
- Evidence is ONLY tool output (tool names and values). Never cite this skill or its steps as evidence; put reasoning in the claim.
- The group state and member count, always.
- Everything you could not check, in could_not_check.
- status describes TOOL EXECUTION only: ok = every tool call succeeded; partial = at least one tool call failed or timed out; unavailable = no tool call succeeded.
- Something you could not check because no tool exists goes in could_not_check. It never changes status.
- Status and confidence are separate: a tool outage is status, not low confidence.

## References
- For offset-reset decisions, read `references/offset-reset.md` (load only if a restart is being considered).
