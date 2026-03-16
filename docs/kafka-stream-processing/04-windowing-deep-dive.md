# Kafka Streams Windowing Deep Dive

## Table of Contents
1. [Window Types](#window-types)
2. [Tumbling Windows](#tumbling-windows)
3. [Hopping Windows](#hopping-windows)
4. [Sliding Windows](#sliding-windows)
5. [Session Windows](#session-windows)
6. [Grace Period and Late Events](#grace-period)
7. [Window State Stores](#window-state-stores)
8. [Spring Boot Windowed Processing](#spring-boot)
9. [Interview Questions](#interview-questions)

---

## Window Types

```
Window Type Comparison:
┌────────────────────────────────────────────────────┐
│                                                     │
│  Tumbling: |--W1--|--W2--|--W3--|                   │
│            Fixed size, no overlap                   │
│                                                     │
│  Hopping:  |----W1----|                             │
│               |----W2----|                          │
│                  |----W3----|                       │
│            Fixed size, overlap by advance           │
│                                                     │
│  Sliding:  Events within time-difference of each    │
│            other are in the same window             │
│                                                     │
│  Session:  |--S1--|  gap  |---S2---|  gap  |S3|    │
│            Variable size, based on activity gaps    │
│                                                     │
└────────────────────────────────────────────────────┘
```

---

## Tumbling Windows

```java
// Count orders per hour per customer
KTable<Windowed<String>, Long> hourlyOrderCounts = orders
    .groupBy((key, order) -> order.getCustomerId())
    .windowedBy(TimeWindows.ofSizeWithNoGrace(Duration.ofHours(1)))
    .count(Materialized.as("hourly-order-counts"));

// Output: key=[customer-1@1706000000000/1706003600000], value=15
// Meaning: customer-1 had 15 orders in this 1-hour window

// With grace period for late events
KTable<Windowed<String>, Long> gracefulCounts = orders
    .groupBy((key, order) -> order.getCustomerId())
    .windowedBy(TimeWindows
        .ofSizeAndGrace(Duration.ofHours(1), Duration.ofMinutes(5)))
    .count();
// Window stays open 5 minutes after closing for late events
```

---

## Session Windows

```java
// User session tracking (30-minute inactivity gap)
KTable<Windowed<String>, Long> userSessions = clickEvents
    .groupBy((key, click) -> click.getUserId())
    .windowedBy(SessionWindows.ofInactivityGapAndGrace(
        Duration.ofMinutes(30), Duration.ofMinutes(5)))
    .count(Materialized.as("user-sessions"));

// Session merging:
// Event at t=0:00 → Session [0:00, 0:00]
// Event at t=0:15 → Session [0:00, 0:15] (merged, gap < 30min)
// Event at t=0:45 → Session [0:00, 0:45] (merged)
// No event for 30 min...
// Event at t=1:20 → New Session [1:20, 1:20] (gap > 30min)
```

---

## Grace Period and Late Events

```
Grace Period Behavior:

Window: [10:00, 11:00), Grace: 5 minutes

Timeline:
  10:00 - 11:00: Window OPEN, accepting events
  11:00 - 11:05: Window CLOSED but still accepting late events (grace)
  11:05+:         Window EXPIRED, late events DROPPED

Without grace period:
  Event at 11:01 with timestamp 10:55 → DROPPED
  
With 5-min grace:
  Event at 11:01 with timestamp 10:55 → ACCEPTED (within grace)
  Event at 11:06 with timestamp 10:55 → DROPPED (past grace)
```

---

## Interview Questions

### Q1: What is the difference between tumbling, hopping, sliding, and session windows?

**Answer:**
**Tumbling**: Fixed-size, non-overlapping (e.g., every hour). Each event belongs to exactly one window. **Hopping**: Fixed-size, overlapping by advance interval (e.g., 5-min window every 1 min). Events can belong to multiple windows. **Sliding**: Windows defined by time-difference between events. Two events are in the same window if their timestamps differ by less than the window size. **Session**: Variable-size windows bounded by inactivity gaps. A session closes when no events arrive within the gap period. Used for user session tracking.

### Q2: How does Kafka Streams handle late-arriving events?

**Answer:**
Through the grace period configuration. After a window's end time, it remains open for the grace period to accept late events. Events arriving after the grace period are dropped (by default) or can be handled by a custom exception handler. The grace period balances between result accuracy (longer grace = more late events accepted) and resource usage (longer grace = more state to maintain).
