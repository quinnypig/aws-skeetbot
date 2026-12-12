---- MODULE RateLimit ----
EXTENDS Integers
CONSTANT RespectReset
VARIABLES now, failedAt, reset, retryAfter, backoff, due, phase
vars == <<now, failedAt, reset, retryAfter, backoff, due, phase>>

Max(a, b) == IF a > b THEN a ELSE b

\* A decoded Retry-After of -1 represents an absent or unusable header.
\* Backoffs are scaled down to enumerate the deadline choices, not API quotas.
Init == /\ now \in 0..2 /\ failedAt = now
        /\ reset \in 0..8 /\ retryAfter \in -1..4
        /\ backoff \in {2, 4, 8} /\ due = 0 /\ phase = "failed"

Schedule ==
    /\ phase = "failed"
    /\ due' = Max(now + backoff,
                  IF retryAfter >= 0 THEN now + retryAfter + 1
                  ELSE IF RespectReset /\ reset > 0 THEN reset + 1 ELSE 0)
    /\ phase' = "waiting"
    /\ UNCHANGED <<now, failedAt, reset, retryAfter, backoff>>

Tick == /\ phase = "waiting" /\ now < 20 /\ now' = now + 1
        /\ UNCHANGED <<failedAt, reset, retryAfter, backoff, due, phase>>

Retry == /\ phase = "waiting" /\ now >= due /\ phase' = "retried"
         /\ UNCHANGED <<now, failedAt, reset, retryAfter, backoff, due>>

Next == Schedule \/ Tick \/ Retry

Deadline == phase = "failed" \/
    /\ due >= failedAt + backoff
    /\ IF retryAfter >= 0 THEN due > failedAt + retryAfter
       ELSE reset = 0 \/ due > reset

NoEarlyRetry == phase # "retried" \/ now >= due
====
