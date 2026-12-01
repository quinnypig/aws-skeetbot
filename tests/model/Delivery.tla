---- MODULE Delivery ----
EXTENDS Naturals, FiniteSets
CONSTANT Stable
Workers == {1,2}
VARIABLES pc, draft, owner, remote, done, tries
vars == <<pc, draft, owner, remote, done, tries>>
Init == /\ pc = [w \in Workers |-> "ready"]
        /\ draft = 0 /\ owner = 0 /\ remote = {} /\ done = FALSE
        /\ tries = [w \in Workers |-> 0]
Claim(w) == /\ ~done /\ pc[w] = "ready" /\ tries[w] < 2
            /\ pc' = [pc EXCEPT ![w] = "draft"]
            /\ owner' = w /\ tries' = [tries EXCEPT ![w] = @+1]
            /\ UNCHANGED <<draft, remote, done>>
Freeze(w) == /\ pc[w] = "draft" /\ (~Stable \/ owner = w)
             /\ draft' = IF draft = 0 THEN w ELSE draft
             /\ pc' = [pc EXCEPT ![w] = "send"]
             /\ UNCHANGED <<owner, remote, done, tries>>
Send(w) == /\ pc[w] = "send"
           /\ remote' = remote \cup {IF Stable THEN <<1,draft>> ELSE <<w,tries[w]>>}
           /\ pc' = [pc EXCEPT ![w] = "ack"]
           /\ UNCHANGED <<owner,draft,done,tries>>
Ack(w) == /\ pc[w] = "ack" /\ (~Stable \/ owner = w)
          /\ done' = TRUE /\ pc' = [pc EXCEPT ![w] = "ready"]
          /\ UNCHANGED <<owner,draft,remote,tries>>
Crash(w) == /\ pc[w] # "ready" /\ pc' = [pc EXCEPT ![w] = "ready"]
            /\ UNCHANGED <<owner,draft,done,remote,tries>>
Next == \E w \in Workers: Claim(w) \/ Freeze(w) \/ Send(w) \/ Ack(w) \/ Crash(w)
Safe == Cardinality(remote) <= 1 /\ (done => Cardinality(remote) = 1)
====
