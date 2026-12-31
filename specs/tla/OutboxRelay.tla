-------------------------- MODULE OutboxRelay --------------------------
EXTENDS Naturals, FiniteSets, TLC

CONSTANTS Events, Workers, MaxAttempts, MaxCrashes, MaxReplays, NoWorker
ASSUME /\ Events # {} /\ Workers # {} /\ NoWorker \notin Workers
       /\ MaxAttempts \in Nat \ {0} /\ MaxCrashes \in Nat /\ MaxReplays \in Nat

\* A receipt count models an idempotent sink; the key is the event and sink.
\* One sink is modeled, so an event uniquely identifies its delivery key.
VARIABLES committedEvents, deliveryState, attempts, sinkReceived,
          workerCrashCount, replayCount, owner
vars == <<committedEvents, deliveryState, attempts, sinkReceived,
          workerCrashCount, replayCount, owner>>
States == {"absent", "pending", "claimed", "delivered", "deadletter"}
Terminal == {"delivered", "deadletter"}

Init ==
    /\ committedEvents = {}
    /\ deliveryState = [e \in Events |-> "absent"]
    /\ attempts = [e \in Events |-> 0]
    /\ sinkReceived = [e \in Events |-> 0]
    /\ workerCrashCount = 0
    /\ replayCount = [e \in Events |-> 0]
    /\ owner = [e \in Events |-> NoWorker]

CommitBusinessTx(e) ==
    /\ e \notin committedEvents
    /\ committedEvents' = committedEvents \cup {e}
    /\ deliveryState' = [deliveryState EXCEPT ![e] = "pending"]
    /\ UNCHANGED <<attempts, sinkReceived, workerCrashCount, replayCount, owner>>

WorkerClaim(e, w) ==
    /\ deliveryState[e] = "pending" /\ attempts[e] < MaxAttempts
    /\ w \notin {owner[x] : x \in Events}
    /\ deliveryState' = [deliveryState EXCEPT ![e] = "claimed"]
    /\ attempts' = [attempts EXCEPT ![e] = @ + 1]
    /\ owner' = [owner EXCEPT ![e] = w]
    /\ UNCHANGED <<committedEvents, sinkReceived, workerCrashCount, replayCount>>

SinkDeliverSuccess(e) ==
    /\ deliveryState[e] = "claimed"
    /\ sinkReceived' = [sinkReceived EXCEPT ![e] = 1]
    /\ deliveryState' = [deliveryState EXCEPT ![e] = "delivered"]
    /\ owner' = [owner EXCEPT ![e] = NoWorker]
    /\ UNCHANGED <<committedEvents, attempts, workerCrashCount, replayCount>>

SinkTransientFailure(e) ==
    /\ deliveryState[e] = "claimed"
    /\ deliveryState' = [deliveryState EXCEPT ![e] =
          IF attempts[e] = MaxAttempts THEN "deadletter" ELSE "pending"]
    /\ owner' = [owner EXCEPT ![e] = NoWorker]
    /\ UNCHANGED <<committedEvents, attempts, sinkReceived, workerCrashCount, replayCount>>

WorkerCrashMidSend(e, received) ==
    /\ deliveryState[e] = "claimed" /\ workerCrashCount < MaxCrashes
    /\ received \in BOOLEAN
    /\ sinkReceived' = [sinkReceived EXCEPT ![e] = IF received THEN 1 ELSE @]
    /\ deliveryState' = [deliveryState EXCEPT ![e] =
          IF attempts[e] = MaxAttempts THEN "deadletter" ELSE "pending"]
    /\ owner' = [owner EXCEPT ![e] = NoWorker]
    /\ workerCrashCount' = workerCrashCount + 1
    /\ UNCHANGED <<committedEvents, attempts, replayCount>>

ManualReplay(e) ==
    /\ deliveryState[e] = "deadletter" /\ replayCount[e] < MaxReplays
    /\ deliveryState' = [deliveryState EXCEPT ![e] = "pending"]
    /\ attempts' = [attempts EXCEPT ![e] = 0]
    /\ replayCount' = [replayCount EXCEPT ![e] = @ + 1]
    /\ UNCHANGED <<committedEvents, sinkReceived, workerCrashCount, owner>>

Progress(e) == (\E w \in Workers : WorkerClaim(e, w))
               \/ SinkDeliverSuccess(e) \/ SinkTransientFailure(e)
Next == \E e \in Events : CommitBusinessTx(e) \/ Progress(e)
       \/ (\E received \in BOOLEAN : WorkerCrashMidSend(e, received))
       \/ ManualReplay(e)

TypeOK == /\ committedEvents \subseteq Events
          /\ deliveryState \in [Events -> States]
          /\ attempts \in [Events -> 0..MaxAttempts]
          /\ sinkReceived \in [Events -> 0..1]
          /\ workerCrashCount \in 0..MaxCrashes
          /\ replayCount \in [Events -> 0..MaxReplays]
          /\ owner \in [Events -> Workers \cup {NoWorker}]
          /\ \A e \in Events : (deliveryState[e] = "claimed") = (owner[e] # NoWorker)
          /\ \A e, f \in Events : e # f /\ owner[e] # NoWorker => owner[e] # owner[f]
NoUncommittedDelivery == \A e \in Events : sinkReceived[e] > 0 => e \in committedEvents
NoLostCommittedEvent == \A e \in Events : (e \in committedEvents) = (deliveryState[e] \in States \ {"absent"})
IdempotentSideEffect == \A e \in Events : sinkReceived[e] <= 1
BoundedAttempts == \A e \in Events : attempts[e] <= MaxAttempts /\
    (deliveryState[e] = "pending" => attempts[e] < MaxAttempts)
Inv == TypeOK /\ NoUncommittedDelivery /\ NoLostCommittedEvent /\
       IdempotentSideEffect /\ BoundedAttempts
Spec == Init /\ [][Next]_vars /\ \A e \in Events : WF_vars(Progress(e))
EventuallyTerminal == \A e \in Events : (e \in committedEvents) ~> (deliveryState[e] \in Terminal)
=============================================================================
