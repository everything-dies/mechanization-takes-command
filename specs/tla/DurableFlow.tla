-------------------------- MODULE DurableFlow --------------------------
EXTENDS Naturals, TLC

CONSTANTS BuildVersion

VARIABLES state, guardHeld, expired, stateVersion, invalidStateData
vars == <<state, guardHeld, expired, stateVersion, invalidStateData>>

States == {"pending", "running", "ready", "completed", "applied", "discarded", "failed", "timed_out"}
Terminal == {"completed", "applied", "discarded", "failed", "timed_out"}
Active == {"pending", "running", "ready"}
Triggers == {"dispatched", "dispatch_failed", "completed", "completed_for_review",
             "outside_failure", "expired", "applied", "discarded"}

Init ==
    /\ state = "pending"
    /\ guardHeld = TRUE
    /\ expired = FALSE
    /\ stateVersion = BuildVersion
    /\ invalidStateData = FALSE

ClockExpire ==
    /\ ~expired
    /\ expired' = TRUE
    /\ UNCHANGED <<state, guardHeld, stateVersion, invalidStateData>>

DataCorrupt ==
    /\ ~invalidStateData
    /\ invalidStateData' = TRUE
    /\ UNCHANGED <<state, guardHeld, expired, stateVersion>>

FutureVersionWrite ==
    /\ stateVersion = BuildVersion
    /\ stateVersion' = BuildVersion + 1
    /\ UNCHANGED <<state, guardHeld, expired, invalidStateData>>

Trigger(event) ==
    /\ stateVersion <= BuildVersion
    /\ (event = "expired" => expired)
    /\ IF (expired /\ (
             (event \in {"dispatched", "dispatch_failed"} /\ state = "pending")
          \/ (event \in {"applied", "discarded"} /\ state = "ready")
          \/ (event \in {"completed", "completed_for_review", "outside_failure"} /\ state \in Active)))
          \/ event = "expired" THEN
           IF state \in Active THEN
               /\ state' = "timed_out"
               /\ guardHeld' = FALSE
           ELSE UNCHANGED <<state, guardHeld>>
       ELSE IF invalidStateData THEN
           IF state \in Active THEN
               /\ state' = "failed"
               /\ guardHeld' = FALSE
           ELSE UNCHANGED <<state, guardHeld>>
       ELSE
           CASE event = "dispatched" ->
                   IF state = "pending" THEN state' = "running" /\ guardHeld' = TRUE ELSE UNCHANGED <<state, guardHeld>>
             [] event = "dispatch_failed" ->
                   IF state = "pending" THEN state' = "failed" /\ guardHeld' = FALSE ELSE UNCHANGED <<state, guardHeld>>
             [] event = "completed" ->
                   IF state \in {"pending", "running"} THEN state' = "completed" /\ guardHeld' = FALSE ELSE UNCHANGED <<state, guardHeld>>
             [] event = "completed_for_review" ->
                   IF state \in {"pending", "running"} THEN state' = "ready" /\ guardHeld' = TRUE ELSE UNCHANGED <<state, guardHeld>>
             [] event = "outside_failure" ->
                   IF state \in {"pending", "running"} THEN state' = "failed" /\ guardHeld' = FALSE
                   ELSE UNCHANGED <<state, guardHeld>>
             [] event = "applied" ->
                   IF state = "ready" THEN state' = "applied" /\ guardHeld' = FALSE ELSE UNCHANGED <<state, guardHeld>>
             [] event = "discarded" ->
                   IF state = "ready" THEN state' = "discarded" /\ guardHeld' = FALSE ELSE UNCHANGED <<state, guardHeld>>
             [] OTHER -> UNCHANGED <<state, guardHeld>>
    /\ UNCHANGED <<expired, stateVersion, invalidStateData>>

Next ==
    \/ ClockExpire
    \/ DataCorrupt
    \/ FutureVersionWrite
    \/ \E event \in Triggers : Trigger(event)

TypeOK ==
    /\ state \in States
    /\ guardHeld \in BOOLEAN
    /\ expired \in BOOLEAN
    /\ stateVersion \in {BuildVersion, BuildVersion + 1}
    /\ invalidStateData \in BOOLEAN

GuardReleasedOnTerminal == state \in Terminal => guardHeld = FALSE
GuardHeldWhileActive == state \in Active => guardHeld = TRUE
Inv == TypeOK /\ GuardReleasedOnTerminal /\ GuardHeldWhileActive

TerminalAbsorbing == [][(state \in Terminal => state' = state)]_vars
VersionGuardRejectsNewer == [][(stateVersion > BuildVersion => (state' = state /\ guardHeld' = guardHeld))]_vars

Spec == Init /\ [][Next]_vars
=============================================================================
