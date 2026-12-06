---------------------------- MODULE TarshareStore ----------------------------
(***************************************************************************)
(* The smallest model of the tarshare protocol in design/durable-merge.md:  *)
(* one server that clients connect to. A client claims a key, runs the     *)
(* call's step, computes, uploads and publishes. Awaiters only wait for a  *)
(* key and fetch it. Leases are single-flight and bound to a client's      *)
(* connection. Step records and publication are put-if-absent. Owners pin  *)
(* what they read, and collection runs while clients are active.           *)
(*                                                                         *)
(* Correctness rests on put-if-absent; the lease only avoids repeated      *)
(* work. Results and step values are nondeterministic: two runs of the     *)
(* same key may produce different objects. That is what makes "every      *)
(* consumer sees one result" a property to check rather than a tautology.  *)
(*                                                                         *)
(* A step is a side effect whose value is recorded. A crash between the    *)
(* effect and its record repeats the effect: effects happen at least once, *)
(* records exactly once. EffectOnce bounds the repeats by the leases lost  *)
(* before the record.                                                      *)
(*                                                                         *)
(* Each server-side step (Claim, StepBegin, Record, PutEnd, Publish, GC, a *)
(* connection drop) is atomic: one statement in one transaction.           *)
(***************************************************************************)
EXTENDS Naturals, FiniteSets

CONSTANTS Clients,   \* client processes; each is also its own retention owner
          Awaiters,  \* clients that never compute: they wait for a key
          Keys,      \* computation keys
          Objects,   \* possible result objects (content ids)
          None,      \* a model value distinct from all of the above
          MaxBlips,  \* bound on connection drops and server restarts
          MaxGC      \* bound on collections

VARIABLES
  actions,    \* server: key -> published object, or None
  committed,  \* server: set of complete, verified objects
  staged,     \* server: client -> object being uploaded on its connection, or None
  lease,      \* server: key -> client holding the single-flight lease, or None
  pins,       \* server: set of <<owner, key>>
  conn,       \* client -> its connection is up
  pc,         \* client -> program counter
  key,        \* client -> the key it wants
  result,     \* client -> object it computed, or None
  want,       \* client -> object it was told to download, or None
  delivered,  \* client -> object it returned to its caller, or None
  step,       \* server: key -> recorded step value of the open call, or None
  seen,       \* client -> step value it holds, or None
  computes,   \* ghost: key -> computations started
  drops,      \* ghost: key -> leases dropped unpublished, plus actions collected
  effects,    \* ghost: key -> step effects executed
  reopens,    \* ghost: key -> leases dropped before the record, plus actions collected
  blips,      \* bound counter
  gcs         \* bound counter

stepvars == <<step, seen, effects, reopens>>
vars == <<actions, committed, staged, lease, pins, conn, pc, key, result, want,
          delivered, computes, drops, blips, gcs, stepvars>>

States == {"idle", "waiting", "stepping", "effect", "recording", "computing",
           "computed", "uploading", "uploaded", "fetching", "done", "crashed"}
Finished == {"done", "crashed"}
Opt(S) == S \cup {None}

TypeOK ==
  /\ actions \in [Keys -> Opt(Objects)]
  /\ committed \subseteq Objects
  /\ staged \in [Clients -> Opt(Objects)]
  /\ lease \in [Keys -> Opt(Clients)]
  /\ pins \subseteq Clients \X Keys
  /\ conn \in [Clients -> BOOLEAN]
  /\ pc \in [Clients -> States]
  /\ key \in [Clients -> Keys]
  /\ result \in [Clients -> Opt(Objects)]
  /\ want \in [Clients -> Opt(Objects)]
  /\ delivered \in [Clients -> Opt(Objects)]
  /\ step \in [Keys -> Opt(Objects)]
  /\ seen \in [Clients -> Opt(Objects)]

Init ==
  /\ actions = [k \in Keys |-> None]
  /\ committed = {}
  /\ staged = [c \in Clients |-> None]
  /\ lease = [k \in Keys |-> None]
  /\ pins = {}
  /\ conn = [c \in Clients |-> TRUE]
  /\ pc = [c \in Clients |-> "idle"]
  /\ key \in [Clients -> Keys]
  /\ result = [c \in Clients |-> None]
  /\ want = [c \in Clients |-> None]
  /\ delivered = [c \in Clients |-> None]
  /\ step = [k \in Keys |-> None]
  /\ seen = [c \in Clients |-> None]
  /\ computes = [k \in Keys |-> 0]
  /\ drops = [k \in Keys |-> 0]
  /\ effects = [k \in Keys |-> 0]
  /\ reopens = [k \in Keys |-> 0]
  /\ blips = 0
  /\ gcs = 0

\* Losing a connection, by crash, network blip or server restart, drops
\* that client's leases and its unfinished upload. Nothing else.
DropLeasesOf(S) == [k \in Keys |-> IF lease[k] \in S THEN None ELSE lease[k]]
DroppedCount(S) == [k \in Keys |-> drops[k] + IF lease[k] \in S THEN 1 ELSE 0]
ReopenedCount(S) ==
  [k \in Keys |-> reopens[k] + IF lease[k] \in S /\ step[k] = None THEN 1 ELSE 0]

-----------------------------------------------------------------------------
\* CLAIM key format owner. A hit pins in the same step; a miss takes the
\* lease if it is free; otherwise the client is told BUSY and polls again.
Claim(c) ==
  LET k == key[c] IN
  /\ c \notin Awaiters
  /\ pc[c] \in {"idle", "waiting"} /\ conn[c]
  /\ IF actions[k] # None
       THEN /\ pins' = pins \cup {<<c, k>>}
            /\ want' = [want EXCEPT ![c] = actions[k]]
            /\ pc' = [pc EXCEPT ![c] = "fetching"]
            /\ UNCHANGED lease
       ELSE IF lease[k] = None
         THEN /\ lease' = [lease EXCEPT ![k] = c]
              /\ pc' = [pc EXCEPT ![c] = "stepping"]
              /\ UNCHANGED <<pins, want>>
         ELSE /\ pc' = [pc EXCEPT ![c] = "waiting"]
              /\ UNCHANGED <<pins, want, lease>>
  /\ UNCHANGED <<actions, committed, staged, conn, key, result, delivered,
                 computes, drops, blips, gcs, stepvars>>

\* AWAIT key owner. An awaiter never takes the lease: a hit pins in the same
\* step, a miss polls again.
Await(c) ==
  LET k == key[c] IN
  /\ c \in Awaiters
  /\ pc[c] \in {"idle", "waiting"} /\ conn[c]
  /\ IF actions[k] # None
       THEN /\ pins' = pins \cup {<<c, k>>}
            /\ want' = [want EXCEPT ![c] = actions[k]]
            /\ pc' = [pc EXCEPT ![c] = "fetching"]
       ELSE /\ pc' = [pc EXCEPT ![c] = "waiting"]
            /\ UNCHANGED <<pins, want>>
  /\ UNCHANGED <<actions, committed, staged, lease, conn, key, result, delivered,
                 computes, drops, blips, gcs, stepvars>>

\* STEP_BEGIN key. Only the lease holder may start a step: a client that
\* lost its lease, or whose key was published meanwhile, claims again. A
\* recorded step is replayed, not run.
StepBegin(c) ==
  LET k == key[c] IN
  /\ pc[c] = "stepping" /\ conn[c]
  /\ IF actions[k] # None \/ lease[k] # c
       THEN /\ pc' = [pc EXCEPT ![c] = "idle"]
            /\ UNCHANGED seen
       ELSE IF step[k] # None
         THEN /\ seen' = [seen EXCEPT ![c] = step[k]]
              /\ pc' = [pc EXCEPT ![c] = "computing"]
         ELSE /\ pc' = [pc EXCEPT ![c] = "effect"]
              /\ UNCHANGED seen
  /\ UNCHANGED <<actions, committed, staged, lease, pins, conn, key, result,
                 want, delivered, computes, drops, blips, gcs, step, effects,
                 reopens>>

\* The client performs the step's side effect. It needs no connection.
Effect(c) ==
  /\ pc[c] = "effect"
  /\ \E o \in Objects : seen' = [seen EXCEPT ![c] = o]
  /\ effects' = [effects EXCEPT ![key[c]] = @ + 1]
  /\ pc' = [pc EXCEPT ![c] = "recording"]
  /\ UNCHANGED <<actions, committed, staged, lease, pins, conn, key, result,
                 want, delivered, computes, drops, blips, gcs, step, reopens>>

\* STEP_RECORD key value. Put-if-absent: the first record wins and the
\* caller continues with the winner. A published key has no open call.
Record(c) ==
  LET k == key[c]
      winner == IF step[k] = None THEN seen[c] ELSE step[k]
  IN
  /\ pc[c] = "recording" /\ conn[c]
  /\ IF actions[k] # None
       THEN /\ seen' = [seen EXCEPT ![c] = None]
            /\ pc' = [pc EXCEPT ![c] = "idle"]
            /\ UNCHANGED step
       ELSE /\ step' = [step EXCEPT ![k] = winner]
            /\ seen' = [seen EXCEPT ![c] = winner]
            /\ pc' = [pc EXCEPT ![c] = "computing"]
  /\ UNCHANGED <<actions, committed, staged, lease, pins, conn, key, result,
                 want, delivered, computes, drops, blips, gcs, effects, reopens>>

\* The client evaluates the rest of the command. It needs no connection and
\* sends no heartbeat; its lease lives as long as its connection does.
Compute(c) ==
  /\ pc[c] = "computing"
  /\ \E o \in Objects : result' = [result EXCEPT ![c] = o]
  /\ computes' = [computes EXCEPT ![key[c]] = @ + 1]
  /\ pc' = [pc EXCEPT ![c] = "computed"]
  /\ UNCHANGED <<actions, committed, staged, lease, pins, conn, key, want,
                 delivered, drops, blips, gcs, stepvars>>

\* HAVE, then PUT_BEGIN when the server lacks the object.
Upload(c) ==
  /\ pc[c] = "computed" /\ conn[c]
  /\ IF result[c] \in committed
       THEN /\ pc' = [pc EXCEPT ![c] = "uploaded"]
            /\ UNCHANGED staged
       ELSE /\ staged' = [staged EXCEPT ![c] = result[c]]
            /\ pc' = [pc EXCEPT ![c] = "uploading"]
  /\ UNCHANGED <<actions, committed, lease, pins, conn, key, result, want,
                 delivered, computes, drops, blips, gcs, stepvars>>

\* PUT_END: verify and commit. If the connection dropped meanwhile, the stage
\* is gone and the client starts the upload again.
PutEnd(c) ==
  /\ pc[c] = "uploading" /\ conn[c]
  /\ IF staged[c] = None
       THEN /\ pc' = [pc EXCEPT ![c] = "computed"]
            /\ UNCHANGED <<committed, staged>>
       ELSE /\ committed' = committed \cup {staged[c]}
            /\ staged' = [staged EXCEPT ![c] = None]
            /\ pc' = [pc EXCEPT ![c] = "uploaded"]
  /\ UNCHANGED <<actions, lease, pins, conn, key, result, want, delivered,
                 computes, drops, blips, gcs, stepvars>>

\* PUBLISH key object format owner. Refused unless the object is committed
\* (a collection may have removed it: upload again). Put-if-absent: an
\* earlier winner is kept and the caller must deliver the winner. Publication
\* closes the call: its step record and its lease go in the same step.
Publish(c) ==
  LET k == key[c]
      winner == IF actions[k] = None THEN result[c] ELSE actions[k]
  IN
  /\ pc[c] = "uploaded" /\ conn[c]
  /\ IF result[c] \notin committed
       THEN /\ pc' = [pc EXCEPT ![c] = "computed"]
            /\ UNCHANGED <<actions, lease, pins, want, delivered, step, seen>>
       ELSE /\ actions' = [actions EXCEPT ![k] = winner]
            /\ pins' = pins \cup {<<c, k>>}
            /\ lease' = [lease EXCEPT ![k] = None]
            /\ step' = [step EXCEPT ![k] = None]
            /\ seen' = [seen EXCEPT ![c] = None]
            /\ IF winner = result[c]
                 THEN /\ delivered' = [delivered EXCEPT ![c] = winner]
                      /\ pc' = [pc EXCEPT ![c] = "done"]
                      /\ UNCHANGED want
                 ELSE /\ want' = [want EXCEPT ![c] = winner]
                      /\ pc' = [pc EXCEPT ![c] = "fetching"]
                      /\ UNCHANGED delivered
  /\ UNCHANGED <<committed, staged, conn, key, result, computes, drops, blips, gcs,
                 effects, reopens>>

\* MANIFEST and GET_CHUNK. FetchSafe below asserts the object is still there.
Fetch(c) ==
  /\ pc[c] = "fetching" /\ conn[c]
  /\ delivered' = [delivered EXCEPT ![c] = want[c]]
  /\ pc' = [pc EXCEPT ![c] = "done"]
  /\ UNCHANGED <<actions, committed, staged, lease, pins, conn, key, result,
                 want, computes, drops, blips, gcs, stepvars>>

-----------------------------------------------------------------------------
\* Failures and maintenance.

Crash(c) ==
  /\ pc[c] \notin Finished
  /\ pc' = [pc EXCEPT ![c] = "crashed"]
  /\ conn' = [conn EXCEPT ![c] = FALSE]
  /\ lease' = DropLeasesOf({c})
  /\ drops' = DroppedCount({c})
  /\ reopens' = ReopenedCount({c})
  /\ staged' = [staged EXCEPT ![c] = None]
  /\ UNCHANGED <<actions, committed, pins, key, result, want, delivered,
                 computes, blips, gcs, step, seen, effects>>

\* The connection drops while the client keeps running: it loses its lease
\* and may go on computing without one.
Blip(c) ==
  /\ conn[c] /\ pc[c] \notin Finished /\ blips < MaxBlips
  /\ conn' = [conn EXCEPT ![c] = FALSE]
  /\ lease' = DropLeasesOf({c})
  /\ drops' = DroppedCount({c})
  /\ reopens' = ReopenedCount({c})
  /\ staged' = [staged EXCEPT ![c] = None]
  /\ blips' = blips + 1
  /\ UNCHANGED <<actions, committed, pins, pc, key, result, want, delivered,
                 computes, gcs, step, seen, effects>>

\* The server restarts: stored state (actions, objects, pins, step records)
\* survives; leases and uploads do not, and every connection drops.
ServerRestart ==
  /\ blips < MaxBlips
  /\ conn' = [c \in Clients |-> FALSE]
  /\ lease' = DropLeasesOf(Clients)
  /\ drops' = DroppedCount(Clients)
  /\ reopens' = ReopenedCount(Clients)
  /\ staged' = [c \in Clients |-> None]
  /\ blips' = blips + 1
  /\ UNCHANGED <<actions, committed, pins, pc, key, result, want, delivered,
                 computes, gcs, step, seen, effects>>

Reconnect(c) ==
  /\ ~conn[c] /\ pc[c] # "crashed"
  /\ conn' = [conn EXCEPT ![c] = TRUE]
  /\ UNCHANGED <<actions, committed, staged, lease, pins, pc, key, result, want,
                 delivered, computes, drops, blips, gcs, stepvars>>

\* RELEASE owner: the owner is finished and drops its pins.
Release(c) ==
  /\ pc[c] \in Finished
  /\ \E p \in pins : p[1] = c
  /\ pins' = {p \in pins : p[1] # c}
  /\ UNCHANGED <<actions, committed, staged, lease, conn, pc, key, result, want,
                 delivered, computes, drops, blips, gcs, stepvars>>

\* GC, with no quiescence precondition: unpinned actions go, then every
\* object no remaining action reaches. Uploads in progress are not committed
\* objects and are untouched.
GC ==
  LET kept == {k \in Keys : \E p \in pins : p[2] = k}
      next == [k \in Keys |-> IF k \in kept THEN actions[k] ELSE None]
  IN
  /\ gcs < MaxGC
  /\ actions' = next
  /\ committed' = {next[k] : k \in Keys} \ {None}
  /\ drops' = [k \in Keys |->
                 drops[k] + IF actions[k] # None /\ k \notin kept THEN 1 ELSE 0]
  /\ reopens' = [k \in Keys |->
                   reopens[k] + IF actions[k] # None /\ k \notin kept THEN 1 ELSE 0]
  /\ gcs' = gcs + 1
  /\ UNCHANGED <<staged, lease, pins, conn, pc, key, result, want, delivered,
                 computes, blips, step, seen, effects>>

Workers == Clients \ Awaiters
Terminated == \A c \in Workers : pc[c] \in Finished

Next ==
  \/ \E c \in Clients :
       \/ Claim(c) \/ Await(c) \/ StepBegin(c) \/ Effect(c) \/ Record(c)
       \/ Compute(c) \/ Upload(c) \/ PutEnd(c) \/ Publish(c)
       \/ Fetch(c) \/ Crash(c) \/ Blip(c) \/ Reconnect(c) \/ Release(c)
  \/ ServerRestart
  \/ GC
  \/ (Terminated /\ UNCHANGED vars)

Fairness ==
  \A c \in Clients :
    /\ WF_vars(Claim(c)) /\ WF_vars(Await(c)) /\ WF_vars(StepBegin(c))
    /\ WF_vars(Effect(c)) /\ WF_vars(Record(c))
    /\ WF_vars(Compute(c)) /\ WF_vars(Upload(c))
    /\ WF_vars(PutEnd(c)) /\ WF_vars(Publish(c)) /\ WF_vars(Fetch(c))
    /\ WF_vars(Reconnect(c))

Spec == Init /\ [][Next]_vars /\ Fairness

-----------------------------------------------------------------------------
\* Safety.

\* An action becomes visible only with a complete object behind it, and
\* collection never leaves an action pointing at nothing.
ActionsHaveObjects == \A k \in Keys : actions[k] # None => actions[k] \in committed

\* Pins keep their actions: nothing pinned is ever collected.
PinsHold == \A p \in pins : actions[p[2]] # None

\* A client sent to download an object finds it there: the pin taken with
\* the lookup protects the window between "found it" and "fetched it".
FetchSafe == \A c \in Clients : pc[c] = "fetching" => want[c] \in committed

\* One result per key: while a consumer's pin stands, the action is exactly
\* what that consumer delivered, so all pinned consumers of a key agree,
\* even though computations may produce different objects.
OneResult ==
  \A c \in Clients :
    (delivered[c] # None /\ <<c, key[c]>> \in pins) => delivered[c] = actions[key[c]]

\* Leases are bound to live connections.
LeaseOnLiveConnection ==
  \A k \in Keys : lease[k] # None => conn[lease[k]] /\ pc[lease[k]] # "crashed"

\* Single flight: a key is computed again only after a lease was lost
\* unpublished or its action was collected.
SingleFlight == \A k \in Keys : computes[k] <= 1 + drops[k]

\* A key is open (leased, with step records) or published, never both.
OpenOrPublished ==
  \A k \in Keys : actions[k] # None => lease[k] = None /\ step[k] = None

\* The lease holder works from the recorded step value: a record never
\* changes under it.
StepAgreement ==
  \A c \in Clients :
    (lease[key[c]] = c /\ seen[c] # None /\ pc[c] # "recording")
      => seen[c] = step[key[c]]

\* A step's effect runs again only after a lease was lost before the record
\* was written, or the action was collected.
EffectOnce == \A k \in Keys : effects[k] <= 1 + reopens[k]

Safety == TypeOK /\ ActionsHaveObjects /\ PinsHold /\ FetchSafe /\ OneResult
          /\ LeaseOnLiveConnection /\ SingleFlight /\ OpenOrPublished
          /\ StepAgreement /\ EffectOnce

\* Liveness: every worker that does not crash returns a result, and an
\* awaiter whose key stays published fetches it.
Completes == <>Terminated
AwaitersServed ==
  \A c \in Awaiters :
    <>[](actions[key[c]] # None) => <>(pc[c] \in Finished)
=============================================================================
