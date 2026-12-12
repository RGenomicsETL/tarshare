------------------------------ MODULE Tarshare ------------------------------
(***************************************************************************)
(* Formal specification of the tarshare protocol.                          *)
(*                                                                         *)
(* One DuckDB+ducknng coordinator owns runs identified by key.             *)
(* Local directories and object stores hold content-addressed artifacts.   *)
(* - Clients share retention Owners independently of connection identity.  *)
(* - Leases carry a strictly monotonic epoch; every state mutation fences  *)
(*   on the current epoch so stale workers cannot corrupt runs or events.  *)
(* - Each open run records an ordered multi-step event log (1..MaxSteps)   *)
(*   with explicit started -> completed intent and committed artifacts.    *)
(* - A lease holder may Suspend (sleep / wait_signal), releasing its lease *)
(*   until Wake restores the run to runnable; Cancel fences active workers *)
(*   by bumping epoch while never overwriting a published result.          *)
(* - Two-phase non-quiescent GC splits index collection (GCIndex) from     *)
(*   physical artifact reclamation (GCSweep), guarded by connection-scoped *)
(*   read_holds and upload_holds.                                          *)
(***************************************************************************)
EXTENDS Naturals, FiniteSets

CONSTANTS Clients,    \* client processes
          Awaiters,   \* clients that wait for a key without executing it
          Owners,     \* retention owners (may be shared across clients)
          Keys,       \* run keys
          Objects,    \* possible result / step artifact content ids
          MaxSteps,   \* number of ordered durable steps per run (e.g. 2)
          None,       \* model value distinct from all of the above
          MaxBlips,   \* bound on connection drops and server restarts
          MaxGC,      \* bound on GC phase steps
          MaxSuspends,\* bound on suspend/wake cycles
          MaxCancels  \* bound on external cancellations

Steps == 1..MaxSteps

VARIABLES
  run_state,    \* server: key -> {"empty", "runnable", "running", "suspended", "published", "cancelled"}
  actions,      \* server: key -> published object, or None
  committed,    \* server: set of complete, verified artifacts in CAS
  lease,        \* server: key -> client holding single-flight lease, or None
  epoch,        \* server: key -> Nat, strictly increasing fencing epoch
  step_state,   \* server: key -> [Steps -> {"none", "started", "completed"}]
  step_val,     \* server: key -> [Steps -> Opt(Objects)]
  pins,         \* server: set of <<owner, key>>
  read_holds,   \* server: set of <<client, object>> bound to live connection
  upload_holds, \* server: client -> object staged on live connection, or None
  conn,         \* client -> connection is up
  pc,           \* client -> program counter
  key,          \* client -> key it operates on
  owner,        \* client -> retention owner in Owners
  held_epoch,   \* client -> epoch acquired at Claim (0 if none)
  cur_step,     \* client -> next step index in 1..(MaxSteps + 1)
  seen,         \* client -> [Steps -> Opt(Objects)] step values observed/computed
  result,       \* client -> final object computed, or None
  want,         \* client -> object it was told to download, or None
  delivered,    \* client -> object returned to caller, or None
  computes,     \* ghost: key -> final computations started
  drops,        \* ghost: key -> leases lost unpublished + runs collected
  effects,      \* ghost: key -> [Steps -> Nat] side effects executed
  reopens,      \* ghost: key -> [Steps -> Nat] leases lost before step complete + runs collected
  pin_intact,   \* ghost: client -> TRUE while the owner pin taken on delivery has not been released
  blips,        \* bound counter
  gcs,          \* bound counter
  suspends,     \* bound counter
  cancels       \* bound counter

stepvars == <<step_state, step_val, cur_step, seen, effects, reopens>>
ctrlvars == <<run_state, actions, committed, lease, epoch, pins, read_holds, upload_holds>>
clientvars == <<conn, pc, key, owner, held_epoch, result, want, delivered>>
ghostvars == <<computes, drops, pin_intact, blips, gcs, suspends, cancels>>
vars == <<ctrlvars, clientvars, stepvars, ghostvars>>

States == {"idle", "waiting", "stepping", "effect", "step_commit",
           "computing", "computed", "uploading", "uploaded",
           "fetching", "done", "cancelled", "crashed"}
Finished == {"done", "cancelled", "crashed"}
Opt(S) == S \cup {None}

EmptyStepState == [s \in Steps |-> "none"]
EmptyStepVal   == [s \in Steps |-> None]
ZeroStepCount  == [s \in Steps |-> 0]

TypeOK ==
  /\ run_state \in [Keys -> {"empty", "runnable", "running", "suspended", "published", "cancelled"}]
  /\ actions \in [Keys -> Opt(Objects)]
  /\ committed \subseteq Objects
  /\ lease \in [Keys -> Opt(Clients)]
  /\ epoch \in [Keys -> Nat]
  /\ step_state \in [Keys -> [Steps -> {"none", "started", "completed"}]]
  /\ step_val \in [Keys -> [Steps -> Opt(Objects)]]
  /\ pins \subseteq Owners \X Keys
  /\ read_holds \subseteq Clients \X Objects
  /\ upload_holds \in [Clients -> Opt(Objects)]
  /\ conn \in [Clients -> BOOLEAN]
  /\ pc \in [Clients -> States]
  /\ key \in [Clients -> Keys]
  /\ owner \in [Clients -> Owners]
  /\ held_epoch \in [Clients -> Nat]
  /\ cur_step \in [Clients -> 1..(MaxSteps + 1)]
  /\ seen \in [Clients -> [Steps -> Opt(Objects)]]
  /\ result \in [Clients -> Opt(Objects)]
  /\ want \in [Clients -> Opt(Objects)]
  /\ delivered \in [Clients -> Opt(Objects)]

Init ==
  /\ run_state = [k \in Keys |-> "empty"]
  /\ actions = [k \in Keys |-> None]
  /\ committed = {}
  /\ lease = [k \in Keys |-> None]
  /\ epoch = [k \in Keys |-> 0]
  /\ step_state = [k \in Keys |-> EmptyStepState]
  /\ step_val = [k \in Keys |-> EmptyStepVal]
  /\ pins = {}
  /\ read_holds = {}
  /\ upload_holds = [c \in Clients |-> None]
  /\ conn = [c \in Clients |-> TRUE]
  /\ pc = [c \in Clients |-> "idle"]
  /\ key \in [Clients -> Keys]
  /\ owner \in [Clients -> Owners]
  /\ held_epoch = [c \in Clients |-> 0]
  /\ cur_step = [c \in Clients |-> 1]
  /\ seen = [c \in Clients |-> EmptyStepVal]
  /\ result = [c \in Clients |-> None]
  /\ want = [c \in Clients |-> None]
  /\ delivered = [c \in Clients |-> None]
  /\ computes = [k \in Keys |-> 0]
  /\ drops = [k \in Keys |-> 0]
  /\ effects = [k \in Keys |-> ZeroStepCount]
  /\ reopens = [k \in Keys |-> ZeroStepCount]
  /\ pin_intact = [c \in Clients |-> FALSE]
  /\ blips = 0
  /\ gcs = 0
  /\ suspends = 0
  /\ cancels = 0

\* Dropping connections in set S releases their leases (moving running -> runnable),
\* bumps epochs on dropped leases so old holders stay fenced, and drops read/upload holds.
DropLeasesOf(S) == [k \in Keys |-> IF lease[k] \in S THEN None ELSE lease[k]]
DropRunState(S) ==
  [k \in Keys |-> IF lease[k] \in S /\ run_state[k] = "running" THEN "runnable" ELSE run_state[k]]
BumpEpochOf(S) ==
  [k \in Keys |-> epoch[k] + IF lease[k] \in S THEN 1 ELSE 0]
DroppedCount(S) ==
  [k \in Keys |-> drops[k] + IF lease[k] \in S THEN 1 ELSE 0]
ReopenedCount(S) ==
  [k \in Keys |-> [s \in Steps |->
     reopens[k][s] + IF lease[k] \in S /\ step_state[k][s] # "completed" THEN 1 ELSE 0]]
DropReadHoldsOf(S) == {h \in read_holds : h[1] \notin S}
DropUploadHoldsOf(S) == [c \in Clients |-> IF c \in S THEN None ELSE upload_holds[c]]

\* All objects currently referenced by surviving index rows, open step logs, or live holds.
ReferencedObjects ==
  ({actions[k] : k \in Keys} \ {None})
  \cup ({step_val[k][s] : k \in Keys, s \in Steps} \ {None})
  \cup {h[2] : h \in read_holds}
  \cup ({upload_holds[c] : c \in Clients} \ {None})

-----------------------------------------------------------------------------
\* CLAIM key owner.
\* - Hit (published): atomically takes owner pin AND connection-scoped read_hold.
\* - Cancelled: caller observes cancellation immediately.
\* - Free (empty/runnable): grants single-flight lease with epoch' = epoch + 1.
\* - Busy (running/suspended): caller waits and polls again.
Claim(c) ==
  LET k == key[c] IN
  /\ c \notin Awaiters
  /\ pc[c] \in {"idle", "waiting"} /\ conn[c]
  /\ IF run_state[k] = "published"
       THEN /\ pins' = pins \cup {<<owner[c], k>>}
            /\ read_holds' = read_holds \cup {<<c, actions[k]>>}
            /\ want' = [want EXCEPT ![c] = actions[k]]
            /\ pc' = [pc EXCEPT ![c] = "fetching"]
            /\ pin_intact' = [pin_intact EXCEPT ![c] = TRUE]
            /\ UNCHANGED <<run_state, lease, epoch, held_epoch, cur_step, seen>>
       ELSE IF run_state[k] = "cancelled"
         THEN /\ pc' = [pc EXCEPT ![c] = "cancelled"]
              /\ UNCHANGED <<run_state, lease, epoch, pins, read_holds,
                             held_epoch, cur_step, seen, want, pin_intact>>
         ELSE IF run_state[k] \in {"empty", "runnable"} /\ lease[k] = None
           THEN /\ run_state' = [run_state EXCEPT ![k] = "running"]
                /\ lease' = [lease EXCEPT ![k] = c]
                /\ epoch' = [epoch EXCEPT ![k] = @ + 1]
                /\ held_epoch' = [held_epoch EXCEPT ![c] = epoch[k] + 1]
                /\ cur_step' = [cur_step EXCEPT ![c] = 1]
                /\ seen' = [seen EXCEPT ![c] = EmptyStepVal]
                /\ pc' = [pc EXCEPT ![c] = IF MaxSteps = 0 THEN "computing" ELSE "stepping"]
                /\ UNCHANGED <<pins, read_holds, want, pin_intact>>
           ELSE /\ pc' = [pc EXCEPT ![c] = "waiting"]
                /\ UNCHANGED <<run_state, lease, epoch, pins, read_holds,
                               held_epoch, cur_step, seen, want, pin_intact>>
  /\ UNCHANGED <<actions, committed, upload_holds, conn, key, owner, result,
                 delivered, step_state, step_val, effects, reopens,
                 computes, drops, blips, gcs, suspends, cancels>>

\* AWAIT key owner. Never takes a lease: observes published (with read_hold + pin),
\* observes cancelled, or waits.
Await(c) ==
  LET k == key[c] IN
  /\ c \in Awaiters
  /\ pc[c] \in {"idle", "waiting"} /\ conn[c]
  /\ IF run_state[k] = "published"
       THEN /\ pins' = pins \cup {<<owner[c], k>>}
            /\ read_holds' = read_holds \cup {<<c, actions[k]>>}
            /\ want' = [want EXCEPT ![c] = actions[k]]
            /\ pc' = [pc EXCEPT ![c] = "fetching"]
            /\ pin_intact' = [pin_intact EXCEPT ![c] = TRUE]
       ELSE IF run_state[k] = "cancelled"
         THEN /\ pc' = [pc EXCEPT ![c] = "cancelled"]
              /\ UNCHANGED <<pins, read_holds, want, pin_intact>>
         ELSE /\ pc' = [pc EXCEPT ![c] = "waiting"]
              /\ UNCHANGED <<pins, read_holds, want, pin_intact>>
  /\ UNCHANGED <<run_state, actions, committed, lease, epoch, upload_holds,
                 conn, key, owner, held_epoch, result, delivered, stepvars,
                 computes, drops, blips, gcs, suspends, cancels>>

\* STEP_BEGIN key seq epoch.
\* Requires active lease AND matching epoch.
\* - Completed step: replays step_val[k][s] without executing Effect.
\* - None/Started step: records "started" intent before running Effect.
\* - Stale epoch / lost lease / terminal run: returns client to "idle".
StepBegin(c) ==
  LET k == key[c]
      s == cur_step[c]
  IN
  /\ pc[c] = "stepping" /\ conn[c] /\ s <= MaxSteps
  /\ IF run_state[k] # "running" \/ lease[k] # c \/ held_epoch[c] # epoch[k]
       THEN /\ pc' = [pc EXCEPT ![c] = "idle"]
            /\ held_epoch' = [held_epoch EXCEPT ![c] = 0]
            /\ UNCHANGED <<step_state, cur_step, seen>>
       ELSE IF step_state[k][s] = "completed"
         THEN /\ seen' = [seen EXCEPT ![c][s] = step_val[k][s]]
              /\ cur_step' = [cur_step EXCEPT ![c] = s + 1]
              /\ pc' = [pc EXCEPT ![c] = IF s = MaxSteps THEN "computing" ELSE "stepping"]
              /\ UNCHANGED <<step_state, held_epoch>>
         ELSE /\ step_state' = [step_state EXCEPT ![k][s] = "started"]
              /\ pc' = [pc EXCEPT ![c] = "effect"]
              /\ UNCHANGED <<held_epoch, cur_step, seen>>
  /\ UNCHANGED <<run_state, actions, committed, lease, epoch, pins, read_holds,
                 upload_holds, conn, key, owner, result, want, delivered,
                 step_val, effects, reopens, ghostvars>>

\* Client executes step s's side effect (needs no connection).
Effect(c) ==
  LET k == key[c]
      s == cur_step[c]
  IN
  /\ pc[c] = "effect" /\ s <= MaxSteps
  /\ \E o \in Objects : seen' = [seen EXCEPT ![c][s] = o]
  /\ effects' = [effects EXCEPT ![k][s] = @ + 1]
  /\ pc' = [pc EXCEPT ![c] = "step_commit"]
  /\ UNCHANGED <<ctrlvars, conn, key, owner, held_epoch, result, want, delivered,
                 step_state, step_val, cur_step, reopens, ghostvars>>

\* STEP_RECORD key seq epoch value (uploads step artifact and commits event atomically).
\* Fenced strictly on run_state = "running", lease = c, held_epoch = epoch, and
\* put-if-absent on step_state[k][s] # "completed".
StepCommit(c) ==
  LET k == key[c]
      s == cur_step[c]
  IN
  /\ pc[c] = "step_commit" /\ conn[c] /\ s <= MaxSteps
  /\ IF run_state[k] # "running" \/ lease[k] # c \/ held_epoch[c] # epoch[k]
       THEN /\ pc' = [pc EXCEPT ![c] = "idle"]
            /\ held_epoch' = [held_epoch EXCEPT ![c] = 0]
            /\ UNCHANGED <<committed, step_state, step_val, cur_step, seen>>
       ELSE IF step_state[k][s] = "completed"
         THEN /\ seen' = [seen EXCEPT ![c][s] = step_val[k][s]]
              /\ cur_step' = [cur_step EXCEPT ![c] = s + 1]
              /\ pc' = [pc EXCEPT ![c] = IF s = MaxSteps THEN "computing" ELSE "stepping"]
              /\ UNCHANGED <<committed, step_state, step_val, held_epoch>>
         ELSE /\ committed' = committed \cup {seen[c][s]}
              /\ step_state' = [step_state EXCEPT ![k][s] = "completed"]
              /\ step_val' = [step_val EXCEPT ![k][s] = seen[c][s]]
              /\ cur_step' = [cur_step EXCEPT ![c] = s + 1]
              /\ pc' = [pc EXCEPT ![c] = IF s = MaxSteps THEN "computing" ELSE "stepping"]
              /\ UNCHANGED <<held_epoch, seen>>
  /\ UNCHANGED <<run_state, actions, lease, epoch, pins, read_holds, upload_holds,
                 conn, key, owner, result, want, delivered, effects, reopens, ghostvars>>

\* SUSPEND key epoch (tarshare_sleep / tarshare_wait_signal):
\* Fenced on active lease + matching epoch. Releases lease cleanly so workers
\* do not deadlock while the run waits for Wake.
Suspend(c) ==
  LET k == key[c] IN
  /\ suspends < MaxSuspends
  /\ pc[c] = "stepping" /\ conn[c]
  /\ run_state[k] = "running" /\ lease[k] = c /\ held_epoch[c] = epoch[k]
  /\ run_state' = [run_state EXCEPT ![k] = "suspended"]
  /\ lease' = [lease EXCEPT ![k] = None]
  /\ epoch' = [epoch EXCEPT ![k] = @ + 1]
  /\ held_epoch' = [held_epoch EXCEPT ![c] = 0]
  /\ pc' = [pc EXCEPT ![c] = "waiting"]
  /\ suspends' = suspends + 1
  /\ drops' = [drops EXCEPT ![k] = @ + 1]
  /\ reopens' = [reopens EXCEPT ![k] =
       [s \in Steps |-> @[s] + IF step_state[k][s] # "completed" THEN 1 ELSE 0]]
  /\ UNCHANGED <<actions, committed, pins, read_holds, upload_holds, conn, key,
                 owner, result, want, delivered, step_state, step_val, cur_step,
                 seen, effects, computes, pin_intact, blips, gcs, cancels>>

\* WAKE key (timer fires or tarshare_signal arrives): suspended -> runnable.
Wake(k) ==
  /\ run_state[k] = "suspended"
  /\ run_state' = [run_state EXCEPT ![k] = "runnable"]
  /\ UNCHANGED <<actions, committed, lease, epoch, pins, read_holds, upload_holds,
                 clientvars, stepvars, ghostvars>>

\* Client finishes final command computation after all steps complete.
Compute(c) ==
  /\ pc[c] = "computing"
  /\ \E o \in Objects : result' = [result EXCEPT ![c] = o]
  /\ computes' = [computes EXCEPT ![key[c]] = @ + 1]
  /\ pc' = [pc EXCEPT ![c] = "computed"]
  /\ UNCHANGED <<ctrlvars, conn, key, owner, held_epoch, want, delivered,
                 stepvars, drops, pin_intact, blips, gcs, suspends, cancels>>

\* UPLOAD_BEGIN: skip if committed (taking upload_hold so GCSweep cannot race
\* before Publish!), otherwise stage in upload_holds.
Upload(c) ==
  /\ pc[c] = "computed" /\ conn[c]
  /\ IF result[c] \in committed
       THEN /\ upload_holds' = [upload_holds EXCEPT ![c] = result[c]]
            /\ pc' = [pc EXCEPT ![c] = "uploaded"]
       ELSE /\ upload_holds' = [upload_holds EXCEPT ![c] = result[c]]
            /\ pc' = [pc EXCEPT ![c] = "uploading"]
  /\ UNCHANGED <<run_state, actions, committed, lease, epoch, pins, read_holds,
                 conn, key, owner, held_epoch, result, want, delivered,
                 stepvars, ghostvars>>

\* UPLOAD_END: verify and commit artifact while retaining upload_hold until Publish.
PutEnd(c) ==
  /\ pc[c] = "uploading" /\ conn[c]
  /\ IF upload_holds[c] = None
       THEN /\ pc' = [pc EXCEPT ![c] = "computed"]
            /\ UNCHANGED committed
       ELSE /\ committed' = committed \cup {upload_holds[c]}
            /\ pc' = [pc EXCEPT ![c] = "uploaded"]
  /\ UNCHANGED <<run_state, actions, lease, epoch, pins, read_holds, upload_holds,
                 conn, key, owner, held_epoch, result, want, delivered,
                 stepvars, ghostvars>>

\* PUBLISH key object epoch owner.
\* - Refused if object is missing from committed (re-upload).
\* - If run was cancelled, caller observes cancelled and drops upload_hold.
\* - Put-if-absent: if already published, keeps winner, takes pin + read_hold,
\*   and sends caller to fetch winner; otherwise publishes result[c], clears
\*   lease and step log, drops upload_hold, and marks caller done.
Publish(c) ==
  LET k == key[c] IN
  /\ pc[c] = "uploaded" /\ conn[c]
  /\ IF run_state[k] = "cancelled"
       THEN /\ upload_holds' = [upload_holds EXCEPT ![c] = None]
            /\ held_epoch' = [held_epoch EXCEPT ![c] = 0]
            /\ pc' = [pc EXCEPT ![c] = "cancelled"]
            /\ UNCHANGED <<run_state, actions, lease, epoch, pins, read_holds,
                           want, delivered, step_state, step_val, seen, pin_intact>>
       ELSE IF run_state[k] = "published"
         THEN /\ pins' = pins \cup {<<owner[c], k>>}
              /\ read_holds' = read_holds \cup {<<c, actions[k]>>}
              /\ upload_holds' = [upload_holds EXCEPT ![c] = None]
              /\ held_epoch' = [held_epoch EXCEPT ![c] = 0]
              /\ want' = [want EXCEPT ![c] = actions[k]]
              /\ pc' = [pc EXCEPT ![c] = "fetching"]
              /\ pin_intact' = [pin_intact EXCEPT ![c] = TRUE]
              /\ UNCHANGED <<run_state, actions, lease, epoch, delivered,
                             step_state, step_val, seen>>
         ELSE IF result[c] \notin committed
           THEN /\ upload_holds' = [upload_holds EXCEPT ![c] = None]
                /\ pc' = [pc EXCEPT ![c] = "computed"]
                /\ UNCHANGED <<run_state, actions, lease, epoch, pins, read_holds,
                               held_epoch, want, delivered, step_state, step_val, seen, pin_intact>>
           ELSE IF lease[k] # c \/ held_epoch[c] # epoch[k]
             THEN /\ upload_holds' = [upload_holds EXCEPT ![c] = None]
                  /\ held_epoch' = [held_epoch EXCEPT ![c] = 0]
                  /\ pc' = [pc EXCEPT ![c] = "idle"]
                  /\ UNCHANGED <<run_state, actions, lease, epoch, pins, read_holds,
                                 want, delivered, step_state, step_val, seen, pin_intact>>
             ELSE /\ run_state' = [run_state EXCEPT ![k] = "published"]
                  /\ actions' = [actions EXCEPT ![k] = result[c]]
                  /\ pins' = pins \cup {<<owner[c], k>>}
                  /\ lease' = [lease EXCEPT ![k] = None]
                  /\ epoch' = [epoch EXCEPT ![k] = @ + 1]
                  /\ step_state' = [step_state EXCEPT ![k] = EmptyStepState]
                  /\ step_val' = [step_val EXCEPT ![k] = EmptyStepVal]
                  /\ upload_holds' = [upload_holds EXCEPT ![c] = None]
                  /\ held_epoch' = [held_epoch EXCEPT ![c] = 0]
                  /\ seen' = [seen EXCEPT ![c] = EmptyStepVal]
                  /\ delivered' = [delivered EXCEPT ![c] = result[c]]
                  /\ pc' = [pc EXCEPT ![c] = "done"]
                  /\ pin_intact' = [pin_intact EXCEPT ![c] = TRUE]
                  /\ UNCHANGED <<read_holds, want>>
  /\ UNCHANGED <<committed, conn, key, owner, result, cur_step, effects, reopens,
                 computes, drops, blips, gcs, suspends, cancels>>

\* FETCH: if client still holds its connection-scoped read_hold, download succeeds
\* (FetchSafe guarantees want[c] \in committed) and releases the read_hold.
\* If a blip dropped the read_hold, client retries Claim/Await from "idle".
Fetch(c) ==
  /\ pc[c] = "fetching" /\ conn[c]
  /\ IF <<c, want[c]>> \in read_holds
       THEN /\ delivered' = [delivered EXCEPT ![c] = want[c]]
            /\ read_holds' = read_holds \ {<<c, want[c]>>}
            /\ pc' = [pc EXCEPT ![c] = "done"]
       ELSE /\ pc' = [pc EXCEPT ![c] = "idle"]
            /\ UNCHANGED <<delivered, read_holds>>
  /\ UNCHANGED <<run_state, actions, committed, lease, epoch, pins, upload_holds,
                 conn, key, owner, held_epoch, result, want, stepvars, ghostvars>>

-----------------------------------------------------------------------------
\* External cancel, failures, reconnect, owner release, and two-phase GC.

Cancel(k) ==
  /\ cancels < MaxCancels
  /\ run_state[k] \in {"runnable", "running", "suspended"}
  /\ run_state' = [run_state EXCEPT ![k] = "cancelled"]
  /\ lease' = [lease EXCEPT ![k] = None]
  /\ epoch' = [epoch EXCEPT ![k] = @ + 1]
  /\ cancels' = cancels + 1
  /\ UNCHANGED <<actions, committed, pins, read_holds, upload_holds, clientvars,
                 stepvars, computes, drops, pin_intact, blips, gcs, suspends>>

Crash(c) ==
  /\ pc[c] \notin Finished
  /\ pc' = [pc EXCEPT ![c] = "crashed"]
  /\ conn' = [conn EXCEPT ![c] = FALSE]
  /\ run_state' = DropRunState({c})
  /\ lease' = DropLeasesOf({c})
  /\ epoch' = BumpEpochOf({c})
  /\ read_holds' = DropReadHoldsOf({c})
  /\ upload_holds' = DropUploadHoldsOf({c})
  /\ drops' = DroppedCount({c})
  /\ reopens' = ReopenedCount({c})
  /\ UNCHANGED <<actions, committed, pins, key, owner, held_epoch, result, want,
                 delivered, step_state, step_val, cur_step, seen, effects,
                 computes, pin_intact, blips, gcs, suspends, cancels>>

Blip(c) ==
  /\ conn[c] /\ pc[c] \notin Finished /\ blips < MaxBlips
  /\ conn' = [conn EXCEPT ![c] = FALSE]
  /\ run_state' = DropRunState({c})
  /\ lease' = DropLeasesOf({c})
  /\ epoch' = BumpEpochOf({c})
  /\ read_holds' = DropReadHoldsOf({c})
  /\ upload_holds' = DropUploadHoldsOf({c})
  /\ drops' = DroppedCount({c})
  /\ reopens' = ReopenedCount({c})
  /\ blips' = blips + 1
  /\ UNCHANGED <<actions, committed, pins, pc, key, owner, held_epoch, result,
                 want, delivered, step_state, step_val, cur_step, seen, effects,
                 computes, pin_intact, gcs, suspends, cancels>>

ServerRestart ==
  /\ blips < MaxBlips
  /\ conn' = [c \in Clients |-> FALSE]
  /\ run_state' = DropRunState(Clients)
  /\ lease' = DropLeasesOf(Clients)
  /\ epoch' = BumpEpochOf(Clients)
  /\ read_holds' = {}
  /\ upload_holds' = [c \in Clients |-> None]
  /\ drops' = DroppedCount(Clients)
  /\ reopens' = ReopenedCount(Clients)
  /\ blips' = blips + 1
  /\ UNCHANGED <<actions, committed, pins, pc, key, owner, held_epoch, result,
                 want, delivered, step_state, step_val, cur_step, seen, effects,
                 computes, pin_intact, gcs, suspends, cancels>>

Reconnect(c) ==
  /\ ~conn[c] /\ pc[c] \notin Finished
  /\ conn' = [conn EXCEPT ![c] = TRUE]
  /\ UNCHANGED <<ctrlvars, pc, key, owner, held_epoch, result, want, delivered,
                 stepvars, ghostvars>>

\* RELEASE owner: can happen ANY TIME an owner has pins (even while ANOTHER
\* client sharing that owner is in "fetching" — read_holds still protects it!).
Release(o) ==
  /\ \E p \in pins : p[1] = o
  /\ pins' = {p \in pins : p[1] # o}
  /\ pin_intact' = [c \in Clients |-> IF owner[c] = o THEN FALSE ELSE pin_intact[c]]
  /\ UNCHANGED <<run_state, actions, committed, lease, epoch, read_holds,
                 upload_holds, clientvars, stepvars,
                 computes, drops, blips, gcs, suspends, cancels>>

\* Two-phase non-quiescent GC:
\* Phase 1 (GCIndex): evict unpinned published runs and clean cancelled event logs.
\* Does NOT delete committed objects yet!
GCIndex ==
  LET kept == {k \in Keys : \E p \in pins : p[2] = k}
      evict_pub(k) == run_state[k] = "published" /\ k \notin kept
  IN
  /\ gcs < MaxGC
  /\ run_state' = [k \in Keys |-> IF evict_pub(k) THEN "empty" ELSE run_state[k]]
  /\ actions' = [k \in Keys |-> IF evict_pub(k) THEN None ELSE actions[k]]
  /\ step_state' = [k \in Keys |-> IF run_state[k] = "cancelled" THEN EmptyStepState ELSE step_state[k]]
  /\ step_val' = [k \in Keys |-> IF run_state[k] = "cancelled" THEN EmptyStepVal ELSE step_val[k]]
  /\ drops' = [k \in Keys |-> drops[k] + IF evict_pub(k) THEN 1 ELSE 0]
  /\ reopens' = [k \in Keys |-> [s \in Steps |-> reopens[k][s] + IF evict_pub(k) THEN 1 ELSE 0]]
  /\ gcs' = gcs + 1
  /\ UNCHANGED <<committed, lease, epoch, pins, read_holds, upload_holds,
                 clientvars, cur_step, seen, effects, computes, pin_intact, blips, suspends, cancels>>

\* Phase 2 (GCSweep): delete unreferenced objects from CAS (ducknng_obj_delete),
\* keeping everything referenced by published runs, open step logs, read_holds,
\* or upload_holds.
GCSweep ==
  /\ gcs < MaxGC
  /\ committed' = committed \cap ReferencedObjects
  /\ gcs' = gcs + 1
  /\ UNCHANGED <<run_state, actions, lease, epoch, pins, read_holds, upload_holds,
                 clientvars, stepvars, computes, drops, pin_intact, blips, suspends, cancels>>

Workers == Clients \ Awaiters
Terminated == \A c \in Workers : pc[c] \in Finished

Next ==
  \/ \E c \in Clients :
       \/ Claim(c) \/ Await(c) \/ StepBegin(c) \/ Effect(c) \/ StepCommit(c)
       \/ Suspend(c) \/ Compute(c) \/ Upload(c) \/ PutEnd(c) \/ Publish(c)
       \/ Fetch(c) \/ Crash(c) \/ Blip(c) \/ Reconnect(c)
  \/ \E k \in Keys : Wake(k) \/ Cancel(k)
  \/ \E o \in Owners : Release(o)
  \/ ServerRestart
  \/ GCIndex
  \/ GCSweep
  \/ (Terminated /\ UNCHANGED vars)

Fairness ==
  /\ \A c \in Clients :
       /\ WF_vars(Claim(c)) /\ WF_vars(Await(c)) /\ WF_vars(StepBegin(c))
       /\ WF_vars(Effect(c)) /\ WF_vars(StepCommit(c))
       /\ WF_vars(Compute(c)) /\ WF_vars(Upload(c))
       /\ WF_vars(PutEnd(c)) /\ WF_vars(Publish(c)) /\ WF_vars(Fetch(c))
       /\ WF_vars(Reconnect(c))
  /\ \A k \in Keys : WF_vars(Wake(k))

Spec == Init /\ [][Next]_vars /\ Fairness

-----------------------------------------------------------------------------
\* Safety Invariants.

ActionsHaveObjects ==
  \A k \in Keys : actions[k] # None => actions[k] \in committed

StepArtifactsHaveObjects ==
  \A k \in Keys, s \in Steps :
    (step_state[k][s] = "completed" /\ step_val[k][s] # None) => step_val[k][s] \in committed

PinsHold ==
  \A p \in pins : run_state[p[2]] = "published" /\ actions[p[2]] # None

\* Connection-scoped read_holds protect in-flight fetches EVEN IF the client's
\* shared retention owner releases its pin concurrently!
FetchSafe ==
  \A c \in Clients :
    (pc[c] = "fetching" /\ <<c, want[c]>> \in read_holds) => want[c] \in committed

OneResult ==
  \A c \in Clients :
    (delivered[c] # None /\ pin_intact[c]) => delivered[c] = actions[key[c]]

LeaseOnLiveConnection ==
  \A k \in Keys :
    lease[k] # None =>
      /\ run_state[k] = "running"
      /\ conn[lease[k]]
      /\ pc[lease[k]] \notin Finished
      /\ held_epoch[lease[k]] = epoch[k]

EpochFencing ==
  \A c1, c2 \in Clients :
    (c1 # c2 /\ key[c1] = key[c2] /\ held_epoch[c1] # 0 /\ held_epoch[c1] = epoch[key[c1]])
      => held_epoch[c2] # epoch[key[c2]]

OpenOrPublished ==
  \A k \in Keys :
    /\ (run_state[k] = "published" =>
          actions[k] # None /\ lease[k] = None /\ step_state[k] = EmptyStepState)
    /\ (run_state[k] # "published" => actions[k] = None)
    /\ (run_state[k] \in {"empty", "suspended", "cancelled"} => lease[k] = None)

StepAgreement ==
  \A c \in Clients, s \in Steps :
    (lease[key[c]] = c /\ held_epoch[c] = epoch[key[c]]
     /\ seen[c][s] # None /\ ~(pc[c] = "step_commit" /\ cur_step[c] = s))
      => (step_state[key[c]][s] = "completed" /\ seen[c][s] = step_val[key[c]][s])

SingleFlight ==
  \A k \in Keys : computes[k] <= 1 + drops[k]

EffectOnce ==
  \A k \in Keys, s \in Steps : effects[k][s] <= 1 + reopens[k][s]

Safety ==
  /\ TypeOK /\ ActionsHaveObjects /\ StepArtifactsHaveObjects /\ PinsHold
  /\ FetchSafe /\ OneResult /\ LeaseOnLiveConnection /\ EpochFencing
  /\ OpenOrPublished /\ StepAgreement /\ SingleFlight /\ EffectOnce

\* Liveness.
Completes == <>Terminated
AwaitersServed ==
  \A c \in Awaiters :
    <>[](run_state[key[c]] \in {"published", "cancelled"}) => <>(pc[c] \in Finished)
=============================================================================
