-------------------------- MODULE PublicationTrace --------------------------
(* Whether an execution of the real code is a behaviour of Publication. "beacon" is the newest       *)
(* revision that the data file names, "head" what the session of the process answers. Readers begin   *)
(* on their own thread at each step of a commit; "p2" is another process.                             *)
EXTENDS Publication, Sequences, Json, IOUtils

Log == ndJsonDeserialize(IOEnv.TRACE)
VARIABLES l, act
tvars == <<vars, l, act>>
S == Log[l].event.state
P == "p1"

Refused == Log[l].event.name = "OpenRefused"
Checked == /\ cached' = S.beacon
           /\ S.head >= 0 /\ S.who \in Procs /\ ~Refused => head'[S.who] = S.head
           /\ S.head >= 0 /\ S.who \in Readers => head'[P] = S.head
Is(name, A) == A /\ act' = name
At(B) == B /\ UNCHANGED vars /\ act' = "-"
E(event, B) == l <= Len(Log) /\ Log[l].event.name = event /\ l' = l + 1 /\ B /\ Checked

Observed ==
  \/ E("Opened", Is("OpenDb", OpenDb(S.who)))
  \/ E("OpenRefused", At(owner \notin {"none", S.who}))
  \/ E("Staged", Is("Stage", Stage(P)))
  \/ E("Beacon", Is("Beacons", Beacons(P)))
  \/ E("Forced", Is("Force", Force(P)))
  \/ E("Published", Is("Publish", Publish(S.who)))
  \/ E("CloseStart", Is("CloseStart", CloseStart(P)))
  \/ E("SessionClosed", Is("CloseStorage", CloseStorage(P)))
  \/ E("Unlocked", Is("Unlock", Unlock(S.who)))
  \/ E("AskNewest", Is("AskNewest", AskNewest(S.who, P) /\ rd'[S.who].asked = S.value))
  \/ E("AskOlder", Is("AskOlder", AskOlder(S.who, P) /\ rd'[S.who].asked = S.value))
  \/ E("AskTime", Is("AskTimeHead", AskTimeHead(S.who, P)))
  \/ E("Created", Is("Create", Create(S.who) /\ rd'[S.who].pc = "register"))
  \/ E("Reads", At(rd[S.who].pc = "open" /\ rd[S.who].rev = S.value))
  \/ E("ClosedUnder", At(rd[S.who].pc = "closed"))
  \/ E("Refused", At(rd[S.who].pc = "refused"))
  \/ E("End", Is("End", End(S.who)))
Silent ==
  /\ l <= Len(Log) /\ l' = l
  /\ \/ \E t \in Readers : \/ Is("AskTimeIndex", AskTimeIndex(t)) \/ Is("Check", Check(t))
                           \/ Is("Create", Create(t)) \/ Is("Register", Register(t))
     \/ \E p \in Procs : Is("CloseReaders", CloseReaders(p))
     \* The second process reports the end of its commit and of its close only.
     \/ (S.who = "p2" /\ Log[l].event.name = "Published"
         /\ (Is("Stage", Stage("p2")) \/ Is("Beacons", Beacons("p2")) \/ Is("Force", Force("p2"))))
     \/ (S.who = "p2" /\ Log[l].event.name = "Unlocked"
         /\ (Is("CloseStart", CloseStart("p2")) \/ Is("CloseStorage", CloseStorage("p2"))))
TSpec == Init /\ l = 1 /\ act = "-" /\ TLCSet(1, 1) /\ [][Observed \/ Silent]_tvars

Unexplained == l <= Len(Log)
Reached == TLCSet(1, IF l > TLCGet(1) THEN l ELSE TLCGet(1))
Report == PrintT(<<"explained", TLCGet(1) - 1, "of", Len(Log), IF TLCGet(1) <= Len(Log) THEN Log[TLCGet(1)].event.name ELSE "">>)
Shown == [act |-> act, l |-> l]
=============================================================================
