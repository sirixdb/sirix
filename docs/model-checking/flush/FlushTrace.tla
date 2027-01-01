------------------------------ MODULE FlushTrace ------------------------------
(* Whether an execution of the real code is a behaviour of Flush. The events come from the fault     *)
(* hook of the storage writer, from the thread factories and from the program; the state is read      *)
(* from the fields of the storage writer. The serializers report nothing, so their steps are silent.  *)
EXTENDS Flush, Sequences, Json, IOUtils

Log == ndJsonDeserialize(IOEnv.TRACE)
VARIABLES l, act
tvars == <<vars, l, act>>
S == Log[l].event.state

\* The next flush resets the state of the task before it is submitted.
Same(t) == t = S.task \/ (S.task = "idle" /\ t \in {"completed", "cancelled"})
Checked == permit' = S.permit /\ running' = S.running /\ Same(task')
Is(name, A) == Kept(A) /\ act' = name
E(event, B) == l <= Len(Log) /\ Log[l].event.name = event /\ l' = l + 1 /\ B /\ Checked

Observed ==
  \/ E("AcquireStart", Is("AcquireStart", AcquireStart))
  \/ E("CoordinatorFails", Is("Submit", Submit /\ f' = "cancel"))
  \/ E("CoordinatorDies", CoordinatorDies /\ act' = "CoordinatorDies")
  \/ E("Claim", Is("Claim", Claim))
  \/ E("Join", Is("Join", Join /\ ~failed'))
  \/ E("JoinFails", Is("Join", Join /\ failed'))
  \/ E("SerializerDies", Is("SerializerDies", SerializerDies))
  \/ E("OtherStarts", Is("OtherStarts", OtherStarts))
  \/ E("Reported", (Is("TimeOut", TimeOut) \/ Is("Cancel", Cancel) \/ Is("GivePermitBack", GivePermitBack)
                    \/ (f = "end" /\ UNCHANGED vars /\ act' = "-")))
  \/ E("Stands", Stand /\ act' = "Stand")
  \/ E("GoesOn", GoOn /\ act' = "GoOn")
  \/ E("Ended", Is("End", End))
  \/ E("EndRefused", UNCHANGED vars /\ act' = "-" /\ f = "end" /\ (running \/ window = "taken"))
Silent ==
  /\ l <= Len(Log) /\ l' = l
  /\ \/ Is("Submit", Submit /\ f' = "insert") \/ Is("Finish", Finish) \/ Is("SubmitWindow", SubmitWindow)
     \/ Is("TakeWindow", TakeWindow) \/ Is("DoWindow", DoWindow) \/ Is("FinishTask", FinishTask)
     \/ Is("TimeOut", TimeOut) \/ Is("GiveUp", GiveUp)
     \/ (CoordinatorReplaced /\ act' = "CoordinatorReplaced")
     \/ (failed /\ Is("AcquireStart", AcquireStart))
TSpec == Init /\ l = 1 /\ act = "-" /\ TLCSet(1, 1) /\ [][Observed \/ Silent]_tvars

Unexplained == l <= Len(Log)
Reached == TLCSet(1, IF l > TLCGet(1) THEN l ELSE TLCGet(1))
Report == PrintT(<<"explained", TLCGet(1) - 1, "of", Len(Log), IF TLCGet(1) <= Len(Log) THEN Log[TLCGet(1)].event.name ELSE "">>)
Shown == [act |-> act, l |-> l, f |-> f, c |-> c]
=============================================================================
