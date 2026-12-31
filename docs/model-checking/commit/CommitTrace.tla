----------------------------- MODULE CommitTrace -----------------------------
(* Whether an execution of the real code is a behaviour of Commit. One line of the trace is one     *)
(* write, force or cut of the two files, or one call of the program. The state in it was read from   *)
(* the files with the reader of the product: "cache" as a process sees them, "disk" as the device    *)
(* holds them when it stored nothing beyond the completed forces.                                    *)
EXTENDS Commit, Json, IOUtils

Log == ndJsonDeserialize(IOEnv.TRACE)
VARIABLES l, act
tvars == <<vars, l, act>>

Down(x) == IF x < 0 THEN -1 ELSE x
\* Revisions 0..MaxRev and ring entries 0..RingCap-1 are sequences in the trace.
Same(f, i) ==
  /\ f.bc["P"] = i.P /\ f.bc["S"] = i.S
  /\ \A x \in Idx : f.pd[<<"P", x>>] = i.ringP[x + 1] /\ f.pd[<<"S", x>>] = i.ringS[x + 1]
  /\ \A r \in Rev : /\ Down(f.rc[r]) = i.rec[r + 1]
                    /\ (IF Readable(f, r) THEN Record(f, r) ELSE -1) = i.whole[r + 1]
Checked(s) == Same(cache', s.cache) /\ Same(disk', s.disk) /\ marker'.c = s.marker

Is(name, A) == /\ A /\ act' = name
E(event, B) ==
  /\ l <= Len(Log) /\ Log[l].event.name = event /\ l' = l + 1
  /\ B /\ Checked(Log[l].event.state)
Stutter(name) == UNCHANGED vars /\ act' = name

Observed ==
  \/ E("Open", Is("Open", Open) /\ head' = Log[l].event.state.head)
  \/ E("Record", Is("WriteRecord", WriteRecord) \/ Is("RecoverRecord", RecoverRecord))
  \/ E("Extend", Stutter("-"))          \* zeros behind the last record; Extend is the force after them
  \/ E("ExtendData", Stutter("-"))      \* zeros behind the last page
  \/ E("Superblock", Stutter("-"))      \* recovery writes it again with the records; its bytes never change
  \/ E("Pages", Is("Pages", Pages))
  \/ E("Ring", Is("RingToSlots", RingToSlots))
  \/ E("SlotS", Is("Secondary", Secondary) \/ Is("TruncSecondary", TruncSecondary) \/ Is("Align", Align) \/ Is("TruncAlign", TruncAlign)
                \/ Is("RecoverOther", RecoverOther) \/ Is("RecoverSource", RecoverSource))
  \/ E("SlotP", Is("Primary", Primary) \/ Is("TruncPrimary", TruncPrimary) \/ Is("Align", Align) \/ Is("TruncAlign", TruncAlign)
                \/ Is("RecoverOther", RecoverOther) \/ Is("RecoverSource", RecoverSource))
  \/ E("ForceData", Is("Barrier", Barrier) \/ Is("Acknowledge", Acknowledge) \/ Is("AlignForce", AlignForce)
                \/ Is("TruncAlignForce", TruncAlignForce)
                \/ Is("RecoverOtherForce", RecoverOtherForce) \/ Is("RecoverSourceForce", RecoverSourceForce)
                \/ Is("TruncBarrier", TruncBarrier) \/ Is("TruncForce", TruncForce)
                \/ Is("CloseForcesData", CloseForcesData)
                \/ (pc \in {"idle", "ready"} /\ dirty.pg \cup dirty.bc \cup dirty.pd = {} /\ Stutter("-")))
  \/ E("ForceRevs", Is("Extend", Extend) \/ (Evicts /\ Is("Stage", Stage)) \/ Is("ShadowForce", ShadowForce)
                \/ Is("RingInit", RingInit) \/ Is("TruncRevs", TruncRevs) \/ Is("CloseForcesRevs", CloseForcesRevs)
                \/ Is("RecoverRecordsForce", RecoverRecordsForce)
                \/ (pc \in {"idle", "ready"} /\ dirty.rc = {} /\ Stutter("-")))
  \/ E("CutData", Is("RecoverCutData", RecoverCutData) \/ Is("TruncCutData", TruncCutData))
  \/ E("CutRevs", Is("RecoverCutRevs", RecoverCutRevs) \/ Is("TruncCutRevs", TruncCutRevs))
  \/ E("Committed", (Is("Cleanup", Cleanup) \/ (pc = "ready" /\ Stutter("-"))) /\ head' = Log[l].event.state.head)
  \/ E("FailedForceData", Is("ForceFails", ForceFails))
  \/ E("FailedForceRevs", Is("RevForceFails", RevForceFails))
  \/ E("FailedRecord", Is("OrdinaryFailure", OrdinaryFailure))
  \/ E("CommitFailed", Stutter("-"))
  \/ E("Close", Is("Reopen", Reopen))
  \/ E("Stop", Is("Reopen", Reopen))
  \/ E("PowerFailure", Is("Crash", Crash))
\* Steps that change no file and that no call reports.
Silent ==
  /\ l <= Len(Log) /\ l' = l
  /\ \/ Is("RecoverStart", RecoverStart) \/ Is("Admit", Admit) \/ Is("Begin", Begin)
     \/ Is("Frontier", Frontier) \/ Is("TruncStart", TruncStart) \/ Is("EndWithoutCommit", EndWithoutCommit)
     \/ Is("EarlyPages", EarlyPages /\ UNCHANGED cache) \/ Is("RingInit", RingInit /\ UNCHANGED cache)
     \/ Is("Stage", Stage /\ ~Evicts) \/ Is("Cleanup", mem.need /\ Cleanup)
     \/ Is("TruncEnd", TruncEnd) \/ Is("RecoverNoRecords", RecoverNoRecords)
     \/ Is("RecoverCutRevs", RecoverCutRevs /\ UNCHANGED cache)  \* the file is short already

\* The store exists and is closed when the trace begins.
Begun == [Mem0 EXCEPT !.settled = FALSE]
TStart == /\ cache = Files0 /\ disk = Files0 /\ dirty = Clean /\ marker = [c |-> FALSE, d |-> FALSE]
          /\ mem = Begun /\ pc = "down" /\ rev = 0 /\ att = 0 /\ shadow = FALSE /\ src = "P" /\ target = 0
          /\ head = 0 /\ hist = <<0>> /\ doubt = "" /\ nAtt = 0 /\ nCrash = 0 /\ nFail = 0 /\ nTrunc = 0
          /\ l = 1 /\ act = "-" /\ TLCSet(1, 1)
TSpec == TStart /\ [][Observed \/ Silent]_tvars

\* TLC reports this as violated when the whole trace is explained.
Unexplained == l <= Len(Log)
\* How far the trace was explained, for a trace that is not a behaviour of the model.
Reached == TLCSet(1, IF l > TLCGet(1) THEN l ELSE TLCGet(1))
Report == PrintT(<<"explained", TLCGet(1) - 1, "of", Len(Log), IF TLCGet(1) <= Len(Log) THEN Log[TLCGet(1)].event.name ELSE "">>)
Shown == [act |-> act, l |-> l, pc |-> pc]
=============================================================================
