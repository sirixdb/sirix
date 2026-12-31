---------------------------- MODULE TruncateTrace ----------------------------
(* Whether an execution of the real code is a behaviour of Truncate. After each event the root of    *)
(* every revision was read from the file past all caches ("file"), and looked up in the cache of the  *)
(* process without loading it ("roots"). The page cache is seen through the answers of the readers.  *)
EXTENDS Truncate, Json, IOUtils

Log == ndJsonDeserialize(IOEnv.TRACE)
VARIABLES l, act
tvars == <<vars, l, act>>
S == Log[l].event.state

Checked == /\ head' = S.head
           /\ \A x \in Rev : file'[x] = S.file[x + 1] /\ rootC'[inc'][x] = S.roots[x + 1]
Is(name, A) == A /\ act' = name
E(event, B) == l <= Len(Log) /\ Log[l].event.name = event /\ l' = l + 1 /\ B /\ Checked

Observed ==
  \/ E("Commit", Is("Commit", Commit))
  \/ E("Revert", Is("Revert", Revert))
  \/ E("Evict", Is("Evict", Evict))
  \/ E("TruncBeacons", Is("TruncBeacons", TruncBeacons))
  \/ E("Refused", Is("TruncRefused", TruncRefused) /\ target = S.value)
  \/ E("TruncCut", Is("TruncCut", TruncCut))
  \/ E("TruncClear", Is("TruncClear", TruncClear) /\ target = S.value)
  \/ E("Admit", Is("Admit", Admit(S.who)) /\ r'[S.who].rev = S.value)
  \/ E("RootRead", Is("Root", Root(S.who)) /\ r'[S.who].pc = "rootput" /\ r[S.who].rev = S.value)
  \/ E("PageRead", Is("Page", Page(S.who)) /\ r'[S.who].pc = "pageput")
  \/ E("Opened", UNCHANGED vars /\ act' = "-" /\ r[S.who].pc \in {"page", "pageput", "open"})
  \/ E("Answer", UNCHANGED vars /\ act' = "-"
                 /\ \/ r[S.who].pc = "open" /\ r[S.who].got = S.value
                    \/ r[S.who].pc \in {"error", "closed"} /\ S.value = -2)
  \/ E("Close", Is("Close", Close(S.who)) \/ (r[S.who].pc = "closed" /\ UNCHANGED vars /\ act' = "-"))
Silent ==
  /\ l <= Len(Log) /\ l' = l
  /\ \/ Is("TruncPublish", TruncPublish) \/ Is("TruncFence", TruncFence)
     \/ \E t \in Readers : \/ Is("Register", Register(t)) \/ Is("SessionCloses", SessionCloses(t))
                           \/ Is("Root", Root(t)) /\ r'[t].pc # "rootput"
                           \/ Is("RootPut", RootPut(t)) \/ Is("Page", Page(t)) \/ Is("PagePut", PagePut(t))
TSpec == Init /\ l = 1 /\ act = "-" /\ TLCSet(1, 1) /\ [][Observed \/ Silent]_tvars

Unexplained == l <= Len(Log)
Reached == TLCSet(1, IF l > TLCGet(1) THEN l ELSE TLCGet(1))
Report == PrintT(<<"explained", TLCGet(1) - 1, "of", Len(Log), IF TLCGet(1) <= Len(Log) THEN Log[TLCGet(1)].event.name ELSE "">>)
Shown == [act |-> act, l |-> l, wpc |-> wpc]
=============================================================================
