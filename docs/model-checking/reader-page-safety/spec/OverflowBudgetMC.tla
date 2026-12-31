--------------------------- MODULE OverflowBudgetMC ---------------------------
EXTENDS OverflowBudget
\* owners 1 and 2 share reference 1 (a combined page and a fragment); reference 2 has one owner
Shared == [o \in Owners |-> IF o = 1 THEN {1, 2} ELSE {1}]
===============================================================================
