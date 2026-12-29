-------------------------------- MODULE Disk --------------------------------
EXTENDS Commit

Restart(i) ==
    /\ state' = [state EXCEPT ![i] = "Follower"]
    /\ votesGranted' = [votesGranted EXCEPT ![i] = {}]
    /\ nextIndex' = [nextIndex EXCEPT ![i] = [j \in Server |-> 1]]
    /\ matchIndex' = [matchIndex EXCEPT ![i] = [j \in Server |-> 0]]
    /\ commitIndex' = [commitIndex EXCEPT ![i] = 0]
    /\ UNCHANGED <<currentTerm, votedFor, log, committed, messages>>

DiskNext == Next \/ \E i \in Server : Restart(i)

DiskSpec == Init /\ [][DiskNext]_vars
=============================================================================
