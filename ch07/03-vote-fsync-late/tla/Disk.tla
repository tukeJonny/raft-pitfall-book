-------------------------------- MODULE Disk --------------------------------
EXTENDS Commit

VARIABLE disk

dvars == <<vars, disk>>

DiskInit == Init /\ disk = [i \in Server |-> [term |-> 0, vote |-> Nil, log |-> <<>>]]

Sync(i) ==
    /\ disk' = [disk EXCEPT ![i] = [term |-> currentTerm[i], vote |-> votedFor[i], log |-> log[i]]]
    /\ UNCHANGED vars

PowerCut(i) ==
    /\ state' = [state EXCEPT ![i] = "Follower"]
    /\ votesGranted' = [votesGranted EXCEPT ![i] = {}]
    /\ nextIndex' = [nextIndex EXCEPT ![i] = [j \in Server |-> 1]]
    /\ matchIndex' = [matchIndex EXCEPT ![i] = [j \in Server |-> 0]]
    /\ commitIndex' = [commitIndex EXCEPT ![i] = 0]
    /\ currentTerm' = [currentTerm EXCEPT ![i] = disk[i].term]
    /\ votedFor' = [votedFor EXCEPT ![i] = disk[i].vote]
    /\ log' = [log EXCEPT ![i] = disk[i].log]
    /\ UNCHANGED <<committed, messages, disk>>

Step ==
    /\ Next
    /\ disk' = [i \in Server |->
                  IF currentTerm'[i] # currentTerm[i] \/ votedFor'[i] # votedFor[i]
                  THEN [term |-> currentTerm'[i], vote |-> votedFor'[i], log |-> log'[i]]
                  ELSE disk[i]]

DiskNext == Step \/ \E i \in Server : Sync(i) \/ PowerCut(i)

DiskSpec == DiskInit /\ [][DiskNext]_dvars
=============================================================================
