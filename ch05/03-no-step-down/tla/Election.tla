------------------------------ MODULE Election ------------------------------
EXTENDS Naturals, FiniteSets, TLC

CONSTANTS Server,
          MaxTerm,
          MaxMsgsAtTimeout,
          Nil

VARIABLES currentTerm,
          state,
          votedFor,
          votesGranted,
          messages

vars == <<currentTerm, state, votedFor, votesGranted, messages>>

RequestVoteMsg == [type : {"RequestVote"}, term : 1..MaxTerm, src : Server, dst : Server]
VoteMsg == [type : {"Vote"}, term : 0..MaxTerm, granted : BOOLEAN, src : Server, dst : Server]
AppendEntriesMsg == [type : {"AppendEntries"}, term : 1..MaxTerm, src : Server, dst : Server]
AppendEntriesReplyMsg ==
    [type : {"AppendEntriesReply"}, term : 0..MaxTerm, success : BOOLEAN, src : Server, dst : Server]

TypeOK ==
    /\ currentTerm \in [Server -> 0..MaxTerm]
    /\ state \in [Server -> {"Follower", "Candidate", "Leader"}]
    /\ votedFor \in [Server -> Server \cup {Nil}]
    /\ votesGranted \in [Server -> SUBSET Server]
    /\ messages \subseteq
         (RequestVoteMsg \cup VoteMsg \cup AppendEntriesMsg \cup AppendEntriesReplyMsg)

Init ==
    /\ currentTerm = [i \in Server |-> 0]
    /\ state = [i \in Server |-> "Follower"]
    /\ votedFor = [i \in Server |-> Nil]
    /\ votesGranted = [i \in Server |-> {}]
    /\ messages = {}

Quorum(S) == Cardinality(S) * 2 > Cardinality(Server)

Reply(resp, req) == messages' = (messages \ {req}) \cup {resp}
Discard(m) == messages' = messages \ {m}
Timeout(i) ==
    /\ state[i] \in {"Follower", "Candidate"}
    /\ currentTerm[i] < MaxTerm
    /\ Cardinality(messages) <= MaxMsgsAtTimeout
    /\ currentTerm' = [currentTerm EXCEPT ![i] = @ + 1]
    /\ state' = [state EXCEPT ![i] = "Candidate"]
    /\ votedFor' = [votedFor EXCEPT ![i] = i]
    /\ votesGranted' = [votesGranted EXCEPT ![i] = {i}]
    /\ messages' = messages \cup
         {[type |-> "RequestVote", term |-> currentTerm[i] + 1, src |-> i, dst |-> j] :
            j \in Server \ {i}}

UpdateTerm(m) ==
    /\ m \in messages
    /\ m.term > currentTerm[m.dst]
    /\ currentTerm' = [currentTerm EXCEPT ![m.dst] = m.term]
    /\ state' = [state EXCEPT ![m.dst] = "Follower"]
    /\ votedFor' = [votedFor EXCEPT ![m.dst] = Nil]
    /\ UNCHANGED <<votesGranted, messages>>

HandleRequestVote(m) ==
    /\ m \in messages
    /\ m.type = "RequestVote" /\ m.term <= currentTerm[m.dst]
    /\ LET i     == m.dst
           j     == m.src
           grant == m.term = currentTerm[i] /\ votedFor[i] \in {Nil, j}
       IN /\ votedFor' = [votedFor EXCEPT ![i] = IF grant THEN j ELSE @]
          /\ Reply([type |-> "Vote", term |-> currentTerm[i], granted |-> grant,
                    src |-> i, dst |-> j], m)
          /\ UNCHANGED <<currentTerm, state, votesGranted>>

HandleVote(m) ==
    /\ m \in messages
    /\ m.type = "Vote" /\ m.term <= currentTerm[m.dst]
    /\ Discard(m)
    /\ LET i == m.dst IN
       votesGranted' = IF state[i] = "Candidate" /\ m.granted /\ m.term = currentTerm[i]
                       THEN [votesGranted EXCEPT ![i] = @ \cup {m.src}]
                       ELSE votesGranted
    /\ UNCHANGED <<currentTerm, state, votedFor>>

BecomeLeader(i) ==
    /\ state[i] = "Candidate"
    /\ Quorum(votesGranted[i])
    /\ state' = [state EXCEPT ![i] = "Leader"]
    /\ UNCHANGED <<currentTerm, votedFor, votesGranted, messages>>

SendHeartbeat(i, j) ==
    /\ i /= j
    /\ state[i] = "Leader"
    /\ messages' = messages \cup
         {[type |-> "AppendEntries", term |-> currentTerm[i], src |-> i, dst |-> j]}
    /\ UNCHANGED <<currentTerm, state, votedFor, votesGranted>>

HandleAppendEntries(m) ==
    /\ m \in messages
    /\ m.type = "AppendEntries" /\ m.term <= currentTerm[m.dst]
    /\ LET i == m.dst IN
       IF m.term < currentTerm[i]
       THEN /\ Reply([type |-> "AppendEntriesReply", term |-> currentTerm[i], success |-> FALSE,
                      src |-> i, dst |-> m.src], m)
            /\ UNCHANGED <<currentTerm, state, votedFor, votesGranted>>
       ELSE
            /\ state[i] /= "Leader"
            /\ state' = [state EXCEPT ![i] = "Follower"]
            /\ Reply([type |-> "AppendEntriesReply", term |-> m.term, success |-> TRUE,
                      src |-> i, dst |-> m.src], m)
            /\ UNCHANGED <<currentTerm, votedFor, votesGranted>>

HandleAppendEntriesReply(m) ==
    /\ m \in messages
    /\ m.type = "AppendEntriesReply" /\ m.term <= currentTerm[m.dst]
    /\ Discard(m)
    /\ UNCHANGED <<currentTerm, state, votedFor, votesGranted>>

Next ==
    \/ \E i \in Server : Timeout(i) \/ BecomeLeader(i)
    \/ \E i, j \in Server : SendHeartbeat(i, j)
    \/ \E m \in messages : \/ UpdateTerm(m) \/ HandleRequestVote(m) \/ HandleVote(m)
                          \/ HandleAppendEntries(m) \/ HandleAppendEntriesReply(m)

HeartbeatMsg == {m \in AppendEntriesMsg : m.src /= m.dst}

Fairness ==
    /\ \A i, j \in Server : WF_vars(SendHeartbeat(i, j))
    /\ \A m \in HeartbeatMsg : WF_vars(HandleAppendEntries(m))
    /\ \A m \in HeartbeatMsg : WF_vars(UpdateTerm(m))

Spec == Init /\ [][Next]_vars /\ Fairness

ElectionSafety ==
    \A i, j \in Server :
        (/\ state[i] = "Leader"
         /\ state[j] = "Leader"
         /\ currentTerm[i] = currentTerm[j]) => i = j

StaleLeader(i) ==
    /\ state[i] = "Leader"
    /\ \E j \in Server : state[j] = "Leader" /\ currentTerm[j] > currentTerm[i]

StaleLeaderStepsDown == \A i \in Server : StaleLeader(i) ~> ~StaleLeader(i)

Symm == Permutations(Server)
=============================================================================
