------------------------------- MODULE Commit -------------------------------
EXTENDS Naturals, Sequences, FiniteSets, TLC

CONSTANTS Server,
          MaxTerm,
          MaxLogLen,
          MaxMsgs,
          Nil

VARIABLES currentTerm,
          state,
          votedFor,
          votesGranted,
          log,
          nextIndex,
          matchIndex,
          commitIndex,
          committed,
          messages

vars == <<currentTerm, state, votedFor, votesGranted, log, nextIndex, matchIndex, commitIndex, committed, messages>>

Quorum(S) == Cardinality(S) * 2 > Cardinality(Server)
LastTerm(l) == IF Len(l) = 0 THEN 0 ELSE l[Len(l)]
Min(a, b) == IF a < b THEN a ELSE b
Max(a, b) == IF a > b THEN a ELSE b

Init ==
    /\ currentTerm = [i \in Server |-> 0]
    /\ state = [i \in Server |-> "Follower"]
    /\ votedFor = [i \in Server |-> Nil]
    /\ votesGranted = [i \in Server |-> {}]
    /\ log = [i \in Server |-> <<>>]
    /\ nextIndex = [i \in Server |-> [j \in Server |-> 1]]
    /\ matchIndex = [i \in Server |-> [j \in Server |-> 0]]
    /\ commitIndex = [i \in Server |-> 0]
    /\ committed = {}
    /\ messages = {}

Send(m) == messages' = messages \cup {m}
Reply(resp, req) == messages' = (messages \ {req}) \cup {resp}
Discard(m) == messages' = messages \ {m}

Timeout(i) ==
    /\ state[i] \in {"Follower", "Candidate"}
    /\ currentTerm[i] < MaxTerm
    /\ currentTerm' = [currentTerm EXCEPT ![i] = @ + 1]
    /\ state' = [state EXCEPT ![i] = "Candidate"]
    /\ votedFor' = [votedFor EXCEPT ![i] = i]
    /\ votesGranted' = [votesGranted EXCEPT ![i] = {i}]
    /\ messages' = messages \cup
         {[type |-> "RequestVote", term |-> currentTerm[i] + 1,
           lastLogTerm |-> LastTerm(log[i]), lastLogIndex |-> Len(log[i]),
           src |-> i, dst |-> j] : j \in Server \ {i}}
    /\ UNCHANGED <<log, nextIndex, matchIndex, commitIndex, committed>>

UpdateTerm(m) ==
    /\ m.term > currentTerm[m.dst]
    /\ currentTerm' = [currentTerm EXCEPT ![m.dst] = m.term]
    /\ state' = [state EXCEPT ![m.dst] = "Follower"]
    /\ votedFor' = [votedFor EXCEPT ![m.dst] = Nil]
    /\ UNCHANGED <<votesGranted, log, nextIndex, matchIndex, commitIndex, committed, messages>>

UpToDate(m, l) ==
    \/ /\ m.lastLogTerm = LastTerm(l)
       /\ m.lastLogIndex >= Len(l)
    \/ m.lastLogTerm > LastTerm(l)

HandleRequestVote(m) ==
    /\ m.type = "RequestVote" /\ m.term <= currentTerm[m.dst]
    /\ LET i == m.dst  j == m.src
           grant == /\ m.term = currentTerm[i]
                    /\ votedFor[i] \in {Nil, j}
                    /\ UpToDate(m, log[i])
       IN /\ votedFor' = [votedFor EXCEPT ![i] = IF grant THEN j ELSE @]
          /\ Reply([type |-> "Vote", term |-> currentTerm[i], granted |-> grant,
                    src |-> i, dst |-> j], m)
    /\ UNCHANGED <<currentTerm, state, votesGranted, log, nextIndex, matchIndex, commitIndex, committed>>

HandleVote(m) ==
    /\ m.type = "Vote" /\ m.term <= currentTerm[m.dst]
    /\ LET i == m.dst IN
       votesGranted' = IF m.term = currentTerm[i] /\ state[i] = "Candidate" /\ m.granted
                       THEN [votesGranted EXCEPT ![i] = @ \cup {m.src}]
                       ELSE votesGranted
    /\ Discard(m)
    /\ UNCHANGED <<currentTerm, state, votedFor, log, nextIndex, matchIndex, commitIndex, committed>>

BecomeLeader(i) ==
    /\ state[i] = "Candidate"
    /\ Quorum(votesGranted[i])
    /\ state' = [state EXCEPT ![i] = "Leader"]
    /\ nextIndex' = [nextIndex EXCEPT ![i] = [j \in Server |-> Len(log[i]) + 1]]
    /\ matchIndex' = [matchIndex EXCEPT ![i] = [j \in Server |-> 0]]
    /\ UNCHANGED <<currentTerm, votedFor, votesGranted, log, commitIndex, committed, messages>>

ClientRequest(i) ==
    /\ state[i] = "Leader"
    /\ Len(log[i]) < MaxLogLen
    /\ log' = [log EXCEPT ![i] = Append(@, currentTerm[i])]
    /\ UNCHANGED <<currentTerm, state, votedFor, votesGranted, nextIndex, matchIndex, commitIndex, committed, messages>>

AppendEntries(i, j) ==
    /\ i /= j
    /\ state[i] = "Leader"
    /\ LET prev == nextIndex[i][j] - 1
           ents == {<<>>} \cup (IF nextIndex[i][j] <= Len(log[i])
                                THEN {<<log[i][nextIndex[i][j]]>>} ELSE {})
       IN \E e \in ents :
          Send([type |-> "AppendEntries", term |-> currentTerm[i], prevLogIndex |-> prev,
                prevLogTerm |-> IF prev > 0 THEN log[i][prev] ELSE 0, entries |-> e,
                leaderCommit |-> commitIndex[i],
                src |-> i, dst |-> j])
    /\ UNCHANGED <<currentTerm, state, votedFor, votesGranted, log, nextIndex, matchIndex, commitIndex, committed>>

Merge(l, prev, e) ==
    IF e = <<>> THEN l
    ELSE IF prev >= Len(l) THEN l \o e
    ELSE IF l[prev + 1] = e[1] THEN l
    ELSE SubSeq(l, 1, prev) \o e

HandleAppendEntries(m) ==
    /\ m.type = "AppendEntries" /\ m.term <= currentTerm[m.dst]
    /\ LET i == m.dst
           ok == /\ m.term = currentTerm[i]
                 /\ \/ m.prevLogIndex = 0
                    \/ /\ m.prevLogIndex <= Len(log[i])
                       /\ log[i][m.prevLogIndex] = m.prevLogTerm
           newLog == IF ok THEN Merge(log[i], m.prevLogIndex, m.entries) ELSE log[i]
           lastNew == m.prevLogIndex + Len(m.entries)
           newCommit == IF ok /\ m.leaderCommit > commitIndex[i]
                        THEN Min(m.leaderCommit, lastNew)
                        ELSE commitIndex[i]
       IN /\ state[i] /= "Leader" \/ m.term < currentTerm[i]
          /\ state' = IF m.term = currentTerm[i] THEN [state EXCEPT ![i] = "Follower"] ELSE state
          /\ log' = [log EXCEPT ![i] = newLog]
          /\ Reply([type |-> "AppendEntriesReply", term |-> currentTerm[i], success |-> ok,
                    matchIndex |-> IF ok THEN lastNew ELSE 0, src |-> i, dst |-> m.src], m)
          /\ commitIndex' = [commitIndex EXCEPT ![i] = newCommit]
          /\ committed' = committed \cup
               {[index |-> k, entry |-> newLog[k], term |-> currentTerm[i]] :
                  k \in (commitIndex[i] + 1)..newCommit}
    /\ UNCHANGED <<currentTerm, votedFor, votesGranted, nextIndex, matchIndex>>

HandleAppendEntriesReply(m) ==
    /\ m.type = "AppendEntriesReply" /\ m.term <= currentTerm[m.dst]
    /\ LET i == m.dst  j == m.src IN
       IF m.term = currentTerm[i] /\ state[i] = "Leader"
       THEN IF m.success
            THEN /\ matchIndex' = [matchIndex EXCEPT ![i][j] = Max(m.matchIndex, matchIndex[i][j])]
                 /\ nextIndex' = [nextIndex EXCEPT ![i][j] = Max(m.matchIndex, matchIndex[i][j]) + 1]
            ELSE /\ nextIndex' = [nextIndex EXCEPT ![i][j] = Max(@ - 1, 1)]
                 /\ UNCHANGED matchIndex
       ELSE UNCHANGED <<nextIndex, matchIndex>>
    /\ Discard(m)
    /\ UNCHANGED <<currentTerm, state, votedFor, votesGranted, log, commitIndex, committed>>

Agree(i, n) == {i} \cup {k \in Server : matchIndex[i][k] >= n}

AdvanceCommitIndex(i) ==
    /\ state[i] = "Leader"
    /\ \E n \in (commitIndex[i] + 1)..Len(log[i]) :
         /\ log[i][n] = currentTerm[i]
         /\ Quorum(Agree(i, n))
         /\ commitIndex' = [commitIndex EXCEPT ![i] = n]
         /\ committed' = committed \cup
              {[index |-> k, entry |-> log[i][k], term |-> currentTerm[i]] : k \in (commitIndex[i] + 1)..n}
    /\ UNCHANGED <<currentTerm, state, votedFor, votesGranted, log, nextIndex, matchIndex, messages>>

Next ==
    \/ \E i \in Server : Timeout(i) \/ BecomeLeader(i) \/ ClientRequest(i) \/ AdvanceCommitIndex(i)
    \/ \E i, j \in Server : AppendEntries(i, j)
    \/ \E m \in messages : \/ UpdateTerm(m) \/ HandleRequestVote(m) \/ HandleVote(m)
                          \/ HandleAppendEntries(m) \/ HandleAppendEntriesReply(m)

Spec == Init /\ [][Next]_vars

ElectionSafety ==
    \A i, j \in Server :
        (state[i] = "Leader" /\ state[j] = "Leader" /\ currentTerm[i] = currentTerm[j]) => i = j

LogMatching ==
    \A i, j \in Server : \A n \in 1..Min(Len(log[i]), Len(log[j])) :
        log[i][n] = log[j][n] => SubSeq(log[i], 1, n) = SubSeq(log[j], 1, n)

MatchIndexIsReal ==
    \A i, j \in Server :
        (state[i] = "Leader" /\ currentTerm[j] = currentTerm[i]) =>
            /\ matchIndex[i][j] <= Len(log[j])
            /\ SubSeq(log[j], 1, matchIndex[i][j]) = SubSeq(log[i], 1, matchIndex[i][j])

FollowerCommitsLeadersLog ==
    [][\A i, j \in Server :
          (/\ commitIndex'[i] > commitIndex[i]
           /\ i # j /\ state[j] = "Leader" /\ currentTerm[j] = currentTerm'[i]) =>
              /\ commitIndex'[i] <= Len(log[j])
              /\ SubSeq(log'[i], 1, commitIndex'[i]) = SubSeq(log[j], 1, commitIndex'[i])]_vars

LeaderCompleteness ==
  \A i \in Server : \A c \in committed :
    state[i] = "Leader" /\ currentTerm[i] > c.term => Len(log[i]) >= c.index /\ log[i][c.index] = c.entry

StateMachineSafety ==
  \A c, d \in committed : c.index = d.index => c.entry = d.entry

MsgLimit == Cardinality(messages) <= MaxMsgs
Symm == Permutations(Server)
=============================================================================
