-------------------------------- MODULE Vote --------------------------------
(* RequestVoteを送って過半数の賛成でleaderに遷移する *)
EXTENDS Naturals, FiniteSets

CONSTANTS Server,
          MaxTerm,
          Nil

VARIABLES currentTerm,
          state,         \* "Follower" / "Candidate" / "Leader"
          votedFor,      \* 今のtermで投票した相手
          votesGranted,  \* 候補者に賛成してくれたノードの集合
          messages       \* 送られて、まだ受け取られていないメッセージの集合

vars == <<currentTerm, state, votedFor, votesGranted, messages>>

RequestVoteMsg == [type : {"RequestVote"}, term : 1..MaxTerm, src : Server, dst : Server]
VoteMsg == [type : {"Vote"}, term : 0..MaxTerm, granted : BOOLEAN, src : Server, dst : Server]

TypeOK ==
    /\ currentTerm \in [Server -> 0..MaxTerm]
    /\ state \in [Server -> {"Follower", "Candidate", "Leader"}]
    /\ votedFor \in [Server -> Server \cup {Nil}]
    /\ votesGranted \in [Server -> SUBSET Server]
    /\ messages \subseteq (RequestVoteMsg \cup VoteMsg)

Init ==
    /\ currentTerm = [i \in Server |-> 0]
    /\ state = [i \in Server |-> "Follower"]
    /\ votedFor = [i \in Server |-> Nil]
    /\ votesGranted = [i \in Server |-> {}]
    /\ messages = {}

Quorum(S) == Cardinality(S) * 2 > Cardinality(Server)

Timeout(i) ==
    /\ state[i] \in {"Follower", "Candidate"}
    /\ currentTerm[i] < MaxTerm
    /\ currentTerm' = [currentTerm EXCEPT ![i] = @ + 1]
    /\ state' = [state EXCEPT ![i] = "Candidate"]
    /\ votedFor' = [votedFor EXCEPT ![i] = i]
    /\ votesGranted' = [votesGranted EXCEPT ![i] = {i}]
    /\ messages' = messages \cup
         {[type |-> "RequestVote", term |-> currentTerm[i] + 1, src |-> i, dst |-> j] :
            j \in Server \ {i}}

HandleRequestVote(m) ==
    /\ m.type = "RequestVote"
    /\ LET i        == m.dst
           j        == m.src
           higher   == m.term > currentTerm[i]
           newTerm  == IF higher THEN m.term ELSE currentTerm[i]
           newVoted == IF higher THEN Nil ELSE votedFor[i]
           grant    == m.term = newTerm /\ newVoted \in {Nil, j}
       IN /\ currentTerm' = [currentTerm EXCEPT ![i] = newTerm]
          /\ state' = IF higher THEN [state EXCEPT ![i] = "Follower"] ELSE state
          /\ votedFor' = [votedFor EXCEPT ![i] = IF grant THEN j ELSE newVoted]
          /\ messages' = (messages \ {m}) \cup
               {[type |-> "Vote", term |-> newTerm, granted |-> grant, src |-> i, dst |-> j]}
          /\ UNCHANGED votesGranted

HandleVote(m) ==
    /\ m.type = "Vote"
    /\ messages' = messages \ {m}
    /\ LET i == m.dst IN
       IF m.term > currentTerm[i]
       THEN /\ currentTerm' = [currentTerm EXCEPT ![i] = m.term]
            /\ state' = [state EXCEPT ![i] = "Follower"]
            /\ votedFor' = [votedFor EXCEPT ![i] = Nil]
            /\ UNCHANGED votesGranted
       ELSE /\ votesGranted' = IF state[i] = "Candidate" /\ m.granted /\ m.term = currentTerm[i]
                               THEN [votesGranted EXCEPT ![i] = @ \cup {m.src}]
                               ELSE votesGranted
            /\ UNCHANGED <<currentTerm, state, votedFor>>

BecomeLeader(i) ==
    /\ state[i] = "Candidate"
    /\ Quorum(votesGranted[i])
    /\ state' = [state EXCEPT ![i] = "Leader"]
    /\ UNCHANGED <<currentTerm, votedFor, votesGranted, messages>>

Next ==
    \/ \E i \in Server : Timeout(i) \/ BecomeLeader(i)
    \/ \E m \in messages : HandleRequestVote(m) \/ HandleVote(m)

Spec == Init /\ [][Next]_vars /\ WF_vars(Next)

ElectionSafety ==
    \A i, j \in Server :
        (/\ state[i] = "Leader"
         /\ state[j] = "Leader"
         /\ currentTerm[i] = currentTerm[j]) => i = j

CandidateProgress ==
    \A i \in Server, t \in 1..(MaxTerm - 1) :
        (state[i] = "Candidate" /\ currentTerm[i] = t)
            ~> (state[i] # "Candidate" \/ currentTerm[i] # t)
=============================================================================
