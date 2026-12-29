---------------------------- MODULE TrafficLight ----------------------------
(* 第２章 TLA+を学ぶための信号機モデル *)

CONSTANT Dir

VARIABLES light,    \* 方向ごとの信号の色
          waiting   \* 車が待っている方向の集合

vars == <<light, waiting>>

Color == {"red", "green"}

(* 型チェックみたいなもの *)
TypeOK ==
    /\ light \in [Dir -> Color]
    /\ waiting \in SUBSET Dir
(* 変数の初期化とか *)
Init ==
    /\ light = [d \in Dir |-> "red"]
    /\ waiting = {}

(* 取りうる操作 *)

(* 赤信号の方向に車が来て待つ *)
Arrive(d) ==
    /\ light[d] = "red" \* ガード条件
    /\ d \notin waiting \* ガード条件
    /\ waiting' = waiting \cup {d} \* 更新
    /\ UNCHANGED light  \* light変数はこのアクションで変わることがないよ、と言っている (e' = e)

(* 赤信号を青にする *)
TurnGreen(d) ==
    /\ d \in waiting
    /\ \A e \in Dir : light[e] = "red"
    /\ light' = [light EXCEPT ![d] = "green"]
    /\ waiting' = waiting \ {d}

(* 青信号を赤にする *)
TurnRed(d) ==
    /\ light[d] = "green"
    /\ light' = [light EXCEPT ![d] = "red"]
    /\ UNCHANGED waiting

Next == \E d \in Dir : Arrive(d) \/ TurnGreen(d) \/ TurnRed(d)

(* Specs *)
SpecNoFair == Init /\ [][Next]_vars
SpecWF     == SpecNoFair /\ \A d \in Dir : WF_vars(TurnGreen(d)) /\ WF_vars(TurnRed(d))
Spec       == SpecNoFair /\ \A d \in Dir : SF_vars(TurnGreen(d)) /\ WF_vars(TurnRed(d))

(* Safety *)
AtMostOneGreen ==
    \A d, e \in Dir : (light[d] = "green" /\ light[e] = "green") => d = e

(* Liveness *)
WaitingLeadsToGreen == \A d \in Dir : (d \in waiting) ~> (light[d] = "green")

(* Liveness *)
AlwaysEventuallyRed == \A d \in Dir : []<>(light[d] = "red")
=============================================================================

