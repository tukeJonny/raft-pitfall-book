(ns jepsen.raft.lost-write
  "commit済みの書き込みが消えていないかチェックする処理"
  (:require [jepsen.raft.power :as power]))

(defn check-lost-write
  "commit済みの書き込みが、最後のリーダーのログに残っている (Figure 3 Leader Completeness、§5.4)"
  [history]

  (letfn [(acknowledged-write? [op]
            (and (= :ok (:type op)) (= :write (:f op))))
          (committed-write-logs [history]
            (for [op history
                  :when (and (acknowledged-write? op) (power/power-cut-key? (first (:value op))))]
               (format "PUT %d %d" (first (:value op)) (second (:value op)))))
          (final-log? [op]
            (and (and (= :nemesis (:process op)) (= :final-log (:f op))) (map? (:value op))))
          (leader? [node]
            (= "leader" (:role node)))
          (final-leader-log [history]
            (->> history
                 (filter #(final-log? %))
                 first
                 :value
                 vals
                 (filter #(leader? %))
                 (sort-by :term)
                 last
                 :log))]
    (let [committed (committed-write-logs history)]
      (if-let [final-log (final-leader-log history)]
        (let [commands (set (map second final-log))]
          {:valid? (every? #(contains? commands %) committed),
           :final-log-count (count final-log),
           :committed-count (count committed)})
        {:valid? :unknown}))))

