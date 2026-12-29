(ns jepsen.raft.persistent-state
  "termと投票を忘れていないかチェックする処理")

(defn- check-persistent-state-violation [[a b]]
  (cond
        (> (:term a) (:term b))
          {:node (:observer b)
           :what :term-decreased
           :time (:time b)
           :from (select-keys a [:term :voted_for])
           :to   (select-keys b [:term :voted_for])}
        (and (= (:term a) (:term b))
             (some? (:voted_for a))
             (not= (:voted_for a) (:voted_for b)))
          {:node (:observer b)
           :what :vote-changed-in-term
           :time (:time b)
           :from (select-keys a [:term :voted_for])
           :to   (select-keys b [:term :voted_for])}
        :else nil))

(defn check-persistent-state
  "再起動してもtermが減らず、同じtermで投票先が変わらない (Figure 2 Persistent state)"
  [history]
  (let [events (for [op history
                     :when (and (= :ok (:type op)) (= :status (:f op)))]
                 {:time (:time op)
                  :observer (:name (:value op))
                  :term (:term (:value op))
                  :role (:role (:value op))
                  :voted_for (:voted_for (:value op))})
        events-per-node (as-> events ev
                          (group-by :observer ev)
                          (update-vals ev #(sort-by :time %)))
        events-per-node-pairs (mapcat #(partition 2 1 %) (vals events-per-node))
        violated-events (sort-by :time (keep check-persistent-state-violation events-per-node-pairs))]
    {:valid? (empty? violated-events)
     :violated-events violated-events}))

