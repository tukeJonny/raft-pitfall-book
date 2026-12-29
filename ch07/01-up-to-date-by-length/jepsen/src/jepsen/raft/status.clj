(ns jepsen.raft.status
  "履歴をチェックする処理"
  (:require [jepsen.checker :as checker]
            [jepsen.client :as client]
            [jepsen.generator :as gen]
            [jepsen.reconnect :as rc]
            [jepsen.raft.client :as c]
            [jepsen.raft.persistent-state :as ps]))

(defrecord Client [node wrapper]
  client/Client
  (open! [this test node] (assoc this 
                                 :node node
                                 :wrapper (rc/open! (rc/wrapper {:name node
                                                                 :open #(c/open node)
                                                                 :close c/close
                                                                 :log? :minimal}))))
  (setup! [_ test])
  (invoke! [_ test op] ;; statusを問い合わせてヘルスを取得する
    (if (= :final-status (:f op))
      (if-let [v (c/status-once node)]
        (assoc op :type :ok :value v)
        (assoc op :type :fail :node node))
      (try
        (rc/with-conn [conn wrapper]
          (assoc op :type :ok :value (c/status conn)))
        (catch Exception _ (assoc op :type :fail :node node)))))
  (teardown! [_ test])
  (close! [_ test] (rc/close! wrapper)))

(defn fn-checker
  [f]
  (reify checker/Checker
    (check [_ test history opts] (f history))))

(defn status-events
  [history]
  (for [op history
        :when (and (= :ok (:type op)) (= :status (:f op)))]
    {:time (:time op) :observer (:name (:value op)) :term (:term (:value op)) :role (:role (:value op))}))

(defn check-election-safety
  "あるtermのリーダーはたかだか１つである (Figure 3 Election Safety、§5.2)"
  [history]
  (let [statuses (status-events history)
        term-leaders (reduce (fn [acc status]
                                (let [term (:term status)
                                      leader (:observer status)]
                                  (update acc term (fnil conj #{}) leader)))
                      {}
                      (filter #(= "leader" (:role %)) statuses))]
    {:valid? (not (some (fn [[_term leaders]] (> (count leaders) 1)) term-leaders)) :term-leaders term-leaders}))

(def stuck-threshold-ns 3000000000)

(defn come-back-times
  [history]
  (let [nem (filter #(= :nemesis (:process %)) history)]
    (:acc
     (reduce (fn [{:keys [down acc] :as st} [before after]]
               (let [f (:f after)
                     v (:value after)]
                 (cond
                   (not (map? v)) st
                   (#{:pause :kill} f)
                   (update st :down into (keep (fn [[n r]] (when (#{:paused :killed} r) n)) v))
                   (#{:resume :start} f)
                   (let [back (filter (fn [[n r]] (and (down n) (#{:resumed :started} r))) v)]
                     {:down (apply disj down (map key back))
                      :acc  (reduce (fn [a [n _]] (update a n (fnil conj []) (:time before))) acc back)})
                   :else st)))
             {:down #{} :acc {}}
             (partition 2 nem)))))

(defn check-candidate-stuck
  "候補者が同じtermのまま居座らない (Figure 2 Rules for Servers / Candidates、§5.2)。"
  [history]
  (let [cuts  (come-back-times history)
        stuck (as-> (status-events history) ev
                (map (fn [e] (assoc e :epoch (count (filter #(< % (:time e)) (get cuts (:observer e)))))) ev)
                (group-by :observer ev)
                (update-vals ev #(sort-by :time %))
                (update-vals ev #(partition-by (juxt :role :term :epoch) %))
                (update-vals ev #(filter (fn [run] (= "candidate" (:role (first run)))) %))
                (update-vals ev #(map (fn [run] {:term  (:term (first run))
                                                 :start (:time (first run))
                                                 :end   (:time (last run))
                                                 :dur   (- (:time (last run)) (:time (first run)))})
                                      %))
                (update-vals ev #(filter (fn [p] (> (:dur p) stuck-threshold-ns)) %))
                (into {} (filter (comp seq val)) ev))]
    {:valid? (empty? stuck)
     :stuck  stuck}))

(defn status-events-with-leader
  [history]
  (for [op history
        :when (and (= :ok (:type op)) (= :status (:f op)))]
    {:time (:time op) :observer (:name (:value op)) :term (:term (:value op)) :role (:role (:value op)) :leader (:leader (:value op))}))

(def reign-threshold-ns 3000000000)

(defn check-leader-reign
  "在位期間が一定時間継続することをチェックする (Figure 2 Rules for Servers / Leaders、§5.2)"
  [history]
  (let [events (status-events-with-leader history)
        followers (->> events
                       (filter (fn [run] (= "follower" (:role run))))
                       (group-by (juxt :term :leader)))
        reign (as-> events ev
                (group-by :observer ev)
                (update-vals ev #(sort-by :time %))
                (update-vals ev #(partition-by (juxt :role :term) %))
                (update-vals ev #(filter (fn [run] (= "leader" (:role (first run)))) %))
                (update-vals ev #(map (fn [run] {:node  (:observer (first run))
                                                 :term  (:term (first run))
                                                 :start (:time (first run))
                                                 :end   (:time (last  run))
                                                 :dur   (- (:time (last run)) (:time (first run)))}) %))
                (update-vals ev #(map (fn [r] (let [n (:node r)
                                                    ends (->> (get followers [(:term r) n])
                                                              (remove (fn [e] (= n (:observer e))))
                                                              (filter (fn [e] (<= (:start r) (:time e) (:end r))))
                                                              (map :time))
                                                    end (if (seq ends)
                                                          (apply max ends)
                                                          (:start r))]
                                                (assoc r
                                                       :follower-end end
                                                       :reign-dur (- end (:start r))))) %)))]
    (let [all-events (mapcat val reign)
          longest (when (seq all-events)
                    (apply max-key :reign-dur all-events))]
      {:valid? (boolean (and longest (>= (:reign-dur longest) reign-threshold-ns)))
       :longest longest
       :max-term (apply max 0 (map :term events))})))

(defn final-status-events
  [history]
  (for [op history
        :when (and (= :ok (:type op)) (= :final-status (:f op)))]
    {:time (:time op) :observer (:name (:value op)) :term (:term (:value op)) :role (:role (:value op)) :leader (:leader (:value op))}))

(defn check-stale-leader
  "古いリーダーが居座らない (Figure 2 Rules for Servers / All Servers、§5.1)"
  [history]
  (let [events (final-status-events history)
        leaders (->> events
                     (filter (fn [run] (= "leader" (:role run)))))]
    (cond
      (< (count events) 3) {:valid? :unknown, :events events, :leaders leaders}
      (>= (count leaders) 2) {:valid? false, :events events, :leaders leaders}
      :else {:valid? true, :events events, :leaders leaders})))

(def election-checks
  {:election-safety  check-election-safety
   :candidate-stuck  check-candidate-stuck
   :leader-reign     check-leader-reign
   :stale-leader     check-stale-leader
   :persistent-state ps/check-persistent-state})

(defn workload
  [opts]
  {:client          (Client. nil nil)
   :generator       (gen/repeat {:f :status}) ;; STATUSを送り続けて観測する
   :final-generator (gen/each-thread (gen/once {:f :final-status}))
   :checker         (checker/compose
                     (update-vals (select-keys election-checks (:checks opts)) fn-checker))})

