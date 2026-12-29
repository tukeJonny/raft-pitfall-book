(ns jepsen.raft.status
  "履歴をチェックする処理"
  (:require [jepsen.checker :as checker]
            [jepsen.client :as client]
            [jepsen.generator :as gen]
            [jepsen.reconnect :as rc]
            [jepsen.raft.client :as c]))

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
    (try
      (rc/with-conn [conn wrapper]
        (assoc op :type :ok :value (c/status conn)))
      (catch Exception _ (assoc op :type :fail :node node))))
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
                   ;; 止めた / 殺したノードを覚える
                   (#{:pause :kill} f)
                   (update st :down into (keep (fn [[n r]] (when (#{:paused :killed} r) n)) v))
                   ;; 覚えていたノードが戻ったら、戻す操作の :invoke の時刻を区切りにする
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

(def election-checks
  {:election-safety check-election-safety
   :candidate-stuck check-candidate-stuck})

(defn workload
  [opts]
  {:client          (Client. nil nil)
   :generator       (gen/repeat {:f :status}) ;; STATUSを送り続けて観測する
   :checker         (checker/compose
                     (update-vals (select-keys election-checks (:checks opts)) fn-checker))})

