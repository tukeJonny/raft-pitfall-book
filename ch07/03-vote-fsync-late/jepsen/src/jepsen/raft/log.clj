(ns jepsen.raft.log
  "ログをチェックする処理"
  (:require [jepsen.checker :as checker]
            [jepsen.client :as client]
            [jepsen.generator :as gen]
            [jepsen.reconnect :as rc]
            [jepsen.raft.client :as c]
            [jepsen.raft.status :as status]))

(defn check-state-machine-safety
  "同じindexに適用されたエントリは、どのノードでも同じである (Figure 3 State Machine Safety、§5.4.3)"
  [history]
  (let [entries (filter #(and (= :log (:f %)) (= :ok (:type %))) history)
        committed-logs (->> entries
                            (map (comp (juxt :commit :log) :value))
                            (map (fn [[commit log]] (take commit log))))
        indexed-committed-entries (mapcat (fn [log] (map-indexed (fn [i e] [(inc i) e]) log)) committed-logs)
        inconsist-entries (->> indexed-committed-entries
                              (group-by first)
                              (filter (fn [[_ vs]] (>= (count (set (map second vs))) 2))))]
    {:valid? (empty? inconsist-entries)
     :inconsist-entries inconsist-entries}))

(defrecord Client [node wrapper]
  client/Client
  (open! [this test node]
    (assoc this
           :node node
           :wrapper (rc/open! (rc/wrapper {:name  node
                                           :open  #(c/open node)
                                           :close c/close
                                           :log?  :minimal}))))
  (setup! [_ test])
  (invoke! [_ test op]
    (if (= :final-status (:f op))
      (if-let [v (c/status-once node)]
        (assoc op :type :ok :value v)
        (assoc op :type :fail :node node))
      (try
        (rc/with-conn [conn wrapper]
          (case (:f op)
            :status (assoc op :type :ok :value (c/status conn))
            :log    (assoc op :type :ok :value (c/request conn "LOG"))
            ;; 返事がなければ、足されたかどうかわからないので:infoにする
            :append (let [r (c/request conn (str "APPEND " (:value op)))]
                      (if (:ok r)
                        (assoc op :type :ok)
                        (assoc op :type :fail :error (:error r))))))
        (catch Exception e
          (assoc op :type (if (= :append (:f op)) :info :fail) :node node :error (.getMessage e))))))
  (teardown! [_ test])
  (close! [_ test] (rc/close! wrapper)))

(defn check-log-matching
  "同じindexとtermのエントリがあれば、そこまでのログがすべて一致する (Figure 3 Log Matching、§5.3)"
  [history]
  (letfn [(prefix-hash-entries [log]
    (map (fn [i [term _] h] [[i term] h])
           (iterate inc 1)
           log
           (rest (reductions (fn [h e] (hash [h e])) 0 log))))]
      (let [logs (->> history
                      (filter #(and (= :log (:f %)) (= :ok (:type %))))
                      (map (fn [op] (-> op :value :log))))
            inconsistents (->> (mapcat prefix-hash-entries logs)
                               (group-by first)
                               (map (fn [[k vs]] [k (set (map second vs))]))
                               (filter (fn [[_ hs]] (> (count hs) 1))))]
        {:valid? (empty? inconsistents),
         :inconsistents inconsistents})))

(defn workload
  [opts]
  (let [sw (status/workload opts)
        n  (atom 0)]
    {:client          (Client. nil nil)
     :generator       (gen/mix [(gen/repeat {:f :status})
                                (gen/repeat {:f :log})
                                (fn [] {:f :append :value (swap! n inc)})
                                (fn [] {:f :append :value (swap! n inc)})])
     :final-generator (:final-generator sw)
     :checker         (checker/compose
                       {:election     (:checker sw)
                        :log-matching (status/fn-checker check-log-matching)})}))
