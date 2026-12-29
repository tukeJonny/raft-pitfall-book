(ns jepsen.raft.register
  "線形化可能かをチェックする処理"
  (:require [jepsen.checker :as checker]
            [jepsen.client :as client]
            [jepsen.generator :as gen]
            [jepsen.history :as h]
            [jepsen.independent :as independent]
            [jepsen.reconnect :as rc]
            [knossos.model :as model]
            [jepsen.raft.client :as c]
            [jepsen.raft.log :as log]
            [jepsen.raft.status :as status]))

(defn- kv-line [{:keys [f value]}]
  (let [[k v] value]
    (case f
      :read  (str "GET " k)
      :write (str "PUT " k " " v)
      :cas   (str "CAS " k " " (first v) " " (second v)))))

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
            (let [r     (c/request conn (kv-line op))
                  [k _] (:value op)]
              (cond
                (:ok r)                                 (if (= :read (:f op))
                                                          (assoc op :type :ok :value (independent/tuple k (parse-long (:value r))))
                                                          (assoc op :type :ok))
                (#{"not_leader" "mismatch"} (:error r)) (assoc op :type :fail :error (:error r))
                :else                                   (assoc op :type :info :error (:error r))))))
        (catch Exception e
          (assoc op :type (if (#{:read :status :log} (:f op)) :fail :info) :node node :error (.getMessage e))))))
  (teardown! [_ test])
  (close! [_ test] (rc/close! wrapper)))

(defn r   [_ _] {:f :read})
(defn w   [_ _] {:f :write :value (rand-int 5)})
(defn cas [_ _] {:f :cas :value [(rand-int 5) (rand-int 5)]})

(defn only-kv
  [chk]
  (reify checker/Checker
    (check [_ test history opts]
      (checker/check chk test (h/filter (comp #{:read :write :cas} :f) history) opts))))

(defn workload
  [opts]
  (let [prev (log/workload opts)]
    {:client          (Client. nil nil)
     :generator       (gen/reserve 3 (gen/each-thread
                                      (gen/stagger 3/10 (gen/mix [(gen/repeat {:f :status})
                                                                  (gen/repeat {:f :log})])))
                                   (independent/concurrent-generator
                                    3 (range)
                                    (fn [_k] (->> (gen/mix [r w cas]) (gen/limit 40)))))
     :final-generator (when-let [g (:final-generator prev)] (gen/on-threads #{0 1 2} g))
     :checker         (checker/compose
                       {:prev                 (:checker prev)
                        :state-machine-safety (status/fn-checker log/check-state-machine-safety)
                        :linear               (only-kv
                                               (independent/checker
                                                (checker/linearizable {:model     (model/cas-register 0)
                                                                       :algorithm :linear})))})}))
