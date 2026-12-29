(ns jepsen.raft.status
  "履歴をチェックする処理"
  (:require [jepsen.checker :as checker]
            [jepsen.client :as client]
            [jepsen.generator :as gen]
            [jepsen.reconnect :as rc]
            [jepsen.raft.client :as c]))

;; jepsen.client.Clientを実装する。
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

(def election-checks
  {:election-safety check-election-safety})

(defn workload
  "jepsenに渡すワークロード"
  [opts]
  {:client          (Client. nil nil)
   :generator       (gen/repeat {:f :status}) ;; STATUSを送り続けて観測する
   :checker         (checker/compose
                     (update-vals (select-keys election-checks (:checks opts)) fn-checker))})
