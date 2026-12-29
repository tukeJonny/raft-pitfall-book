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

(def election-checks
  "チェッカー関数一覧を返す (第４章ではまだ何もしないので空っぽ)"
  {})

(defn workload
  "jepsenに渡すワークロード"
  [opts]
  {:client          (Client. nil nil)
   :generator       (gen/repeat {:f :status}) ;; STATUSを送り続けて観測する
   :checker         (checker/compose
                     (update-vals (select-keys election-checks (:checks opts)) fn-checker))})
