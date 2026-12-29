(ns jepsen.kvs.register
  "読み書き可能なレジスタモデルに対する操作(read/write/cas)を行う実装"
  (:require [jepsen.checker :as checker]
            [jepsen.client :as client]
            [jepsen.generator :as gen]
            [jepsen.independent :as independent]
            [jepsen.reconnect :as rc]
            [knossos.model :as model]
            [jepsen.kvs.client :as c]))

;; --- client ---

(defn- kv-line
  "Key-Value要求を作る"
  [{:keys [f value]}]
  (let [[k v] value]
    (case f
      :read  (str "GET " k)
      :write (str "PUT " k " " v)
      :cas   (str "CAS " k " " (first v) " " (second v)))))

(defn- complete
  "操作結果(r)を確認して、historyに記録できる結果を返す"
  [op r]
  (let [[k _] (:value op)]
    (cond
      (and (:ok r) (= :read (:f op))) (assoc op :type :ok :value (independent/tuple k (parse-long (:value r))))
      (:ok r)                         (assoc op :type :ok)
      (= "mismatch" (:error r))       (assoc op :type :fail :error (:error r))
      :else                           (assoc op :type :info :error (:error r)))))

(defrecord Client [node wrapper]   ; wrapperは、jepsen.reconnectのwrapper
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
    (try
      (if (:final? op)
        ;; 最終チェックでは新しい接続を作ってリクエストを投げる
        ;; 切れてる場合のハンドルが面倒なのと、独立した処理なので接続がきれいな方が良い
        (complete op (c/request-once node (kv-line op)))
        (rc/with-conn [conn wrapper]
          (complete op (c/request conn (kv-line op)))))
      (catch Exception e
        ;; 読み出しの場合はKVSに影響を及ぼさないのでエラー扱いにする
        (assoc op :type (if (= :read (:f op)) :fail :info) :error (.getMessage e)))))
  (teardown! [_ test])
  (close! [_ test] (rc/close! wrapper)))

;; --- generator ---

(def key-count 50)

(defn r   [_ _] {:f :read})
(defn w   [_ _] {:f :write :value (rand-int 5)})
(defn cas [_ _] {:f :cas :value [(rand-int 5) (rand-int 5)]})

;; --- checker ---

(defn fn-checker
  "関数でCheckerの実装を作る汎用関数。使う場面が割とあるので関数定義してしまう"
  [f]
  (reify checker/Checker
    (check [_ test history opts] (f history))))

(defn check-final-read
  "最終チェックが全部問題ないか判定"
  [history]
  (let [ok (count (filter #(and (:final? %) (= :ok (:type %))) history))]
    {:valid? (if (= key-count ok) true :unknown)
     :ok     ok}))

(defn workload
  "test map に混ぜる部分"
  [opts]
  {:client          (Client. nil nil)
   ;; 3 threads / key
   :generator       (independent/concurrent-generator
                     3 (range key-count)
                     (fn [_k] (->> (gen/mix [r w cas]) (gen/limit 10))))
   ;; 障害注入を終えて安定してからキーを読み出す
   :final-generator (for [k (range key-count)]
                      {:f :read :value (independent/tuple k nil) :final? true})
   :checker         (checker/compose
                     {:final-read (fn-checker check-final-read)
                      :linear     (independent/checker
                                   (checker/linearizable {:model     (model/cas-register 0)
                                                          :algorithm :linear}))})})

