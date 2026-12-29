(ns jepsen.raft.db
  "ノードの起動・停止操作を定義する (dbっていうのは納得できないと思うけど、Jepsenのテスト対象のことを示しています)"
  (:require [clojure.java.io :as io]
            [clojure.java.shell :refer [sh]]
            [jepsen.db :as db]
            [jepsen.raft.client :as c]))

(def dir "../elixir")

(defn log-file [node] (io/file (str node ".log")))

(defn signal-node! [proc sig]
  (sh "kill" sig (str (.pid proc))))

;; 指定ノードを起動する。procsには起動したノードのProcessを登録しておく(あとで操作できるように)
(defn start-node! [procs node]
  (if (some-> (get @procs node) .isAlive)
    :already-running ; すでに動いているならなにもしない
    (let [pb (doto (ProcessBuilder. ["mix" "run" "--no-halt"]) ; 動いていないのなら、起動する
               (.directory (io/file dir))
               (.redirectErrorStream true)
               (.redirectOutput (java.lang.ProcessBuilder$Redirect/appendTo (log-file node))))]
      (.put (.environment pb) "NODE" node)
      ;; procsにProcessを登録
      (swap! procs assoc node (.start pb))
      :started)))

;; 指定ノードを停止する。
(defn kill-node! [procs node]
  (when-let [p (get @procs node)]
    (signal-node! p "-CONT")
    (.destroyForcibly p) ; = SIGKILL
    (.waitFor p))
  :killed)

;; db/DBを実装する。procsを持ち、setupやteardownで起動・停止ができる
(defrecord DB [procs]   ; procs: (atom {node java.lang.Process})
  db/DB
  (setup! [_ test node]
    (doseq [f ["log" "meta"]]
      (io/delete-file (io/file dir "data" node f) true))
    (start-node! procs node)
    (c/await-ready node))
  (teardown! [_ test node]
    (kill-node! procs node))
 
  ;; ノードを起動・停止する
  db/Kill
  (start! [_ test node] (start-node! procs node))
  (kill! [_ test node] (kill-node! procs node))
 
  ;; シグナル送出によってノードの停止・再開を行う
  db/Pause
  (pause! [_ test node]
    (some-> (get @procs node) (signal-node! "-STOP"))
    :paused)
  (resume! [_ test node]
    (some-> (get @procs node) (signal-node! "-CONT"))
    :resumed))
 
(defn db [] (DB. (atom {})))
