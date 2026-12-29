(ns jepsen.kvs.db
  "KVSノードを起動したり停止したりkillしたりする"
  (:require [clojure.java.io :as io]
            [clojure.java.shell :refer [sh]]
            [jepsen.db :as db]
            [jepsen.kvs.client :as c]))

;; mix.exsのパス
(def dir "..")

;; ログファイル名
(defn log-file [node] (io/file (str node ".log")))

(defn signal-node! [proc sig]
  (sh "kill" sig (str (.pid proc))))

(defn start-node!
  "ノードを起動して起動完了を待機する"
  [procs node]
  (if (some-> (get @procs node) .isAlive)
    :already-running
    (let [pb (doto (ProcessBuilder. ["mix" "run" "--no-halt"])
               (.directory (io/file dir))
               (.redirectErrorStream true)
               (.redirectOutput (java.lang.ProcessBuilder$Redirect/appendTo (log-file node))))]
      (.put (.environment pb) "NODE" node)
      (swap! procs assoc node (.start pb))
      (c/await-ready node)
      :started)))

(defn kill-node! [procs node]
  (when-let [p (get @procs node)]
    (.destroyForcibly p)   ;; SIGKILLでプロセスを落とす
    (.waitFor p))
  :killed)

(defrecord DB [procs]
  db/DB
  (setup! [_ test node]
    (io/delete-file (io/file dir "data" node "log") true)
    (start-node! procs node))
  (teardown! [_ test node]
    (kill-node! procs node))

  db/Kill
  (start! [_ test node] (start-node! procs node))
  (kill! [_ test node] (kill-node! procs node))

  db/Pause
  (pause! [_ test node]
    (some-> (get @procs node) (signal-node! "-STOP"))
    :paused)
  (resume! [_ test node]
    (some-> (get @procs node) (signal-node! "-CONT"))
    :resumed))

(defn db [] (DB. (atom {})))

