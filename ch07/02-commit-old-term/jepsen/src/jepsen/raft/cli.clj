(ns jepsen.raft.cli
  "Jepsenテスト実装"
  (:require [clojure.java.shell :refer [sh]]
            [clojure.string :as str]
            [jepsen.cli :as cli]
            [jepsen.generator :as gen]
            [jepsen.tests :as tests]
            [jepsen.raft.client :as c]
            [jepsen.raft.db :as db]
            [jepsen.raft.nemesis :as nemesis]
            [jepsen.raft.status :as status]
            [jepsen.raft.log :as log]
            [jepsen.raft.register :as register]))

(def nodes ["n1" "n2" "n3"])

(def workloads
  {"election" [status/workload (count nodes)]
   "log"      [log/workload (count nodes)]
   "kv"       [register/workload (* 4 (count nodes))]})

(def all-checks (set (keys status/election-checks)))

(def check-names (str/join ", " (sort (map name all-checks))))

(defn parse-checks [s]
  (if (= "all" s) all-checks (set (map keyword (str/split s #",")))))

(def cli-opts
  [[nil "--workload NAME" "ワークロード"
    :default "election"
    :validate [workloads "election, log, kv"]]
   [nil "--checks NAMES" (str "指定可能なチェック一覧: " check-names)
    :default all-checks
    :parse-fn parse-checks
    :validate [#(every? all-checks %) (str "all or " (str/join ", " (map name all-checks)))]]
   [nil "--faults FAULTS" "障害の種類"
    :default "pause"
    :validate [#{"pause" "isolate" "mixed"} "pause, isolate, mixed"]]])

(def isolate-only
  (gen/cycle [(gen/sleep 2)
              {:type :info, :f :isolate-leader}
              (gen/sleep 3)
              {:type :info, :f :heal}]))

;; leaderを孤立させて戻し、古いleaderが居座る状況にならないかチェックする
(defn stale-scenario [workload]
  [(gen/sleep 3)
   (gen/nemesis {:type :info, :f :isolate-leader}) ;; isolate
   (gen/sleep 3)
   (gen/nemesis {:type :info, :f :heal}) ;; heal
   (gen/sleep 3)
   (gen/clients (:final-generator workload))])

(defn restart-scenario [workload]
  [(->> (:generator workload)
        (gen/stagger 1/10)
        (gen/time-limit 13)
        (gen/nemesis [(gen/sleep 3)
                      {:type :info, :f :isolate-leader}
                      {:type :info, :f :restart-others}
                      (gen/sleep 4)
                      {:type :info, :f :heal}
                      (gen/sleep 3)]))])

(defn raft-test
  [opts]
  (let [db       (db/db)
        [make-workload concurrency] (workloads (:workload opts))
        workload (make-workload opts)
        nemesis  (nemesis/package {:db db :interval 8 :faults (if (= "mixed" (:faults opts)) #{:kill :pause} #{:pause})})]
    (merge tests/noop-test
           opts
           {:name        "raft"
            :nodes       nodes
            :ssh         {:dummy? true}
            :concurrency concurrency
            :db          db
            :client      (:client workload)
            :nemesis     (:nemesis nemesis)
            :checker     (:checker workload)
            :generator   (apply gen/phases
                                (concat
                                 [(->> (:generator workload)
                                       (gen/stagger 1/10)
                                       (gen/nemesis (if (= "isolate" (:faults opts)) isolate-only (:generator nemesis)))
                                       (gen/time-limit (:time-limit opts)))
                                  (gen/nemesis (:final-generator nemesis))]
                                 (when (:stale-leader (:checks opts)) (stale-scenario workload))
                                 (when (:persistent-state (:checks opts)) (restart-scenario workload))))})))

(defn -main [& args]
  (when-let [left (seq (filter c/status-once nodes))]
    (System/exit 2))
  (let [r (sh "mix" "compile" :dir db/dir)]
    (when-not (zero? (:exit r))
      (println (:out r) (:err r))
      (System/exit 2)))
  (cli/run! (merge (cli/single-test-cmd {:test-fn raft-test, :opt-spec cli-opts})
                   (cli/serve-cmd))
            args))

