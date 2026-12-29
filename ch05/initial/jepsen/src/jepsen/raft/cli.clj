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
            [jepsen.raft.status :as status]))

(def nodes ["n1" "n2" "n3"])

(def all-checks (set (keys status/election-checks)))

(def check-names (str/join ", " (sort (map name all-checks))))

(defn parse-checks [s]
  (if (= "all" s) all-checks (set (map keyword (str/split s #",")))))

(def cli-opts
  [[nil "--checks NAMES" (str "指定可能なチェック一覧: " check-names)
    :default all-checks
    :parse-fn parse-checks
    :validate [#(every? all-checks %) (str "all か、次から選ぶ: " (str/join ", " (map name all-checks)))]]])

(defn raft-test
  [opts]
  (let [db       (db/db)
        workload (status/workload opts)
        nemesis  (nemesis/package {:db db :interval 8})]
    (merge tests/noop-test
           opts
           {:name        "raft"
            :nodes       nodes
            :ssh         {:dummy? true}
            :concurrency (count nodes)
            :db          db
            :client      (:client workload)
            :nemesis     (:nemesis nemesis)
            :checker     (:checker workload)
            :generator   (gen/phases
                          (->> (:generator workload)
                               (gen/stagger 1/10)
                               (gen/nemesis (:generator nemesis))
                               (gen/time-limit (:time-limit opts)))
                          (gen/nemesis (:final-generator nemesis)))})))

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

