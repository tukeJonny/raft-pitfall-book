(ns jepsen.raft.power-cut
  "電源断つきのJepsenテスト実装"
  (:require [clojure.java.shell :refer [sh]]
            [jepsen.cli :as cli]
            [jepsen.generator :as gen]
            [jepsen.nemesis :as n]
            [jepsen.raft.cli :as base]
            [jepsen.raft.client :as c]
            [jepsen.raft.db :as db]
            [jepsen.raft.lazyfs :as lazyfs]
            [jepsen.raft.power :as power]))

(defn power-test
  [opts]
  (let [t (base/raft-test opts)]
    (-> t
        (assoc :name (str (:name t) "-power-cut"))
        (update :nemesis #(n/compose [% (power/nemesis (:db t))]))
        (update :generator #(gen/phases % (power/vote-scenario (:vote-cuts opts)))))))

(def opt-spec
  [[nil "--vote-cuts N"
    "投票直後の電源断の回数"
    :default 0
    :parse-fn parse-long
    :validate [#(and % (<= 0 %)) "0 以上の整数"]]])

(defn -main [& args]
  (when-let [left (seq (filter c/status-once base/nodes))]
    (System/exit 2))
  (let [r (sh "mix" "compile" :dir db/dir)]
    (when-not (zero? (:exit r))
      (println (:out r) (:err r))
      (System/exit 2)))
  (when (= "test" (first args))
    (try (lazyfs/mount!)
         (catch Exception e
           (println "lazyfs:" (.getMessage e))
           (System/exit 2)))
    (.addShutdownHook (Runtime/getRuntime) (Thread. ^Runnable lazyfs/unmount!)))
  (cli/run! (merge (cli/single-test-cmd {:test-fn power-test :opt-spec (concat base/cli-opts opt-spec)})
                   (cli/serve-cmd))
            args))
