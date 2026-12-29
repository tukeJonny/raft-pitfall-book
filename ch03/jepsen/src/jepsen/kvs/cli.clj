(ns jepsen.kvs.cli
  "Jepsen test"
  (:require [clojure.java.shell :refer [sh]]
            [clojure.string :as str]
            [jepsen.cli :as cli]
            [jepsen.generator :as gen]
            [jepsen.tests :as tests]
            [jepsen.kvs.client :as c]
            [jepsen.kvs.db :as db]
            [jepsen.kvs.nemesis :as nemesis]
            [jepsen.kvs.register :as register]))

(def nodes ["n1" "n2" "n3"])

(def cli-opts
  "lein run test のオプション"
  [[nil "--faults FAULTS" "none (default)、kill、pause、kill,pause"
    :default #{}
    :parse-fn #(if (= "none" %) #{} (set (map keyword (str/split % #","))))
    :validate [#(every? #{:kill :pause} %) "none、kill、pause、kill,pause のどれかでなければなりません"]]
   [nil "--servers N" "ノード数(1 ~ 3)"
    :default 1
    :parse-fn parse-long
    :validate [#{1 2 3} "[1, 3]の範囲の値でなければなりません"]]])

(defn kvs-test
  "受け取ったオプションをJepsenに渡すテストのマップ構造に変換"
  [opts]
  (let [db       (db/db)
        workload (register/workload opts)
        nemesis  (nemesis/package {:db db :faults (:faults opts) :interval 3})]
    (merge tests/noop-test
           opts
           {:name        "kvs"
            :nodes       (take (:servers opts) nodes)
            :ssh         {:dummy? true}
            :concurrency 6
            :db          db
            :client      (:client workload)
            :nemesis     (:nemesis nemesis)
            :checker     (:checker workload)
            :generator   (gen/phases
                          (->> (:generator workload)
                               (gen/stagger 1/10) ;; 操作の間隔をavg 0.1秒くらい開けたりする
                               (gen/nemesis (:generator nemesis)) ;; 障害を起こさせる
                               (gen/time-limit (:time-limit opts))) ;; 操作にタイムリミットを設ける
                          (gen/nemesis (:final-generator nemesis)) ;; 故障を打ち止めにして
                          (gen/sleep 3) ;; 待機
                          (->> (:final-generator workload) ;; 最終状態の取得
                               (gen/stagger 1/20)
                               (gen/clients)))})))

(defn -main [& args]
  ;; compile
  (let [r (sh "mix" "compile" :dir db/dir)]
    (when-not (zero? (:exit r))
      (println (:out r) (:err r))
      (System/exit 2)))
  ;; run
  (cli/run! (merge (cli/single-test-cmd {:test-fn kvs-test, :opt-spec cli-opts})
                   (cli/serve-cmd))
            args))

