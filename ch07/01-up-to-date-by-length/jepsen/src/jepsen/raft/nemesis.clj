(ns jepsen.raft.nemesis
  "障害起こすくん"
  (:require [jepsen.db :as db]
            [jepsen.nemesis :as n]
            [jepsen.nemesis.combined :as nc]
            [jepsen.raft.client :as c]))


(defn find-leader
  "termがいちばん大きいleaderを探す"
  [nodes]
  (->> nodes
       (keep c/status-once)
       (filter #(= "leader" (:role %)))
       (sort-by :term)
       last
       :name))

(defn await-leader
  "leaderが見つかるまで待つ"
  [nodes]
  (loop [i 0]
    (or (find-leader nodes)
        (when (< i 10)
          (Thread/sleep 300)
          (recur (inc i))))))

(defn isolate-nemesis
  "leaderを孤立させたり、孤立をやめたりする"
  []
  (let [isolated (atom nil)]
    (reify
      n/Reflection
      (fs [_] #{:isolate-leader :restart-others :heal})

      n/Nemesis
      (setup! [this test] this)

      (invoke! [_ test op]
        (case (:f op)
          :isolate-leader
          (let [target (await-leader (:nodes test))]
            (reset! isolated target)
            (when target (c/isolate! target))
            (assoc op :value (or target :no-leader)))

          :restart-others
          (let [others (vec (remove #{@isolated} (:nodes test)))]
            (doseq [node others] (db/kill! (:db test) test node))
            (doseq [node others] (db/start! (:db test) test node))
            (assoc op :value others))

          :heal
          (assoc op :value (into (sorted-map)
                                 (for [node (:nodes test)]
                                   [node (if (c/heal! node) :healed :no-answer)])))))

      ;; 孤立を残さない
      (teardown! [_ test]
        (doseq [node (:nodes test)] (c/heal! node))))))

(defn package
  [{:keys [db interval faults]}]
  (let [p (nc/db-package {:db       db
                          :faults   faults
                          :interval interval
                          :kill     {:targets [:one]}
                          :pause    {:targets [:one]}})]
    (assoc p :nemesis (n/compose [(:nemesis p) (isolate-nemesis)]))))
