(ns jepsen.raft.power
  "電源断を起こす処理。３台は１台のマシンで動いているので、まとめて落とす"
  (:require [jepsen.generator :as gen]
            [jepsen.independent :as independent]
            [jepsen.nemesis :as n]
            [jepsen.raft.client :as c]
            [jepsen.raft.db :as db]
            [jepsen.raft.lazyfs :as lazyfs]
            [jepsen.raft.nemesis :as nemesis]))

(defn power-cut! [procs]
  (let [ps (vals @procs)]
    (doseq [p ps] (.destroyForcibly ^Process p))
    (doseq [p ps] (.waitFor ^Process p)))
  {:killed (sort (keys @procs)) :cleared (lazyfs/clear-cache!)})

(defn- latest-term [nodes]
  (apply max 0 (keep #(:term (c/status-once %)) nodes)))

(defn cut-on-vote!
  [procs nodes]
  (let [before (latest-term nodes)
        leader (nemesis/await-leader nodes)]
    (when leader (c/isolate! leader))
    (let [others (vec (remove #{leader} nodes))
          conns  (vec (keep #(try (c/open %) (catch Exception _ nil)) others))
          seen   (loop [i 0]
                   (let [s (->> conns
                                (keep #(try (c/status %) (catch Exception _ nil)))
                                (filter #(< before (:term %)))
                                first)]
                     (cond s s
                           (< i 5000) (do (Thread/sleep 1) (recur (inc i)))
                           :else nil)))
          cut    (power-cut! procs)]
      (doseq [conn conns] (c/close conn))
      (assoc cut :isolated leader :term-before before
             :saw (select-keys seen [:name :term :role :voted_for])))))

(defn- ask-once [node line]
  (try
    (let [conn (c/open node)]
      (try (c/request conn line) (finally (c/close conn))))
    (catch Exception _ nil)))

(defn await-leader! [nodes]
  (loop [i 0]
    (let [leader (->> nodes
                      (keep #(ask-once % "STATUS"))
                      (filter #(= "leader" (:role %)))
                      (sort-by :term)
                      last)]
      (cond leader (do (Thread/sleep 1000) (:name leader))
            (< i 100) (do (Thread/sleep 200) (recur (inc i)))
            :else :no-leader))))

(defn final-log!
  [nodes]
  (loop [i 0]
    (let [logs (into {} (for [node nodes] [node (ask-once node "LOG")]))]
      (if (or (some #(= "leader" (:role %)) (vals logs)) (<= 20 i))
        logs
        (do (Thread/sleep 300) (recur (inc i)))))))

(defn nemesis
  [db]
  (reify n/Nemesis
    (setup! [this test] this)
    (invoke! [_ test op]
      (case (:f op)
        :power-cut    (assoc op :value (power-cut! (:procs db)))
        :cut-on-vote  (assoc op :value (cut-on-vote! (:procs db) (:nodes test)))
        :power-on     (assoc op :value (into {} (for [node (:nodes test)]
                                                  [node (db/start-node! (:procs db) node)])))
        :await-leader (assoc op :value (await-leader! (:nodes test)))
        :final-log    (assoc op :value (final-log! (:nodes test)))))
    (teardown! [_ test])
    n/Reflection
    (fs [_] #{:power-cut :cut-on-vote :power-on :await-leader :final-log})))

(defn vote-scenario
  [n]
  (when (pos? n)
    (gen/phases
     (for [_ (range n)]
       (gen/any
        (gen/nemesis (gen/phases {:type :info :f :cut-on-vote}
                                 {:type :info :f :power-on}
                                 {:type :info :f :await-leader}))
        (gen/clients (->> (gen/repeat {:f :status})
                          (gen/on-threads #{0 1 2})
                          (gen/delay 1/500)
                          (gen/time-limit 7))))))))

(def first-key 1000001)

(defn power-cut-key? [k] (>= k first-key))

(defn scenario
  [n]
  (let [seq-no (atom 0)]
    (gen/phases
     (for [i (range n)
           :let [k (+ first-key i)]]
       (gen/phases
        (gen/nemesis {:type :info :f :await-leader})
        (gen/any
         (gen/clients (->> (fn [] {:f :write :value (independent/tuple k (swap! seq-no inc))})
                           (gen/on-threads #{0 1 2})
                           (gen/time-limit 0.6)))
         (gen/nemesis (gen/phases (gen/sleep 0.5) {:type :info :f :power-cut})))
        (gen/nemesis {:type :info :f :power-on})
        (gen/nemesis {:type :info :f :await-leader})
        (gen/clients (->> (gen/repeat {:f :read :value (independent/tuple k nil)})
                          (gen/delay 0.2)
                          (gen/limit 10)))))
     (gen/nemesis {:type :info :f :await-leader})
     (gen/nemesis {:type :info :f :final-log}))))
