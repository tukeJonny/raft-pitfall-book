(ns jepsen.raft.set-full
  "lost-writeと同じことを、Jepsenのset-fullで確かめる処理"
  (:require [clojure.string :as str]
            [jepsen.checker :as checker]
            [jepsen.history :as h]
            [jepsen.raft.power :as power]))

(defn- element [[k v]] (str "PUT " k " " v))

(defn- power-cut-line?
  [line]
  (let [[cmd k] (str/split (str line) #" ")]
    (and (= "PUT" cmd) (some? (parse-long (str k))) (power/power-cut-key? (parse-long k)))))

(def ^:private reader 1000000000)

(defn as-set-history
  [history]
  (let [final  (->> history
                    (filter #(and (= :nemesis (:process %)) (= :final-log (:f %)) (map? (:value %))))
                    last)
        leader (->> (vals (:value final))
                    (filter #(= "leader" (:role %)))
                    (sort-by :term)
                    last)
        adds   (->> history
                    (filter #(and (integer? (:process %))
                                  (= :write (:f %))
                                  (power/power-cut-key? (first (:value %)))))
                    (map #(-> (into {} %) (dissoc :index) (assoc :f :add :value (element (:value %))))))
        read   (when leader
                 (let [v (->> (:log leader) (map second) (filter power-cut-line?) vec)]
                   [{:type :invoke :f :read :process reader :time (:time final) :value nil}
                    {:type :ok :f :read :process reader :time (:time final) :value v}]))]
    (h/history (vec (concat adds read)))))

(defn checker
  []
  (reify checker/Checker
    (check [_ test history opts]
      (let [sh  (as-set-history history)
            r   (checker/check (checker/set-full) test sh opts)
            seen (->> sh (filter #(and (= :ok (:type %)) (= :read (:f %)))) last :value set)
            info (->> sh (filter #(and (= :info (:type %)) (= :add (:f %)))) (map :value))]
        (assoc r
               :never-read     (take 10 (:never-read r))
               :info-count     (count info)
               :info-survived  (count (filter seen info)))))))
