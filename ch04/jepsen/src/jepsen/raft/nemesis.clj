(ns jepsen.raft.nemesis
  "障害起こすくん"
  (:require [jepsen.nemesis.combined :as nc]))


(defn package
  "ときどき 1 台を一時停止 (SIGSTOP) して、しばらくしたら再開する"
  [{:keys [db interval]}]
  (nc/db-package {:db       db
                  :faults   #{:pause}
                  :interval interval
                  :pause    {:targets [:one]}}))
