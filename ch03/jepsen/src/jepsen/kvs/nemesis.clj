(ns jepsen.kvs.nemesis
  "障害起こすくん"
  (:require [jepsen.nemesis.combined :as nc]))

(defn package
  [{:keys [db faults interval]}]
  (nc/db-package {:db       db
                  :faults   faults
                  :interval interval ;; 障害を起こすインターバル
                  :kill     {:targets [:one]} ;; １ノード狙う
                  :pause    {:targets [:one]}})) ;; １ノードを狙う
