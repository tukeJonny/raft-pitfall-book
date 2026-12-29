(ns jepsen.raft.lazyfs
  "LazyFSのマウント・アンマウント操作を定義する"
  (:require [clojure.java.io :as io]
            [clojure.java.shell :refer [sh]]
            [clojure.string :as str]))

(defn- abs-path [path] (.getCanonicalPath (io/file path)))

(def mnt (abs-path "../elixir/data"))
(def root (abs-path "../elixir/data.lazyfs"))
(def toml (abs-path "lazyfs.toml"))
(def fifo (abs-path "lazyfs-faults.fifo"))
(def fifo-done (abs-path "lazyfs-faults-done.fifo"))
(def log-file (abs-path "lazyfs.log"))

(defn bin []
  (or (System/getenv "LAZYFS_BIN") "lazyfs"))

(defn mounted?
  []
  (zero? (:exit (sh "mountpoint" "-q" mnt))))

(defn unmount! []
  (when (mounted?)
    (let [r (sh "fusermount3" "-u" mnt)]
      (when-not (zero? (:exit r))
        (sh "fusermount3" "-uz" mnt)))))

(defn- write-toml! []
  (spit toml (str "[faults]\n"
                  "fifo_path=\"" fifo "\"\n"
                  "fifo_path_completed=\"" fifo-done "\"\n"
                  "[cache]\n"
                  "apply_eviction=false\n"
                  "[cache.simple]\n"
                  "custom_size=\"512mb\"\n"
                  "blocks_per_page=1\n"
                  "[filesystem]\n"
                  "log_all_operations=false\n"
                  "logfile=\"" log-file "\"\n")))

(defn mount!
  []
  (unmount!)
  (doseq [f [fifo fifo-done]] (io/delete-file f true))
  (.mkdirs (io/file mnt))
  (.mkdirs (io/file root))
  (write-toml!)
  (let [pb (doto (ProcessBuilder. [(bin) mnt "--config-path" toml
                                   "-o" "modules=subdir" "-o" (str "subdir=" root) "-s"])
             (.redirectErrorStream true)
             (.redirectOutput (java.lang.ProcessBuilder$Redirect/appendTo (io/file log-file))))]
    (try (.start pb)
         (catch java.io.IOException e
           (throw (ex-info (str "lazyfs を起動できなかった (" (bin) ")。PATH に lazyfs があるか、"
                                "LAZYFS_BIN の場所が正しいかを見る: " (.getMessage e)) {})))))
  (loop [i 0]
    (cond (mounted?) :ok
          (< i 50) (do (Thread/sleep 100) (recur (inc i)))
          :else (throw (ex-info (str "lazyfs を mount できなかった。" log-file " を見る") {}))))
  (loop [i 0]
    (when (and (not (.exists (io/file fifo))) (< i 50))
      (Thread/sleep 100) (recur (inc i))))
  (spit (io/file mnt ".probe") "x")
  (when (pos? (.length (io/file root ".probe")))
    (throw (ex-info "data/がLazyFSの上になっていない" {})))
  (.delete (io/file mnt ".probe"))
  :mounted)

(defn clear-cache!
  []
  (let [done (future (with-open [r (io/reader fifo-done)] (.readLine r)))]
    (Thread/sleep 50)
    (with-open [w (io/writer fifo)] (.write w "lazyfs::clear-cache\n"))
    (let [line (deref done 5000 :clear-timeout)]
      (if (= :clear-timeout line)
        (do (future-cancel done) :clear-timeout)
        (str/trim line)))))
