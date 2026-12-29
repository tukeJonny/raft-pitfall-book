(defproject jepsen.raft "0.1.0"
  :description "Jepsen"
  :dependencies [[org.clojure/clojure "1.12.0"]
                 [jepsen "0.3.15"]
                 [org.clojure/data.json "2.5.2"]]
  :main jepsen.raft.cli
  :jvm-opts ["-Djava.awt.headless=true" "-Dfile.encoding=UTF-8" "-Dstdout.encoding=UTF-8" "-Dstderr.encoding=UTF-8"])
