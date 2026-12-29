(ns jepsen.raft.client
  "ノードとのおしゃべりプリミティブ"
  (:require [clojure.data.json :as json])
  (:import (java.io BufferedReader InputStreamReader IOException PrintWriter)
           (java.net InetSocketAddress Socket SocketTimeoutException)))

(defn port [node] (+ 5000 (parse-long (subs node 1))))

(defn open
  [node]
  (let [sock (Socket.)]
    (.connect sock (InetSocketAddress. "127.0.0.1" (int (port node))) 300)
    (.setSoTimeout sock 500)
    {:sock sock
     :out  (PrintWriter. (.getOutputStream sock) true)
     :in   (BufferedReader. (InputStreamReader. (.getInputStream sock)))}))

(defn- read-line!
  [conn]
  (let [line (try (.readLine ^BufferedReader (:in conn))
                  (catch SocketTimeoutException e
                    (throw (IOException. "Read timed out" e))))]
    (or line (throw (IOException. "Disconnected.")))))

(defn close [conn] (.close ^Socket (:sock conn)))

(defn status
  [conn]
  (.print (:out conn) "STATUS\n") ; send
  (.flush (:out conn))
  (let [line (read-line! conn)] ; receive
    (-> (json/read-str line :key-fn keyword))))

(defn request
  [conn line]
  (.print (:out conn) (str line "\n"))
  (.flush (:out conn))
  (let [line (read-line! conn)]
    (json/read-str line :key-fn keyword)))

(defn command-once
  [node line]
  (try
    (let [conn (open node)]
      (try (request conn line) (finally (close conn))))
    (catch Exception _ nil)))

(defn isolate!
  [node]
  (command-once node "ISOLATE"))

(defn heal!
  [node]
  (command-once node "HEAL"))

(defn status-once
  [node]
  (try
    (let [conn (open node)]
      (try (status conn) (finally (close conn))))
    (catch Exception _ nil)))

(defn await-ready
  [node]
  (loop [n 0]
    (cond (status-once node) :ready
          (< n 75) (do (Thread/sleep 200) (recur (inc n)))
          :else (throw (ex-info "failed to await for ready" {:node node})))))
