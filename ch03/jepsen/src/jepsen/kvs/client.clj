(ns jepsen.kvs.client
  "KVSノードとTCPでおしゃべりする実装"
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

(defn close [conn] (.close ^Socket (:sock conn)))

(defn- read-line!
  [conn]
  (let [line (try (.readLine ^BufferedReader (:in conn))
                  (catch SocketTimeoutException e
                    (throw (IOException. "Read timed out" e))))]
    (or line (throw (IOException. "Disconnected.")))))

(defn request
  [conn line]
  ;; write request
  (.print (:out conn) (str line "\n"))
  (.flush (:out conn))
  ;; read response
  (json/read-str (read-line! conn) :key-fn keyword))

(defn request-once
  [node line]
  (let [conn (open node)]
    (try (request conn line) (finally (close conn)))))

(defn status-once
  [node]
  (try (request-once node "STATUS")
       (catch Exception _ nil)))

(defn await-ready
  [node]
  (loop [n 0]
    (cond (status-once node) :ready
          (< n 75) (do (Thread/sleep 200) (recur (inc n)))
          :else (throw (ex-info "STATUS query failed" {:node node})))))


