(ns test-arxana-attestation-paging
  (:require [clojure.edn :as edn]
            [clojure.test :refer [deftest is run-tests]]
            [futon1b-arxana-index :as index]
            [futon1b-arxana :as arxana]
            [futon1b-server :as server]
            [next.jdbc :as jdbc]
            [xtdb.node :as xtn])
  (:import [java.io File]))

(def subject "arxana:clusion:sha256:paging-subject")

(defn- fixture [rows]
  (let [file (File/createTempFile "arxana-attestation-paging-" ".db")
        _ (.delete file)
        idx (index/open-index (.getPath file))
        node (xtn/start-node)]
    (index/rebuild! idx node)
    (doseq [[at id] rows]
      (jdbc/execute! (:ds idx) ["INSERT INTO arxana_att VALUES(?,?,?)" subject at id]))
    {:file file :index idx :node node}))

(defn- close! [{:keys [file node]}]
  (.close node)
  (.delete file))

(defn- page-all [idx node limit]
  (loop [after nil pages []]
    (let [page (index/attestations idx node subject limit after)
          pages (conj pages page)]
      (if-let [next-after (:next-after page)]
        (recur next-after pages)
        pages))))

(defn- expected-ids [rows]
  ;; SQLite TEXT DESC puts non-empty ISO strings before ""; ATT-ID DESC
  ;; provides the complete order within every equal event-time group.
  (mapv second (sort-by (juxt first second) #(compare %2 %1) rows)))

(deftest keyset-pages-a-real-sqlite-index
  (let [rows (for [n (range 450)]
               [(format "2026-12-20T00:%02d:%02d.000Z" (quot n 60) (mod n 60))
                (format "att-%03d" n)])
        f (fixture rows)]
    (try
      (let [pages (page-all (:index f) (:node f) 200)
            ids (mapcat :attestation-ids pages)]
        (is (= [200 200 50] (mapv (comp count :attestation-ids) pages)))
        (is (= 450 (count ids)))
        (is (= 450 (count (distinct ids))))
        (is (= (mapv second (sort-by (juxt first second) #(compare %2 %1) rows))
               (vec ids)))
        (is (nil? (:next-after (last pages)))))
      (finally (close! f)))))

(deftest equal-event-times-cross-a-page-without-loss
  (let [rows (for [n (range 205)] ["2026-12-20T00:00:00.000Z" (format "same-%03d" n)])
        f (fixture rows)]
    (try
      (let [pages (page-all (:index f) (:node f) 200)
            ids (vec (mapcat :attestation-ids pages))]
        (is (= 205 (count ids)))
        (is (= 205 (count (distinct ids))))
        (is (= (vec (reverse (sort (map second rows)))) ids)))
      (finally (close! f)))))

(deftest empty-event-times-page-by-attestation-id
  ;; 6dd2ade produced ["" id], then its HTTP validator rejected that cursor.
  (let [rows (for [n (range 450)] ["" (format "empty-%03d" n)])
        f (fixture rows)]
    (try
      (let [pages (page-all (:index f) (:node f) 200)
            ids (vec (mapcat :attestation-ids pages))]
        (is (= [200 200 50] (mapv (comp count :attestation-ids) pages)))
        (is (= (expected-ids rows) ids))
        (is (= 450 (count (distinct ids)))))
      (finally (close! f)))))

(deftest mixed-empty-and-iso-times-cross-both-boundaries
  ;; 6dd2ade rejected the cursor as soon as traversal entered the "" group.
  (let [rows (concat (for [n (range 75)]
                       ["2026-12-20T00:00:00Z" (format "dated-%03d" n)])
                     (for [n (range 375)] ["" (format "empty-%03d" n)]))
        f (fixture rows)]
    (try
      (let [pages (page-all (:index f) (:node f) 75)
            ids (vec (mapcat :attestation-ids pages))]
        (is (= (expected-ids rows) ids))
        (is (= 450 (count (distinct ids))))
        (is (= ["dated-000" "empty-374"]
               [(last (:attestation-ids (first pages)))
                (first (:attestation-ids (second pages)))])))
      (finally (close! f)))))

(deftest every-server-cursor-round-trips-through-validation
  ;; 6dd2ade failed this property for every cursor whose event-time was "".
  (let [rows (concat (for [n (range 35)]
                       ["2026-12-20T00:00:00Z" (format "dated-%03d" n)])
                     (for [n (range 215)] ["" (format "empty-%03d" n)]))
        f (fixture rows)]
    (try
      (let [cursors (keep :next-after (page-all (:index f) (:node f) 37))]
        (is (seq cursors))
        (is (every? #(= % (#'server/attestation-after {:after %})) cursors)))
      (finally (close! f)))))

(deftest no-cursor-shape-and-between-page-insert
  (let [rows (for [n (range 201)] [(format "2026-12-20T00:00:%02d.000Z" (mod n 60))
                                    (format "base-%03d" n)])
        f (fixture rows)]
    (try
      (let [first-page (index/attestations (:index f) (:node f) subject 200)
            cursor (:next-after first-page)]
        (is (= {:status :ok :limit 200 :total 201 :truncated? true}
               (select-keys first-page [:status :limit :total :truncated?])))
        (jdbc/execute! (get-in f [:index :ds])
                       ["INSERT INTO arxana_att VALUES(?,?,?)"
                        subject "9999-12-31T23:59:59.999Z" "inserted-newer"])
        (let [second-page (index/attestations (:index f) (:node f) subject 200 cursor)]
          ;; Keyset traversal intentionally does not move backwards for a newer
          ;; concurrent insert. Its changed :total makes a complete reader refuse.
          (is (not-any? #{"inserted-newer"} (:attestation-ids second-page)))
          (is (= 202 (:total second-page)))))
      (finally (close! f)))))

(deftest malformed-after-is-a-typed-http-refusal
  (with-open [node (xtn/start-node)]
    (let [file (File/createTempFile "arxana-attestation-http-" ".db")
          _ (.delete file)
          srv (server/start-server! {:node node :port 0 :arxana-index-path (.getPath file)})
          url (str "http://127.0.0.1:" (.getPort (.getAddress srv)) "/api/alpha/arxana/query")
          client (java.net.http.HttpClient/newHttpClient)
          request (-> (java.net.http.HttpRequest/newBuilder (java.net.URI/create url))
                      (.header "x-arxana-principal" arxana/service-principal)
                      (.POST (java.net.http.HttpRequest$BodyPublishers/ofString
                              (pr-str {:query/type :attestations :subject-id subject
                                       :after ["only-one"]})))
                      .build)
          response (.send client request (java.net.http.HttpResponse$BodyHandlers/ofString))
          body (edn/read-string (.body response))]
      (try
        (is (= 400 (.statusCode response)))
        (is (= :invalid-attestation-cursor (get-in body [:error :reason])))
        (finally (server/stop-server! srv) (.delete file))))))

(defn -main [& _]
  (let [result (run-tests 'test-arxana-attestation-paging)]
    (shutdown-agents)
    (when (pos? (+ (:fail result) (:error result)))
      (System/exit 1))))
