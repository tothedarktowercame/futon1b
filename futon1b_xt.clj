;; futon1b-xt — shared XTDB 2 query helper.
;;
;; XTDB 2.1.0 errors with "Not all variables in expression are in scope"
;; when a query references a column on a table NO doc has ever been written
;; to (the table doesn't exist yet, so the column can't bind). On a fresh
;; operational-first store every first-touch read hits this — including the
;; hyperedge no-op guard's read-before-first-ever-write and /health. Treat
;; exactly that error as an empty result; everything else propagates.
(ns futon1b-xt
  (:require [clojure.string :as str]
            [xtdb.api :as xt]
            [next.jdbc :as jdbc]
            [xtdb.next.jdbc :as xt-jdbc])
  (:import [java.sql Connection]
           [java.util.concurrent Executors Semaphore ThreadFactory TimeUnit]
           [xtdb.api DataSource]))

;; 4 -> 8 on 2026-11-12 (Joe's go; claude-13). The 4 dates from the
;; 2026-07-22 brown-out on a 4 GB heap; futon1b now has 8 GB and Zone 32
;; cores. With 4, the scope re-ingest, the hx catch-up and entity-write
;; presence checks held every permit (free permits sampled 0,2,2,0,0) and a
;; memory text search took ~20 s. The live JVM was widened the same day by
;; releasing 4 extra permits on the defonce semaphore (no restart).
(def ^:private query-width 8)

(defonce ^:private query-permits
  ;; One process-wide budget for pgwire queries. Per-request futures otherwise
  ;; multiply the HTTP worker count (four requests x four hydrations = sixteen
  ;; concurrent XTDB queries), precisely the convoy that caused the 2026-07-22
  ;; brown-out. Fair acquisition keeps point reads and writes from starving.
  (Semaphore. query-width true))

(defn query-permits-available
  "Free XTDB query permits right now (of `query-width`). For background work
  that should run only when interactive reads have room (entindex fill!)."
  []
  (.availablePermits ^Semaphore query-permits))

(def ^:private query-permit-wait-ms
  "Maximum time a query may wait for one of the four XTDB query permits.

  Five seconds leaves 25 seconds of the memory writer's 30-second caller
  deadline for the admitted point query and response. The live post-dc6998b
  16-client probe measured admitted assertions at p90 829ms, so this is six
  times that loaded p90 while still expiring on the server side."
  5000)

(def ^:private cached-plan-retries
  "A pgwire cached plan is invalidated when the result type of its table
  changes underneath it. XTDB materializes hyperedge props as `prop$*`
  COLUMNS, so ingesting documents with previously unseen prop keys widens the
  table and invalidates plans — continuously, while a backlog is indexing.
  Re-executing re-prepares, so this is retryable rather than fatal; it was
  fatal here only because we rethrew it. Found 2026-08-13, when it blocked
  every boot after ~9.5k new pattern/clause records were written."
  5)

(defn- run-guarded
  "Run THUNK under the process-wide query budget with the two known-benign
  failure mappings (unbound-column → [], invalidated cached plan → retry)."
  [thunk]
  (if-not (.tryAcquire query-permits query-permit-wait-ms TimeUnit/MILLISECONDS)
    (throw (ex-info (format "query permit unavailable after %dms"
                            query-permit-wait-ms)
                    {:futon1b/error ::timeout
                     :timeout-s (/ query-permit-wait-ms 1000)
                     :timeout/phase :permit-acquire}))
    (try
      (loop [attempt 1]
        (let [r (try
                  (thunk)
                  (catch Exception e
                    (let [msg (str (.getMessage e))]
                      (cond
                        (re-find #"(?i)not all variables in expression are in scope|table not found"
                                 msg)
                        []

                        (and (re-find #"(?i)cached plan must not change result type" msg)
                             (< attempt cached-plan-retries))
                        ::retry-cached-plan

                        :else (throw e)))))]
          (if (identical? r ::retry-cached-plan)
            (do (Thread/sleep (* 200 attempt))
                (recur (inc attempt)))
            r)))
      (finally
        (.release query-permits)))))

(defn safe-q
  [node form]
  (run-guarded #(xt/q node form)))

;; ---------------------------------------------------------------------------
;; Deadlined reads (E-futon1b-gc-wedge, 2026-08-23).
;;
;; `xt/q` hands next.jdbc a fixed option map with no :timeout, and the pgwire
;; socket read it blocks in does not honour thread interruption — two evidence
;; page reads sat in `Net.poll` for four days holding both expensive-read
;; permits. A Clojure future around `xt/q` cannot fix that. `timed-q` opens
;; the node's own JDBC connection and sets two deadlines on it:
;;   - `setNetworkTimeout`: the socket itself gives up (the real guarantee —
;;     the blocked read throws, `finally` blocks run, permits return);
;;   - `setQueryTimeout`: pgjdbc's best-effort cancel. Measured 2026-08-23: XTDB
;;     2.1.0 pgwire does NOT act on it, so the effective deadline is
;;     timeout + 5s (the network margin). Once the client socket drops, the
;;     server-side scan stops within ~3s (probed: CPU → 0, no operator threads).
;; Everything else mirrors xtdb.api/plan-q (BEGIN READ ONLY with the node's
;; await-token, ROLLBACK, the same row builder and key-fn).
;; ---------------------------------------------------------------------------

(def default-query-timeout-s
  "Server-side deadline for one expensive read. 60s initially (see the
  excursion); the network timeout sits 5s above it so the cancel gets a chance
  to land before the socket is abandoned."
  60)

(defonce ^:private network-timeout-executor
  (Executors/newSingleThreadExecutor
   (reify ThreadFactory
     (newThread [_ r]
       (doto (Thread. r "futon1b-jdbc-network-timeout")
         (.setDaemon true))))))

(defn- xtql->sql
  "Same envelope xtdb.api uses (private there): one `?` per `fn` parameter."
  [xtql]
  (let [n-params (or (when (seq? xtql)
                       (let [[op params] xtql]
                         (when (and (or (= 'fn op) (= 'fn* op)) (vector? params))
                           (count params))))
                     0)]
    (format "XTQL ($$ %s $$ %s)" (pr-str xtql)
            (apply str (repeat n-params ", ?")))))

(defn timeout-error?
  "True when E is (or wraps) a JDBC deadline expiry from `timed-q`."
  [^Throwable e]
  (loop [e e]
    (cond
      (nil? e) false
      (= ::timeout (:futon1b/error (ex-data e))) true
      (instance? java.net.SocketTimeoutException e) true
      (re-find #"(?i)canceling statement due to user request|query timeout|socket.?timeout|read timed out"
               (str (.getMessage e)))
      true
      :else (recur (.getCause e)))))

(defn timed-reduce-q
  "Reduce JDBC rows inside the query deadline and connection lifetime.
  RF receives persistent row maps. INIT must be reusable if a cached-plan
  invalidation retries the query; no rows escape the closed connection."
  ([node query+args rf init]
   (timed-reduce-q node query+args rf init default-query-timeout-s))
  ([^DataSource node query+args rf init timeout-s]
   (let [[query args] (if (vector? query+args)
                        [(first query+args) (vec (rest query+args))]
                        [query+args []])
         sql (cond (string? query) query
                   (seq? query) (xtql->sql query)
                   :else (throw (ex-info "Unknown query type" {:query query})))
         run (fn []
               (let [^Connection conn (.build (.createConnectionBuilder node))]
                 (try
                   (.setNetworkTimeout conn network-timeout-executor
                                       (int (* 1000 (+ timeout-s 5))))
                   (if-let [token (.getAwaitToken node)]
                     (jdbc/execute! conn ["BEGIN READ ONLY WITH (AWAIT_TOKEN = ?)" token])
                     (jdbc/execute! conn ["BEGIN READ ONLY"]))
                   (try
                     (transduce (map #(into {} %)) (completing rf) init
                           (jdbc/plan conn (into [sql] args)
                                      {:builder-fn xt-jdbc/builder-fn
                                       ::xt-jdbc/key-fn :kebab-case-keyword
                                       :timeout (long timeout-s)}))
                     (catch Exception e
                       (if (timeout-error? e)
                         (throw (ex-info (format "query exceeded %ds deadline" timeout-s)
                                         {:futon1b/error ::timeout
                                          :timeout-s timeout-s
                                          :sql sql}
                                         e))
                         (throw e)))
                     (finally
                       ;; A timed-out socket will not take a ROLLBACK; closing
                       ;; the connection below discards the transaction anyway.
                       (try (jdbc/execute! conn ["ROLLBACK"]) (catch Exception _))))
                   (finally
                     (try (.close conn) (catch Exception _))))))]
     (run-guarded run))))

(defn timed-q
  "Run a parameterised XTQL or SQL query under the JDBC deadline.
  Returns fully realized persistent row maps; see timed-reduce-q for streaming."
  ([node query+args] (timed-q node query+args default-query-timeout-s))
  ([node query+args timeout-s]
   (timed-reduce-q node query+args conj [] timeout-s)))

(defn q1 [node form]
  (first (safe-q node form)))

(defn pq
  "Parameterised XTQL: `(pq '[p-id] body id)` → `[(fn [p-id] body) id]`, the
  vector form `xt/q`/`safe-q`/`timed-q` all accept.

  USE THIS instead of splicing values into the form. XTDB 2.1.0 compiles each
  distinct query expression — literals included — to JVM classes via `eval`
  under a fresh DynamicClassLoader (xtdb.expression/emit-projection and
  friends, LRU-memoised on the expression). Inlined ids/limits therefore make
  every request a cache miss; on 2026-08-23 the :7073 JVM reached 160k live
  classloaders / 1.9 GB metaspace that way. With parameters the compiled plan
  is keyed on query SHAPE and the class count stays bounded."
  [params body & args]
  (into [(list 'fn params body)] args))

(def ^:private hydrate-chunk-size
  "Ids per `_id IN (?…)` statement. pgjdbc caps bind parameters at 32767; 500
  keeps each statement small and lets the permit budget interleave readers."
  500)

(def equality-hydrate-max-ids
  "At or below this many ids, hydrate with one `SELECT * … WHERE _id = ?` per
  id; above it, chunked `_id IN (?, …)`.

  Measured 2026-09-26 in the serving JVM through the :6769 Drawbridge
  (TN-entities-speedups-2026-09-26.md §1, store migration-store-21, entities
  54,498 rows): `_id IN` does NOT use the id index and costs a table scan at
  EVERY size — 8.8 s for one id, 6.6 s for ten, 7.4 s for a hundred — while
  `_id = ?` does use it, at 0.17 s for one and ~0.2 s per id thereafter. The
  two cross where N × 0.2 s reaches the ~8 s scan, near 40 ids."
  40)

(defn hydrate-by-ids
  "Full documents (`SELECT *`) for IDS from TABLE, in the order of IDS, through
  QUERY-FN (default `timed-q`). Missing ids are dropped.

  Why this exists (2026-08-23, /entities ~13 s/call): a wide projection driven
  by a non-key predicate — `(-> (from :entities [*]) (where (= entity/type t)))`
  — reads every row's nested `entity/props` across the whole 49k-row table,
  12.7 s for a 1,351-row type even without order-by, 15 s with one. So typed
  reads select a narrow id window and hydrate here.

  How it does that has changed. The 2026-08-23 note recorded `_id IN (1351
  ids)` at ~1 s and per-id lookups at 4.4 s for 50, and concluded IN. Measured
  again on 2026-09-26 against the current store, neither number holds: `IN` is
  a full table scan at every size (~7–9 s whether the list is 1 id or 100) and
  per-id equality is ~0.2 s per id. So below `equality-hydrate-max-ids` this
  hydrates by equality (at or below the threshold) and above it by IN, and
  the old measurement is kept above only because it is what the window
  narrowing still rests on."
  ([node table ids] (hydrate-by-ids node table ids timed-q))
  ([node table ids query-fn]
   (let [ids (vec ids)
         table-name (name table)
         rows (if (<= (count ids) equality-hydrate-max-ids)
                (mapcat (fn [id]
                          (query-fn node
                                    [(str "SELECT * FROM " table-name " WHERE _id = ?")
                                     id]))
                        ids)
                (mapcat (fn [chunk]
                          (query-fn node
                                    (into [(str "SELECT * FROM " table-name
                                                " WHERE _id IN ("
                                                (str/join ", " (repeat (count chunk) "?"))
                                                ")")]
                                          chunk)))
                        (partition-all hydrate-chunk-size ids)))
         by-id (into {} (map (fn [doc] [(:xt/id doc) doc])) rows)]
     (into [] (keep by-id) ids))))

(defn present? [node table id]
  (seq (safe-q node (pq '[p-id]
                        (list '-> (list 'from table '[xt/id])
                              '(where (= xt/id p-id)))
                        id))))

(def present-ids-scan-timeout-s 300)

(defn present-ids
  "The subset of IDS present in TABLE, by the cheaper of per-id `present?`
   and chunked `SELECT _id … WHERE _id IN (…)` (crossover as in
   `equality-hydrate-max-ids`). Written for batch read-back (2026-12-04):
   entities/batch checked each of 150 docs with its own `present?`, ~2.1 s
   each under load, so one batch spent ~5 min reading back while one IN
   read of the same 150 ids took 47 s."
  [node table ids]
  (let [ids (vec (distinct ids))]
    (if (<= (count ids) equality-hydrate-max-ids)
      (into #{} (filter #(present? node table %)) ids)
      (into #{}
            (mapcat (fn [chunk]
                      ;; The IN read is a table scan: 47 s for 150 ids under
                      ;; load on 12-04, and one went past the 60 s default
                      ;; deadline, failing a batch whose write had committed.
                      ;; Allow present-ids-scan-timeout-s; if it still fails,
                      ;; check that chunk id by id rather than fail the batch.
                      (try
                        (map :xt/id
                             (timed-q node
                                      (into [(str "SELECT _id FROM " (name table)
                                                  " WHERE _id IN ("
                                                  (str/join ", " (repeat (count chunk) "?"))
                                                  ")")]
                                            chunk)
                                      present-ids-scan-timeout-s))
                        (catch Exception _
                          (filter #(present? node table %) chunk)))))
            (partition-all hydrate-chunk-size ids)))))
