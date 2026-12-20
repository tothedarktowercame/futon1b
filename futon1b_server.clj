;; futon1b-server — the second JVM (approved by Joe 2026-07-10): one XTDB 2
;; node owning the futon1b store, serving the ingestion + Zai-memory seam
;; over HTTP/EDN on :7073.
;;
;; Why a server: the futon3c JVM embeds futon1a (XTDB 1.24.0) under the SAME
;; Maven coordinates futon1b needs at 2.0.0, so XTDB 2 can never load there —
;; every consumer reaches this store out-of-process. XTDB 2 local stores are
;; single-process: while this server runs, no dev JVM may open --store-dir.
;;
;; Endpoints (EDN in, EDN out — no JSON dependency):
;;   GET  /health                     → cheap liveness {:ok true}
;;        /health?deep=true           → explicit full table census
;;   POST /api/alpha/hyperedge        → watcher-compatible payload:
;;        {:hx/type <kw-or-str> :hx/endpoints [id...] :hx/id <opt>
;;         :hx/labels [...] :hx/props {...} :hx/op "retract" <opt>}
;;        Stable id mirrors futon1a (hx:<type>:<sorted-endpoints>). Plain
;;        puts get the no-op guard (identical doc → skip, {:no-op? true})
;;        and a VERIFIED put — XTDB 2.0.0 batch puts can drop rows silently
;;        (E-futon1a-to-futon1b 2026-07-10), so every put is point-read
;;        back and escalated through the rescue ladder if absent.
;;   POST /api/alpha/documents/retract → atomic, gated entity/hyperedge
;;        retraction with validation before write and read-back verification.
;;   GET  /api/alpha/memory/search    → §12.3 envelope via zai-memory-1b;
;;        params: type author since tags (comma-sep) limit.
;;   POST /api/alpha/evidence + GET /{id} /{id}/chain /count /sessions and
;;        GET /api/alpha/evidence?… — API-CONTRACT.md §3 (A1, operational
;;        switchover). Writes gated by penholder (futon1b-gates, A2).
;;
;;   :6769 (loopback) /repl /eval /admin/eval — Drawbridge + eval inside this
;;        JVM (futon1b_drawbridge.clj); token in ./.admintoken; started by
;;        -main only.
;; Run: cd /home/joe/code/futon1b && \
;;      clojure -M:node -m futon1b-server --store-dir migration-store-21 --port 7073
;;      (lucy: --port 7074 — nginx owns :7073 there)
(ns futon1b-server
  (:require [cheshire.core :as json]
            [clojure.edn :as edn]
            [clojure.string :as str]
            [clojure.walk :as walk]
            [migration.transform :as xf]
            [migration.ingest :as ingest]
            [futon1b-gates :as gates]
            [futon1b-evidence :as ev]
            [futon1b-derived :as derived]
            [futon1b-graph :as graph]
            [zai-memory-1b :as zm]
            [futon1b-xt :as fxt]
            [futon1b-text :as text]
            [futon1b-hxindex :as hx]
            [futon1b-entindex :as ent]
            [futon1b-scopeindex :as scope]
            [futon1b-sidecars :as sidecars]
            [futon1b-write-log :as write-log]
            [futon1b-request-executor :as request-executor]
            [futon1b-arxana :as arxana]
            [futon1b-arxana-index :as arxana-index]
            [xtdb.api :as xt])
  (:import [com.sun.net.httpserver HttpServer HttpHandler HttpExchange]
           [java.net InetSocketAddress URLDecoder]
           [java.nio.charset StandardCharsets]
           [java.time Instant]
           [java.time.temporal TemporalAccessor]
           [java.util.concurrent Semaphore TimeUnit])
  (:gen-class))

(defonce !node (atom nil))
(defonce !arxana-index (atom nil))

(declare parse-instant)

;; ---------------------------------------------------------------------------
;; Hyperedge write path.
;; Await each sidecar hook before success, then invalidate cached windows.
;; Hook failures remain recorded by hxindex, whose read gate falls back to XTDB.
;; ---------------------------------------------------------------------------

(defn stable-hyperedge-id
  "Mirror of futon1a.compat.futon1-write/stable-hyperedge-id so the reindex
  produces the SAME ids futon1a would."
  [hx-type endpoint-ids]
  (str "hx:"
       (if (keyword? hx-type) (subs (str hx-type) 1) (str hx-type))
       ":"
       (str/join "." (sort (map str endpoint-ids)))))

(defn- normalize-type [t]
  (cond (keyword? t) t
        (string? t) (keyword t)
        :else (throw (ex-info "hx/type required" {:got t}))))

(defn- normalize-hyperedge-end [end]
  (if (map? end)
    (let [entity-id (:entity-id end)]
      (when-not (string? entity-id)
        (throw (gates/layered-error
                4 :invalid-hyperedge-end
                {:end end :required :entity-id :expected :string})))
      {:endpoint entity-id
       :end (cond-> {:entity-id entity-id}
              (contains? end :role) (assoc :role (normalize-type (:role end))))})
    (let [endpoint (str end)]
      {:endpoint endpoint :end {:entity-id endpoint}})))

(defn build-hyperedge-doc
  "Watcher payload → futon1b doc (pre-transform). Minting is a write operation."
  [payload]
  (when (or (true? (:hx/mint-id payload)) (contains? payload :hx/idempotency-key))
    (throw (gates/layered-error 4 :act-options-require-hyperedge-write
                                {:message "Use POST /api/alpha/hyperedge for minted acts"})))
  (let [hx-type (normalize-type (or (:hx/type payload) (:type payload)))
        normalized-ends (mapv normalize-hyperedge-end
                              (or (:hx/endpoints payload) (:endpoints payload)))
        endpoints (mapv :endpoint normalized-ends)
        _ (when (empty? endpoints)
            (throw (ex-info "hx/endpoints must be non-empty" {:payload payload})))
        hx-id (or (:hx/id payload) (:id payload)
                  (stable-hyperedge-id hx-type endpoints))
        labels (some->> (or (:hx/labels payload) (:labels payload))
                        (mapv normalize-type))]
    ;; M-jvm-arxana D7-DR4: the reserved arxana/* namespace is refused on
    ;; every generic write path; this builder is the single choke point for
    ;; hyperedge puts (single, batch and minted-act all build through it).
    (gates/gate-reserved-namespace! {:site :hyperedge-write}
                                    {:type hx-type
                                     :props (or (:hx/props payload) (:props payload))})
    (cond-> {:xt/id hx-id
             :hx/id hx-id
             :hx/type hx-type
             :hx/endpoints endpoints
             :hx/ends (mapv :end normalized-ends)}
      (seq labels) (assoc :hx/labels labels)
      (:hx/props payload) (assoc :hx/props (:hx/props payload))
      (:props payload) (assoc :hx/props (:props payload)))))

(defn fetch-current [node id]
  (fxt/q1 node (fxt/pq '[p-id]
                       '(-> (from :hyperedges [*])
                            (where (= xt/id p-id)))
                       id)))

(defn- present? [node id]
  (fxt/present? node :hyperedges id))

(defn- upsert-derived-hyperedge!
  "Transform + no-op guard + VERIFIED put. Returns response map."
  [node payload]
  (let [retract? (= "retract" (some-> (or (:hx/op payload) (:op payload))
                                      name str/lower-case))
        valid-from (some-> (or (:hx/valid-time payload) (:valid-time payload))
                           parse-instant)
        doc (xf/transform-doc (build-hyperedge-doc payload)
                              graph/!shape-log {:log-stringify? true})
        id (:xt/id doc)]
    (letfn [(mutate! []
              (if retract?
                (do (xt/execute-tx node [[:delete-docs
                                          (cond-> {:from :hyperedges}
                                            valid-from
                                            (assoc :valid-from valid-from))
                                          id]])
                    (when-let [indexed (hx/on-delete! id)] @indexed)
                    (graph/invalidate-hyperedge-query-cache! (:hx/type doc))
                    (when (= :memory/assert (:hx/type doc))
                      (graph/refresh-memory-projection-component! node id))
                    {:ok true :hx/id id :retracted? true})
                ;; No-op guard: compare against stored (project the doc's own
                ;; keys — [*] binds nothing in XTDB 2.0.0).
                (let [stored
                      (first
                       (fxt/safe-q
                        node
                        (fxt/pq
                         '[p-id]
                         (list '->
                               (list 'from :hyperedges
                                     (into ['xt/id 'xt/valid-from]
                                           (comp
                                            (remove #{:xt/id})
                                            (map #(symbol (namespace %)
                                                          (name %))))
                                           (keys doc)))
                               '(where (= xt/id p-id)))
                         id)))
                      stored-vf (some-> (:xt/valid-from stored) .toInstant)
                      ;; nil-valued keys are stored as absent (XTDB 2 semantics)
                      doc-cmp (into {} (filter (comp some? val)) doc)
                      stored-cmp
                      (when stored
                        (into {} (filter (comp some? val))
                              (dissoc stored :xt/valid-from)))]
                  ;; A put with a valid time is a no-op only when the current
                  ;; version already starts at that instant with this content.
                  ;; Until 2026-11-14 every valid-time put skipped the guard,
                  ;; so a commit re-ingest wrote a new version of each
                  ;; unchanged edge (futon1b holes/E-xtdb-plan-cache-heap.md).
                  (if (and (= doc-cmp stored-cmp)
                           (or (nil? valid-from)
                               ;; XTDB keeps microseconds
                               (= (.truncatedTo ^java.time.Instant valid-from
                                                java.time.temporal.ChronoUnit/MICROS)
                                  stored-vf)))
                    (do
                      ;; A concurrent identical put may still be indexing.
                      (when-let [indexed (hx/on-put! doc)] @indexed)
                      (graph/invalidate-hyperedge-query-cache! (:hx/type doc))
                      {:ok true :hx/id id :no-op? true})
                    (let [res
                          (ingest/put-doc-with-rescue!
                           node :hyperedges doc graph/!shape-log valid-from)]
                      (if (present? node id)
                        (do
                          (when-let [indexed (hx/on-put! doc)] @indexed)
                          (graph/invalidate-hyperedge-query-cache! (:hx/type doc))
                          (when (= :memory/assert (:hx/type doc))
                            (graph/refresh-memory-projection-component! node id))
                          {:ok true :hx/id id
                           :rescue (when (keyword? res) res)})
                        {:ok false :hx/id id
                         :error
                         "verified put: doc absent after rescue ladder"}))))))]
      (if (= :memory/assert (:hx/type doc))
        (graph/with-memory-projection-mutation node mutate!)
        (mutate!)))))

;; Batch hyperedge write (2026-09-28). The multi-watcher's commit-ingest
;; posts a code/v05/var and a code/v05/edits hyperedge per changed var per
;; commit, each its own request, XTDB transaction and hx index wait: ~10/s
;; while it caught up on a 45-minute backlog. Those writes carry a
;; valid-time, for which upsert-derived-hyperedge! does no no-op read, so a
;; batch of them is one transaction and one index update. Anything else
;; (retract, mint, no valid-time, :memory/assert) takes the single-write path
;; item by item, unchanged.
(def ^:private hyperedge-batch-max 500)

(defn- batchable-hyperedge? [payload]
  (and (not (contains? payload :hx/mint-id))
       (not (contains? payload :hx/idempotency-key))
       (not= "retract" (some-> (or (:hx/op payload) (:op payload)) name str/lower-case))
       (some? (or (:hx/valid-time payload) (:valid-time payload)))))

(declare upsert-hyperedge!)

(defn write-hyperedges-batch!
  "Write PAYLOADS (single-route hyperedge payloads) and return one result per
  payload, in order, each as the single route would return it. Batchable
  puts share one XTDB transaction and one hx index update; if that
  transaction fails, each is retried alone through the single-write path
  (and its rescue ladder)."
  [node payloads]
  (when (> (count payloads) hyperedge-batch-max)
    (throw (gates/layered-error 4 :batch-too-large
                                {:max hyperedge-batch-max :count (count payloads)})))
  (let [write-one (fn [p]
                 (try (upsert-hyperedge! node p)
                      (catch Exception e
                        {:ok false :error (.getMessage e)})))
        prepared (mapv (fn [p]
                         (if (batchable-hyperedge? p)
                           (try
                             (let [doc (xf/transform-doc (build-hyperedge-doc p)
                                                         graph/!shape-log {:log-stringify? true})]
                               (if (= :memory/assert (:hx/type doc))
                                 {:single p}
                                 {:doc doc
                                  :valid-from (parse-instant (or (:hx/valid-time p) (:valid-time p)))
                                  :payload p}))
                             (catch Exception e
                               {:result {:ok false :error (.getMessage e)}}))
                           {:single p}))
                       payloads)
        batch (filterv :doc prepared)
        committed? (when (seq batch)
                     (try
                       (xt/execute-tx node (mapv (fn [{:keys [doc valid-from]}]
                                                   [:put-docs {:into :hyperedges :valid-from valid-from}
                                                    doc])
                                                 batch))
                       true
                       (catch Exception e
                         (println (str "[hyperedges-batch] transaction failed for "
                                       (count batch) " doc(s), retrying singly: "
                                       (.getMessage e)))
                         (flush)
                         false)))]
    (when committed?
      ;; Never throws: a SQLite failure is journaled for repair rather than
      ;; answering 500 for a committed write (2026-11-14).
      (hx/on-put-batch! (mapv :doc batch))
      (doseq [t (distinct (map (comp :hx/type :doc) batch))]
        (graph/invalidate-hyperedge-query-cache! t)))
    (mapv (fn [{:keys [doc payload single result]}]
            (cond
              result result
              single (write-one single)
              committed? {:ok true :hx/id (:xt/id doc)}
              :else (write-one payload)))
          prepared)))

(defn- act-receipt [node key]
  (first (fxt/safe-q node (fxt/pq '[p-key]
                                 '(-> (from :hyperedge-act-keys [*])
                                      (where (= xt/id p-key))) key))))

(defn- act-history [node id]
  ;; Verify even future-valid acts. Retraction does not erase their history.
  (fxt/safe-q node (fxt/pq '[p-id]
                          '(-> (from :hyperedges {:bind [*] :for-valid-time :all-time})
                               (where (= xt/id p-id))) id)))

(defn- drop-nil-values
  "XTDB does not store a nil-valued key, so the document read back lacks it.
   Drop such keys before the write, so the exact read-back compares like with
   like instead of failing an act that has committed."
  [x]
  (cond
    (map? x) (into (empty x) (keep (fn [[k v]] (when-not (nil? v) [k (drop-nil-values v)]))) x)
    (vector? x) (mapv drop-nil-values x)
    :else x))

(defn- write-minted-act!
  [node payload]
  (let [key (:hx/idempotency-key payload)
        valid-from (some-> (or (:hx/valid-time payload) (:valid-time payload)) parse-instant)
        base (-> (dissoc payload :hx/mint-id :hx/idempotency-key)
                 build-hyperedge-doc
                 (xf/transform-doc graph/!shape-log {:log-stringify? true})
                 (dissoc :xt/id :hx/id)
                 drop-nil-values)
        request {:doc base :valid-from (some-> valid-from str)}
        mutate!
        (fn []
          ;; One owning JVM per store. Lock the existing node object, not a
          ;; reload-local registry; the durable receipt is the authority. All
          ;; writers of this receipt table pass through this critical section.
          (locking node
            (if-let [receipt (when key (act-receipt node key))]
              (do
                (when-not (= request (edn/read-string (:act/request receipt)))
                  (throw (gates/layered-error
                          1 :idempotency-conflict
                          {:key key :hx/id (:act/id receipt)
                           :message "idempotency key already names a different act request"})))
                {:ok true :hx/id (:act/id receipt) :no-op? true})
              (let [id (str "act:" (random-uuid))
                    doc (assoc base :xt/id id :hx/id id)
                    receipt (when key {:xt/id key :act/id id :act/request (pr-str request)})
                    ops (cond-> [[:put-docs (cond-> {:into :hyperedges}
                                             valid-from (assoc :valid-from valid-from)) doc]]
                          receipt (conj [:put-docs :hyperedge-act-keys receipt]))]
                ;; A receipt without its act would lose the effect on retry.
                ;; Commit both atomically; never rescue them in separate puts.
                (xt/execute-tx node ops)
                (when-not (and (some #(= doc (select-keys % (keys doc))) (act-history node id))
                               (or (nil? key) (= receipt (act-receipt node key))))
                  ;; The transaction may have committed anyway; a cached empty
                  ;; listing of this type must not outlive it.
                  (graph/invalidate-hyperedge-query-cache! (:hx/type doc))
                  (throw (gates/layered-error
                          0 :postcommit-missing-act
                          {:hx/id id :message "act/receipt transaction failed read-back verification"})))
                (when-let [indexed (hx/on-put! doc)] @indexed)
                (graph/invalidate-hyperedge-query-cache! (:hx/type doc))
                (when (= :memory/assert (:hx/type doc))
                  (graph/refresh-memory-projection-component! node id))
                {:ok true :hx/id id :minted? true}))))]
    (if (= :memory/assert (:hx/type base))
      (graph/with-memory-projection-mutation node mutate!)
      (mutate!))))

(defn upsert-hyperedge!
  "Opt-in act minting; otherwise preserve the existing derived/explicit ID path.
  Idempotency keys are global to this store, durable, and survive retraction."
  [node payload]
  (let [mint (:hx/mint-id payload)
        key (:hx/idempotency-key payload)]
    (when (and (contains? payload :hx/mint-id) (not (boolean? mint)))
      (throw (gates/layered-error 4 :invalid-mint-id {:expected :boolean})))
    (when (and (contains? payload :hx/idempotency-key)
               (not (and (true? mint) (string? key) (not (str/blank? key)))))
      (throw (gates/layered-error 4 :invalid-idempotency-key
                                {:message "a nonblank string key requires hx/mint-id true"})))
    (if (true? mint)
      (do
        (when (or (:hx/id payload) (:id payload)
                  (= "retract" (some-> (or (:hx/op payload) (:op payload)) name str/lower-case)))
          (throw (gates/layered-error 4 :invalid-act-mint
                                    {:message "minting cannot supply an id or retract; retract the returned hx/id without mint-id"})))
        (write-minted-act! node payload))
      (upsert-derived-hyperedge! node payload))))

(defn write-memory-assert!
  "Validate an evidence entry and its :memory/assert hyperedge before writing,
  then commit both documents in one XTDB transaction. Returns [status body]."
  [node payload]
  (when-not (and (map? (:evidence payload)) (map? (:hyperedge payload)))
    (throw (gates/layered-error
            4 :missing-required {:required [:evidence :hyperedge]})))
  (let [{:keys [status body doc]}
        (ev/prepare-evidence-write node (:evidence payload))
        hyperedge-doc
        (try
          (xf/transform-doc (build-hyperedge-doc (:hyperedge payload))
                            graph/!shape-log {:log-stringify? true})
          (catch clojure.lang.ExceptionInfo error
            (if (:error (ex-data error))
              (throw error)
              (throw (gates/layered-error
                      4 :invalid-hyperedge
                      {:message (.getMessage error)}))))
          (catch Exception error
            (throw (gates/layered-error
                    4 :invalid-hyperedge {:message (.getMessage error)}))))
        evidence-id (:xt/id doc)
        hyperedge-id (:xt/id hyperedge-doc)]
    ;; Hyperedge validation is deliberately completed even when evidence
    ;; preparation found a duplicate/refusal: neither side is written until
    ;; both payloads have been built and checked.
    (when-not (= :memory/assert (:hx/type hyperedge-doc))
      (throw (gates/layered-error
              4 :invalid-memory-assert-hyperedge
              {:required-type :memory/assert
               :got (:hx/type hyperedge-doc)})))
    (when (and evidence-id
               (not (some #{evidence-id} (:hx/endpoints hyperedge-doc))))
      (throw (gates/layered-error
              4 :memory-assert-evidence-endpoint-missing
              {:evidence/id evidence-id
               :hx/id hyperedge-id
               :hx/endpoints (:hx/endpoints hyperedge-doc)})))
    (if status
      [status body]
      (graph/with-memory-projection-mutation
        node
        (fn []
            ;; The pair's only initial write: one execute-tx spanning the two
            ;; tables. As with entity/relation batches, a silent XTDB omission
            ;; is detected below and enters the existing per-document rescue.
            (try
              (xt/execute-tx node [[:put-docs :evidence doc]
                                   [:put-docs :hyperedges hyperedge-doc]])
              (catch Exception _ nil))
            (let [evidence-present? (boolean (ev/evidence-exists? node evidence-id))
                  hyperedge-present? (boolean (present? node hyperedge-id))
                  evidence-rescue
                  (when-not evidence-present?
                    (ev/rescue-evidence-doc! node doc))
                  hyperedge-rescue
                  (when-not hyperedge-present?
                    (ingest/put-doc-with-rescue!
                     node :hyperedges hyperedge-doc graph/!shape-log))
                  evidence-present?
                  (or evidence-present?
                      (boolean (ev/evidence-exists? node evidence-id)))
                  hyperedge-present?
                  (or hyperedge-present?
                      (boolean (present? node hyperedge-id)))
                  missing (cond-> []
                            (not evidence-present?)
                            (conj {:table :evidence :xt/id evidence-id})
                            (not hyperedge-present?)
                            (conj {:table :hyperedges :xt/id hyperedge-id}))]
              (when (seq missing)
                (throw (gates/layered-error
                        0 :postcommit-missing-memory-assert
                        {:missing missing})))
              (text/on-append! doc)
              (when-let [indexed (hx/on-put! hyperedge-doc)] @indexed)
              (graph/invalidate-hyperedge-query-cache! (:hx/type hyperedge-doc))
              (graph/refresh-memory-projection-component-from-docs!
               node hyperedge-doc doc)
              [201
               (cond-> {:ok true
                        :evidence/id evidence-id
                        :hx/id hyperedge-id
                        :entry (ev/public-doc doc)
                        :hyperedge (dissoc hyperedge-doc :xt/id)}
                 (or (keyword? evidence-rescue)
                     (keyword? hyperedge-rescue))
                 (assoc :rescue
                        (cond-> {}
                          (keyword? evidence-rescue)
                          (assoc evidence-id evidence-rescue)
                          (keyword? hyperedge-rescue)
                          (assoc hyperedge-id hyperedge-rescue))))]))))))

;; ---------------------------------------------------------------------------
;; HTTP plumbing.
;; ---------------------------------------------------------------------------

(defn- read-body [^HttpExchange ex]
  (slurp (.getRequestBody ex)))

(defn- json-request? [^HttpExchange ex]
  (some-> (.getFirst (.getRequestHeaders ex) "Content-Type")
          str/lower-case
          (str/includes? "application/json")))

(defn- wants-json? [^HttpExchange ex]
  ;; futon1a app.clj:47-58 — JSON response when Accept OR Content-Type
  ;; mentions application/json.
  (boolean
   (some #(some-> (.getFirst (.getRequestHeaders ex) %)
                  str/lower-case
                  (str/includes? "application/json"))
         ["Accept" "Content-Type"])))

(defn- parse-payload
  "API-CONTRACT §0: JSON bodies (watchers!) decode with keywordized keys —
  \"hx/type\" becomes :hx/type, so JSON and EDN hit the same code paths.
  Otherwise EDN. Empty body -> {}."
  [^HttpExchange ex]
  (let [body (read-body ex)]
    (cond
      (str/blank? body) {}
      (json-request? ex) (json/parse-string body keyword)
      :else (try
              (edn/read-string body)
              (catch Exception e
                ;; A recurring client has been posting JSON without a JSON
                ;; Content-Type since 2026-07-25, losing every write as
                ;; "Invalid token: :" with no way to attribute it. Log a
                ;; bounded preview + headers so the sender is identifiable
                ;; from the journal, then rethrow (contract unchanged).
                (println (format "[futon1b-request] payload-parse-failed ctype=%s ua=%s body-preview=%s"
                                 (pr-str (.getFirst (.getRequestHeaders ex) "Content-Type"))
                                 (pr-str (.getFirst (.getRequestHeaders ex) "User-Agent"))
                                 (pr-str (subs body 0 (min 220 (count body))))))
                (flush)
                (throw e))))))

(defn- respond-str! [^HttpExchange ex status ^String body ^String ctype]
  (let [bytes (.getBytes body StandardCharsets/UTF_8)]
    (.add (.getResponseHeaders ex) "Content-Type" ctype)
    (.sendResponseHeaders ex status (alength bytes))
    (with-open [os (.getResponseBody ex)]
      (.write os bytes))))

(def ^:dynamic *json-response?* false)

;; Request journal volume (Joe 2026-11-06: "demote to debug and we can see if
;; that improves things"): the start line fires twice per request (~170k
;; journal lines/day) and its unique content — admission state — is debug
;; noise; the end lines carry elapsed/outcome and stay. Re-enable with
;; (binding [*request-start-log?* true] …) or by starting the service with
;; -Dfuton1b.request.start.log=true.
(def ^:dynamic *request-start-log?*
  (Boolean/parseBoolean (System/getProperty "futon1b.request.start.log" "false")))

(defn- json-safe-response-value [value]
  (walk/postwalk (fn [x]
                   (if (instance? TemporalAccessor x) (str x) x))
                 value))

(defn- respond!
  "EDN by default; JSON when the request asked for it (contract §0).
  Accepts the response VALUE (map) OR an already-serialized EDN string.

  A string body is ALREADY EDN — most callers pass `(pr-str {...})`. It is
  therefore written straight out on the EDN path. It used to be round-tripped
  through `edn/read-string` and re-printed, which is a no-op when it works and
  a 500 when it does not: `pr-str` can emit forms `edn/read-string` cannot read
  back (`#xt/instant`, `#object[...]`, and at least one shape that reports
  \"Map literal must contain an even number of forms\"). That made correctly
  STORED documents unreadable, and — worse — masked whatever the real error
  was, since the reader threw before the caller's value was ever sent.
  Found 2026-08-13 when three agency/* pattern entities began returning 500 on
  read; see futon3c/docs/pattern-retrieval-architecture.md.

  The JSON path still parses string bodies, because it needs a data structure
  to encode. Read routes that can return temporal or object values therefore
  pass values directly. Remaining serialized callers return literal-only or
  write-result shapes and retain their existing EDN wire contract."
  [^HttpExchange ex status body]
  (if *json-response?*
    (let [v (if (string? body) (edn/read-string body) body)]
      (respond-str! ex status (json/generate-string
                               (json-safe-response-value v)
                               {:escape-non-ascii true})
                    "application/json; charset=utf-8"))
    (respond-str! ex status (if (string? body) body (pr-str body))
                  "application/edn; charset=utf-8")))

(defn- query-params [^HttpExchange ex]
  (into {}
        (keep (fn [kv]
                (let [[k v] (str/split kv #"=" 2)]
                  (when (and k v)
                    [k (URLDecoder/decode v "UTF-8")]))))
        (some-> (.getQuery (.getRequestURI ex)) (str/split #"&"))))

(defn- query-param-values [^HttpExchange ex wanted-key]
  (into []
        (keep (fn [kv]
                (let [[k v] (str/split kv #"=" 2)]
                  (when (and (= wanted-key k) v)
                    (URLDecoder/decode v "UTF-8")))))
        (some-> (.getQuery (.getRequestURI ex)) (str/split #"&"))))

(defn- parse-instant
  [value]
  (when (some? value)
    (try
      (cond
        (instance? Instant value) value
        (number? value) (Instant/ofEpochMilli (long value))
        (re-matches #"-?\d+" (str value))
        (Instant/ofEpochMilli (Long/parseLong (str value)))
        :else (Instant/parse (str value)))
      (catch Throwable t
        (throw (ex-info "invalid temporal instant"
                        {:value value :expected :epoch-millis-or-iso-8601}
                        t))))))

(defn- request-trace-id
  [^HttpExchange ex]
  (some-> (.getFirst (.getRequestHeaders ex) "x-trace-id")
          (str/replace #"[^A-Za-z0-9._:-]" "_")
          (#(subs % 0 (min 128 (count %))))
          not-empty))

(defn- handler ^HttpHandler [route-fn]
  (reify HttpHandler
    (handle [_ ex]
      (let [started (System/nanoTime)
            method (.getRequestMethod ex)
            uri (str (.getRequestURI ex))
            trace-id (or (request-trace-id ex)
                         (some-> (request-executor/task-observation)
                                 :request-task/id (->> (str "http-task:")))
                         "-")]
        (when *request-start-log?*
          (println (format "[futon1b-request] start method=%s uri=%s trace-id=%s admission=%s"
                           method uri trace-id (pr-str (request-executor/task-observation))))
          (flush))
        (binding [*json-response?* (wants-json? ex)]
          (try
            (route-fn ex)
            (println (format "[futon1b-request] end method=%s uri=%s trace-id=%s elapsed-ms=%d outcome=ok"
                             method uri trace-id
                             (quot (- (System/nanoTime) started) 1000000)))
            (catch java.io.IOException e
              ;; A client may abandon a slow request before its response is
              ;; ready. The response write then throws; attempting a second
              ;; 500 response on the same closed exchange only throws again.
              (println (format "[futon1b-request] end method=%s uri=%s trace-id=%s elapsed-ms=%d outcome=client-disconnected class=%s"
                               method uri trace-id
                               (quot (- (System/nanoTime) started) 1000000)
                               (.getName (class e))))
              (.close ^HttpExchange ex))
            (catch Exception e
              ;; Layered gate errors keep futon1a's envelope + status mapping
              ;; (API-CONTRACT §0); a JDBC deadline expiry (futon1b-xt/timed-q)
              ;; is a retryable 504; anything else is the generic 500.
              (let [[status body] (if (fxt/timeout-error? e)
                                    [504 {:ok false
                                          :error :query-deadline-exceeded
                                          :timeout-s (:timeout-s (ex-data e))
                                          :retry-after-seconds 5}]
                                    (gates/error->response e))]
                (println (format "[futon1b-request] end method=%s uri=%s trace-id=%s elapsed-ms=%d outcome=error status=%d class=%s message=%s"
                                 method uri trace-id
                                 (quot (- (System/nanoTime) started) 1000000)
                                 status (.getName (class e)) (pr-str (.getMessage e))))
                (try
                  (respond! ex status body)
                  (catch java.io.IOException write-error
                    (println (format "[futon1b-request] error-response-abandoned method=%s uri=%s trace-id=%s class=%s"
                                     method uri trace-id
                                     (.getName (class write-error))))
                    (.close ^HttpExchange ex)))))
            (finally (flush))))))))

(defn- penholder!
  "Resolve (body → x-penholder header → default) and authorize (L3)."
  [^HttpExchange ex payload]
  (gates/authorize!
   (gates/resolve-penholder payload
                            (.getFirst (.getRequestHeaders ex) "x-penholder"))))

(defn- uri-tail
  "Path remainder after prefix, leading slash stripped, URL-decoded."
  [^HttpExchange ex prefix]
  (let [path (.getPath (.getRequestURI ex))
        tail (subs path (min (count prefix) (count path)))]
    (URLDecoder/decode (if (str/starts-with? tail "/") (subs tail 1) tail)
                       "UTF-8")))

(def ^:private default-result-limit 100)
(def ^:private max-result-limit 5000)

(defn- parse-limit
  "Validated server-side result bound for list/search endpoints."
  [p]
  (let [raw (p "limit")
        parsed (if raw
                 (try (Long/parseLong raw) (catch Exception _ ::invalid))
                 default-result-limit)]
    (when (or (= ::invalid parsed)
              (not (pos-int? parsed))
              (> parsed max-result-limit))
      (throw (gates/layered-error
              4 :invalid-limit
              {:provided raw :minimum 1 :maximum max-result-limit})))
    parsed))

(defn- parse-text-offset
  "Validated FTS5 candidate-window offset. Offset pagination is deliberately
  capped so one request cannot force an unbounded SQLite skip."
  [p]
  (let [raw (p "offset")
        parsed (if raw
                 (try (Long/parseLong raw) (catch Exception _ ::invalid))
                 0)]
    (when (or (= ::invalid parsed)
              (neg? parsed)
              (> parsed text/max-offset))
      (throw (gates/layered-error
              4 :invalid-offset
              {:provided raw :minimum 0 :maximum text/max-offset})))
    parsed))

(def ^:private expensive-read-permits
  ;; One number for the semaphore and /health: tests read :permits/total, so
  ;; raising this (2 -> 4 in 2ef1886) no longer leaves them filling two.
  4)

(defonce ^:private expensive-read-permit
  ;; Corpus scans are admitted globally, not once per route or request. The
  ;; ceiling protects heap and pgwire progress after concurrent scans wedged
  ;; the service; contending scans retain the bounded retryable-503 path.
  (Semaphore. expensive-read-permits true))

;; How long a scan will wait for a permit before shedding.
;;
;; The untimed `.tryAcquire` this replaces did NO queueing: a request arriving
;; while both permits were held failed instantly, even if one would free up
;; milliseconds later. Worse, Java's UNTIMED tryAcquire barges — it takes a free
;; permit "even if other threads are currently waiting" — so the `true` fairness
;; flag on the semaphore was inert, and only the TIMED form honours the FIFO
;; queue. Together those starved whichever route asked least often.
;;
;; Measured 2026-08-02: /api/alpha/evidence arrives ~30/min with multi-week
;; windows and holds a permit for 2.8s, 5.3s, 11.2s, 43.7s; against that,
;; /api/alpha/hyperedges was rejected 61 times out of 61 while evidence still
;; succeeded ~40% of the time. Since mission-scope ingest READS /hyperedges
;; before it writes, that starve made the reingest lane self-blocking whenever
;; the evidence pollers were busy.
;;
;; 3s is chosen to cover the common short scans without letting a queue build
;; behind a pathological one; genuine overload still sheds, just not instantly.
(def ^:private expensive-read-wait-ms 3000)

;; Holder registry (E-futon1b-gc-wedge, 2026-08-23). Two permits sat held for
;; four days by reads blocked in a pgwire socket, and the only way to learn
;; that was a thread dump. Every admitted read now records who holds a permit
;; and for how long; cheap /health reports it without taking a permit.
(defonce ^:private !expensive-read-holders (atom {}))
(defonce ^:private !expensive-read-seq (atom 0))
(defonce ^:private !expensive-read-stats
  (atom {:admitted 0 :rejected 0 :timed-out 0 :errored 0 :completed 0
         :last-rejected-at nil}))

(defn- sanitize-query-shape
  "Route plus the NAMES of the query params present — never their values."
  [^HttpExchange ex]
  (let [uri (.getRequestURI ex)]
    (str (.getPath uri)
         (when-let [q (.getQuery uri)]
           (str "?" (str/join "&" (sort (map #(first (str/split % #"=" 2))
                                             (str/split q #"&")))))))))

(declare !server-executors)

(defn expensive-read-snapshot
  "Permit/holder/GC view for /health. Takes no permit; O(holders)."
  []
  (let [now (System/currentTimeMillis)
        holders (vals @!expensive-read-holders)
        rt (Runtime/getRuntime)
        gc-beans (java.lang.management.ManagementFactory/getGarbageCollectorMXBeans)]
    {:request-workers (mapv (comp request-executor/snapshot :executor)
                            (vals @!server-executors))
     :permits/total expensive-read-permits
     :permits/available (.availablePermits expensive-read-permit)
     :permits/waiters (.getQueueLength expensive-read-permit)
     :holders (mapv (fn [h] (-> h
                               (assoc :age-ms (- now (:started-at h)))
                               (dissoc :started-at)))
                    holders)
     :oldest-holder-ms (if (seq holders)
                         (- now (apply min (map :started-at holders)))
                         0)
     :stats @!expensive-read-stats
     :evidence-contracts (ev/contract-audit-snapshot)
     :alias-warrants (graph/alias-warrant-snapshot)
     ;; One line per declared derived index (futon1b-sidecars): a sidecar that
     ;; has silently stopped serving shows here, not only as slowness.
     :sidecars (sidecars/health-snapshot)
     :heap {:used-mb (quot (- (.totalMemory rt) (.freeMemory rt)) 1048576)
            :max-mb (quot (.maxMemory rt) 1048576)}
     ;; Metaspace tracks generated query classes (DynamicClassLoader count
     ;; crept ~130/request after the 2026-08-23 repair) — watch for monotonic
     ;; growth; it is the next thing that would need a restart.
     :metaspace-used-mb (quot (.getUsed (.getNonHeapMemoryUsage
                                          (java.lang.management.ManagementFactory/getMemoryMXBean)))
                              1048576)
     :gc (into {} (map (fn [^java.lang.management.GarbageCollectorMXBean b]
                         [(.getName b) {:count (.getCollectionCount b)
                                        :time-ms (.getCollectionTime b)}])
                       gc-beans))}))

(defn- with-expensive-read!
  [^HttpExchange ex f]
  (if (.tryAcquire expensive-read-permit expensive-read-wait-ms TimeUnit/MILLISECONDS)
    (let [id (swap! !expensive-read-seq inc)
          shape (sanitize-query-shape ex)
          trace-id (or (request-trace-id ex) "-")
          started (System/currentTimeMillis)
          holder {:id id :shape shape :trace-id trace-id
                  :thread (.getName (Thread/currentThread))
                  :started-at started}]
      (swap! !expensive-read-holders assoc id holder)
      (swap! !expensive-read-stats update :admitted inc)
      (println (format "[futon1b-expensive-read] start id=%d shape=%s trace-id=%s holders=%d"
                       id shape trace-id (count @!expensive-read-holders)))
      (let [outcome (volatile! :ok)]
        (try
          (f)
          (catch Exception e
            (vreset! outcome (if (fxt/timeout-error? e) :timed-out :errored))
            (throw e))
          (finally
            (.release expensive-read-permit)
            (swap! !expensive-read-holders dissoc id)
            (swap! !expensive-read-stats update
                   (case @outcome :ok :completed :timed-out :timed-out :errored) inc)
            (println (format "[futon1b-expensive-read] end id=%d shape=%s trace-id=%s elapsed-ms=%d outcome=%s"
                             id shape trace-id
                             (- (System/currentTimeMillis) started)
                             (name @outcome)))))))
    (do
      (.set (.getResponseHeaders ex) "Retry-After" "1")
      (swap! !expensive-read-stats #(-> % (update :rejected inc)
                                        (assoc :last-rejected-at (System/currentTimeMillis))))
      (println (format "[futon1b-admission] rejected uri=%s reason=expensive-read-busy oldest-holder-ms=%d"
                       (str (.getRequestURI ex))
                       (:oldest-holder-ms (expensive-read-snapshot))))
      (respond! ex 503 (pr-str {:ok false
                                :error :expensive-read-busy
                                :retry-after-seconds 1})))))

;; Background catch-ups start only while this many of futon1b-xt's four query
;; permits are free, so maintenance scans yield to interactive reads and
;; writes (2026-09-30: fts + hx catch-ups held two permits during a 504 storm).
(def ^:private catch-up-min-free-permits 2)

;; Hyperedge sidecar upkeep (2026-11-14, holes/E-xtdb-plan-cache-heap.md).
;; Every run repairs journaled ids by point read (cheap, no expensive-read
;; permit). The history audit (hx/catch-up!: whole-table system-time scans)
;; runs only every FUTON1B_HX_AUDIT_MS (default 6 h), within
;; FUTON1B_HX_AUDIT_BUDGET_MS (default 10 min) per run, resuming from its
;; per-leg checkpoints. It used to run every 15 min to completion under the
;; 60 s query deadline, which it stopped meeting on 11-13: from then on no
;; run completed and the index could not recover from any hook failure.

(defn- env-ms [k default]
  (or (some-> (System/getenv k) str/trim not-empty parse-long) default))

(def ^:private hx-audit-interval-ms (env-ms "FUTON1B_HX_AUDIT_MS" (* 6 60 60 1000)))
(def ^:private hx-audit-budget-ms (env-ms "FUTON1B_HX_AUDIT_BUDGET_MS" (* 10 60 1000)))
;; A page costs one scan of the whole hyperedges table (~37 s on 12-04
;; whether it returns 1 row or 16k), so throughput is set by the page size.
;; At 5000 the tombstone leg fell 24 h behind on 12-04 (16,203 superseded
;; versions of 2,683 ids in a day); 20000 clears a day of that in one scan.
(def ^:private hx-audit-page 20000)
(def ^:private hx-audit-page-timeout-s 300)

(defonce ^:private !hx-last-audit-at (atom 0))

(defn- hx-catch-up-with-permit!
  "Repair journaled ids, then run the history audit if due. The audit takes
   an expensive-read permit like other table scans (P0: both legs scan the
   whole hyperedges table); a busy budget skips it rather than queueing
   behind serving reads."
  []
  (let [repair (hx/repair-dirty! @!node)
        audit-due? (>= (- (System/currentTimeMillis) @!hx-last-audit-at)
                       hx-audit-interval-ms)]
    (cond
      (not audit-due?)
      {:changed 0 :repair repair :audit :not-due}

      (< (fxt/query-permits-available) catch-up-min-free-permits)
      {:skipped :query-permits-busy :repair repair}

      (.tryAcquire expensive-read-permit expensive-read-wait-ms TimeUnit/MILLISECONDS)
      (try
        (reset! !hx-last-audit-at (System/currentTimeMillis))
        (assoc (hx/catch-up! @!node :page hx-audit-page
                             :page-timeout-s hx-audit-page-timeout-s
                             :budget-ms hx-audit-budget-ms)
               :repair repair)
        (finally (.release expensive-read-permit)))

      :else {:skipped :expensive-read-busy :repair repair})))

(defn- ent-page-with-permit!
  "Run one bounded entity-index store page under one expensive-read permit.
  The permit is released before catch-up/fill asks for its next page."
  [f]
  (if (.tryAcquire expensive-read-permit expensive-read-wait-ms TimeUnit/MILLISECONDS)
    (try (f) (finally (.release expensive-read-permit)))
    (throw (ex-info "entity index page skipped: expensive reads busy"
                    {:entindex/error :expensive-read-busy}))))

(defn- ent-catch-up-with-permit! []
  (if (< (fxt/query-permits-available) catch-up-min-free-permits)
    {:skipped :query-permits-busy}
    (ent/catch-up! @!node :with-page-permit ent-page-with-permit!)))

(def ^:private tables
  [:hyperedges :entities :evidence :relations :type-catalog :docs :misc])

(defn- table-row-count
  "Count a table inside XTDB. Realizing every xt/id on-heap to count it took
   the 4g server heap down on Zone (2026-08-23, OOM from the restart script's
   pre-restart census); the aggregate never leaves the query engine."
  [node t]
  (or (:n (first (fxt/safe-q node (list '-> (list 'from t ['xt/id])
                                        '(aggregate {:n (row-count)})))))
      0))

(defn- health [^HttpExchange ex]
  ;; Liveness must never materialize or count the corpus. Operators can request
  ;; the census explicitly while profiling with ?deep=true.
  (if (= "true" ((query-params ex) "deep"))
    (let [node @!node
          counts (into {} (for [t tables] [t (table-row-count node t)]))]
      (respond! ex 200 (pr-str {:ok true :deep true :tables counts})))
    (respond! ex 200 (pr-str (merge {:ok true :deep false :node-open? (some? @!node)}
                                    (expensive-read-snapshot))))))

(defn- hyperedge-route [^HttpExchange ex]
  (let [method (.getRequestMethod ex)
        tail (uri-tail ex "/api/alpha/hyperedge")]
    (cond
      (and (= method "POST") (str/blank? tail))
      (let [payload (parse-payload ex)
            _ (penholder! ex payload)
            res (upsert-hyperedge! @!node payload)]
        (respond! ex (if (:ok res) 200 500) (pr-str res)))

      (and (= method "GET") (not (str/blank? tail)))
      (if-let [doc (graph/hyperedge-by-id @!node tail)]
        (respond! ex 200 doc)
        (respond! ex 404 {:error "not found" :hx/id tail}))

      :else
      (respond! ex 405 (pr-str {:ok false :error "POST (write) or GET /{id}"})))))

(defn- evidence-route
  "Dispatch everything under /api/alpha/evidence (API-CONTRACT §3).
  Subpath routing mirrors futon1a's match order: sessions and count
  before the generic {id} prefix; {id}/chain by suffix."
  [^HttpExchange ex]
  (let [method (.getRequestMethod ex)
        path (.getPath (.getRequestURI ex))
        tail (subs path (min (count "/api/alpha/evidence") (count path)))
        tail (if (str/starts-with? tail "/") (subs tail 1) tail)]
    (cond
      (and (= method "POST") (str/blank? tail))
      (let [payload (parse-payload ex)
            _ (penholder! ex payload)
            [status body] (ev/write-evidence! @!node payload)]
        (respond! ex status (pr-str body)))

      (not= method "GET")
      (respond! ex 405 (pr-str {:ok false :error "GET/POST only"}))

      (str/blank? tail)
      (with-expensive-read!
        ex
        (fn []
          (let [[status body]
                (ev/query-evidence-response @!node (query-params ex))]
            (respond! ex status body))))

      (= tail "count")
      (with-expensive-read!
        ex #(respond! ex 200 (ev/count-evidence @!node (query-params ex))))

      (= tail "sessions")
      (with-expensive-read!
        ex #(respond! ex 200 (ev/sessions @!node (query-params ex))))

      (str/ends-with? tail "/chain")
      (let [id (subs tail 0 (- (count tail) (count "/chain")))]
        (respond! ex 200 (ev/chain @!node id)))

      :else
      (if-let [doc (ev/fetch-by-id @!node tail)]
        (if (:evidence/id doc)
          (respond! ex 200 (dissoc doc :xt/id))
          (respond! ex 404 {:error "not found" :evidence/id tail}))
        (respond! ex 404 {:error "not found" :evidence/id tail})))))

(defn- derived-route
  "Writes, bounded lists/census, and exact point reads for derived rows."
  [^HttpExchange ex]
  (let [method (.getRequestMethod ex)
        tail (uri-tail ex "/api/alpha/derived")
        params (query-params ex)]
    (cond
      (and (= method "POST") (str/blank? tail))
      (let [payload (parse-payload ex)
            _ (penholder! ex payload)
            result (derived/write-derived! @!node payload)]
        (respond! ex (if (:no-op? result) 200 201) (pr-str result)))

      (and (= method "POST") (= tail "batch"))
      (let [payload (parse-payload ex)
            _ (penholder! ex payload)
            items (:derived payload)]
        (if-not (sequential? items)
          (respond! ex 400 (pr-str {:ok false
                                    :error "body needs :derived, a list of payloads"}))
          (let [results (derived/write-derived-batch! @!node (vec items))]
            (respond! ex 200 (pr-str {:ok (every? :ok results)
                                      :results results})))))

      (and (= method "GET") (= tail "census"))
      (let [unknown (seq (remove #{"family"} (keys params)))]
        (if unknown
          (respond! ex 400 (pr-str {:ok false :reason :unknown-parameters
                                    :parameters (vec (sort unknown))}))
          (with-expensive-read!
            ex #(respond! ex 200 (derived/census @!node (params "family"))))))

      (and (= method "GET") (str/blank? tail))
      (let [unknown (seq (remove #{"source-act-id" "family" "limit" "after"}
                                 (keys params)))
            limit (try (some-> (params "limit") Long/parseLong)
                       (catch Throwable _ ::invalid))]
        (cond
          unknown
          (respond! ex 400 (pr-str {:ok false :reason :unknown-parameters
                                    :parameters (vec (sort unknown))}))
          (and (nil? (params "source-act-id")) (nil? (params "family")))
          (respond! ex 400 (pr-str {:ok false :reason :missing-filter
                                    :required ["source-act-id" "family"]}))
          (or (= ::invalid limit) (and limit (not (<= 1 limit derived/list-max))))
          (respond! ex 400 (pr-str {:ok false :reason :invalid-limit
                                    :max derived/list-max}))
          :else
          (with-expensive-read!
            ex #(respond! ex 200 (derived/list-derived
                                  @!node {:source-act-id (params "source-act-id")
                                          :family (params "family") :limit limit
                                          :after (params "after")})))))

      (and (= method "GET") (not (str/blank? tail))
           (not (#{"batch" "census"} tail)))
      (if-let [doc (derived/fetch-by-id @!node tail)]
        (respond! ex 200 doc)
        (respond! ex 404 {:error "not found" :derived/id tail}))

      :else
      (respond! ex 405 (pr-str {:ok false
                                :error "POST, POST /batch, or GET /{id}"})))))

(defn- memory-assert-route [^HttpExchange ex]
  (if (= "POST" (.getRequestMethod ex))
    (let [payload (parse-payload ex)
          _ (penholder! ex payload)
          [status body] (write-memory-assert! @!node payload)]
      (respond! ex status body))
    (respond! ex 405 {:ok false :error "POST only"})))

(defn- arxana-command-route
  "POST /api/alpha/arxana/command — M-jvm-arxana increment 2: the ONLY write
  path for arxana/* records. Authenticated service principal
  (x-arxana-principal), expected-head assertion, atomic
  revision/head/outcome/journal transaction, idempotency by message id
  (futon1b-arxana; D3 write contract, V3 S1 semantics)."
  [^HttpExchange ex]
  (if (= "POST" (.getRequestMethod ex))
    (let [payload (parse-payload ex)
          principal (.getFirst (.getRequestHeaders ex) "x-arxana-principal")
          _ (arxana/authenticate! principal)
          res (arxana/conditional-command! @!node payload)]
      (when (and @!arxana-index
                 (#{:clusion/assert :evidence/append :assessment/append
                    :attempt/append :records/append} (:operation payload))
                 (not (:duplicate? res)))
        (try (arxana-index/catch-up! @!arxana-index @!node)
             (catch Throwable t
               (println "[arxana-index] post-write catch-up failed:" (.getMessage t)))))
      (respond! ex 200 res))
    (respond! ex 405 (pr-str {:ok false :error "POST only"}))))

(defn- attestation-after [payload]
  (when (contains? payload :after)
    (let [after (:after payload)]
      (when-not (and (vector? after) (= 2 (count after))
                     (string? (first after))
                     (<= (count (first after)) 1024)
                     (string? (second after)) (not (str/blank? (second after)))
                     (<= (count (second after)) 1024))
        (throw (gates/layered-error 4 :invalid-attestation-cursor
                                    {:expected "[event-time-string nonblank-attestation-id-string], each at most 1024 characters"
                                     :got after})))
      after)))

(defn- arxana-query-route [^HttpExchange ex]
  (if (= "POST" (.getRequestMethod ex))
    (let [payload (parse-payload ex)
          principal (.getFirst (.getRequestHeaders ex) "x-arxana-principal")
          _ (arxana/authenticate! principal)]
      (when (contains? payload :valid-time)
        (arxana/validate-valid-time (:valid-time payload))
        (when-not (#{:record-by-id :records-by-type :records-by-field :records-by-field-range :records-by-span-overlap :type-census :records-by-ids :count-by-field} (:query/type payload))
          (throw (gates/layered-error 4 :arxana-valid-time-unsupported
                                      {:category :unsupported :query/type (:query/type payload)}))))
      (if-let [idx @!arxana-index]
        (respond! ex 200
                  (case (:query/type payload)
                    (:attestations-by-subjects :role-reverse-many) (arxana-index/many-sets idx @!node payload)
                    :records-by-ids (with-expensive-read! ex #(arxana/records-by-ids @!node payload))
                    :count-by-field (with-expensive-read! ex #(arxana/count-by-field @!node payload))
                    :role-reverse (arxana-index/query-edges idx @!node payload)
                    (:records-by-type :records-by-field :records-by-field-range :records-by-span-overlap :type-census)
                    (with-expensive-read! ex #(arxana-index/catalogue-query idx @!node payload))
                    :edge-join (with-expensive-read!
                                 ex #(arxana/edge-join @!node payload))
                    :attestations (arxana-index/attestations idx @!node
                                                            (or (:subject-id payload)
                                                                (:subject-clusion-id payload))
                                                            (or (:limit payload) 50)
                                                            (attestation-after payload))
                    :assessments (arxana-index/assessments idx @!node
                                                          (:subject-id payload)
                                                          (or (:limit payload) 50))
                    :attempts (arxana-index/attempts idx @!node
                                                    (:subject-id payload)
                                                    (:interpreter-id payload)
                                                    (or (:limit payload) 50))
                    :pattern-score (arxana-index/pattern-score idx @!node
                                                              (:pattern-id payload)
                                                              (:window payload))
                    :record-by-id
                    (if-let [record (if (contains? payload :valid-time)
                                         (arxana/record-by-id @!node (:record-id payload) (:valid-time payload))
                                         (arxana/record-by-id @!node (:record-id payload)))]
                      {:status :ok :record record}
                      {:status :missing :record-id (:record-id payload)})
                    :artifact-head
                    {:status :ok
                     :artifact/id (:artifact-id payload)
                     :head/revision-id (arxana/current-head @!node (:artifact-id payload))}
                    :revision-by-id
                    (if-let [revision (arxana/revision-by-id @!node (:revision-id payload))]
                      (assoc revision :status :ok)
                      {:status :missing :revision-id (:revision-id payload)})
                    :clusion-endpoints
                    (if-let [c (arxana/clusion-by-id @!node (:clusion-id payload))]
                      {:status :ok :watermark (arxana/source-sequence @!node)
                       :endpoint-ids (mapv arxana-index/endpoint-id (:endpoints c))}
                      {:status :missing :clusion-id (:clusion-id payload)})
                    :rebuild (arxana-index/rebuild! idx @!node)
                    {:status :unsupported :query/type (:query/type payload)}))
        (respond! ex 503 {:status :unavailable :reason :arxana-index-not-attached})))
    (respond! ex 405 {:ok false :error "POST only"})))

(defn- entity-route [^HttpExchange ex]
  (let [method (.getRequestMethod ex)
        tail (uri-tail ex "/api/alpha/entity")
        p (query-params ex)]
    (cond
      (and (= method "POST") (str/blank? tail))
      (let [payload (parse-payload ex)
            _ (penholder! ex payload)
            res (graph/write-entity! @!node payload)]
        (respond! ex 200 (pr-str res)))

      (not= method "GET")
      (respond! ex 405 (pr-str {:ok false :error "GET/POST only"}))

      (str/blank? tail)
      (let [[status body] (graph/entity-by-external
                           @!node {:source (p "source") :external-id (p "external-id")})]
        (respond! ex status body))

      :else
      (let [{:keys [doc warrant]} (graph/fetch-entity-warranted @!node tail)]
        (if doc
          (respond! ex 200 {:profile "default"
                            :entity (graph/public-entity doc)})
          ;; The warrant says the alias scan completed and found nothing,
          ;; under which entity-write basis (futon1b_graph.clj, alias warrants).
          (respond! ex 404 (cond-> {:error "Entity not found"
                                    :profile "default" :entity-id tail}
                             warrant (assoc :warrant warrant))))))))

(defn- documents-retract-route [^HttpExchange ex]
  (if (= "POST" (.getRequestMethod ex))
    (let [payload (parse-payload ex)
          _ (penholder! ex payload)]
      (respond! ex 200 (pr-str (graph/retract-documents! @!node payload))))
    (respond! ex 405 (pr-str {:ok false :error "POST only"}))))

(defn- entities-latest-route [^HttpExchange ex]
  (let [p (query-params ex)]
    (when-not (p "type")
      (throw (gates/layered-error 4 :missing-required {:required ["type"]})))
    (with-expensive-read!
      ex #(respond! ex 200 (graph/entities-latest
                            @!node {:type (p "type")
                                    :limit (parse-limit p)}
                            fxt/timed-q)))))

(defn- entities-route [^HttpExchange ex]
  (let [p (query-params ex)]
    (if (p "type")
      ;; Both flags are spelled `X=false` and both default to true: unlike
      ;; /hyperedges, where the total is opt-in, this route has always returned
      ;; a total and a stable ordering, so only an explicit `false` drops one
      ;; and no existing caller changes. Each `false` removes one full type scan
      ;; (TN-entities-speedups-2026-09-26.md).
      (let [opts {:type (p "type")
                  :limit (parse-limit p)
                  :after (p "after")
                  :include-total? (not= "false" (p "include-total"))
                  :ordered? (not= "false" (p "ordered"))}]
        ;; Validate the window before taking a permit: a 400 must not count as
        ;; an admitted-then-errored read in the holder stats.
        (when-let [refusal (graph/entities-query-refusal opts)]
          (throw refusal))
        (with-expensive-read!
          ex #(respond! ex 200 (graph/entities-query @!node opts fxt/timed-q))))
      (respond! ex 400 (pr-str {:error "entities requires ?type=<entity-type>"})))))

(defn- entities-batch-route [^HttpExchange ex]
  (if (= "POST" (.getRequestMethod ex))
    (let [payload (parse-payload ex)
          _ (penholder! ex payload)
          res (graph/write-entities-batch! @!node payload)]
      (respond! ex 200 (pr-str res)))
    (respond! ex 405 (pr-str {:ok false :error "POST only"}))))

(defn- relation-route [^HttpExchange ex]
  (if (= "POST" (.getRequestMethod ex))
    (let [payload (parse-payload ex)
          _ (penholder! ex payload)
          res (graph/write-relation! @!node payload)]
      (respond! ex 200 (pr-str res)))
    (respond! ex 405 (pr-str {:ok false :error "POST only"}))))

(defn- hyperedges-batch-route [^HttpExchange ex]
  (if (= "POST" (.getRequestMethod ex))
    (let [payload (parse-payload ex)
          _ (penholder! ex payload)
          items (:hyperedges payload)]
      (if-not (sequential? items)
        (respond! ex 400 (pr-str {:ok false :error "body needs :hyperedges, a list of hyperedge payloads"}))
        (let [results (write-hyperedges-batch! @!node (vec items))]
          (respond! ex 200 (pr-str {:ok (every? :ok results) :results results})))))
    (respond! ex 405 (pr-str {:ok false :error "POST only"}))))

(defn- relations-batch-route [^HttpExchange ex]
  (if (= "POST" (.getRequestMethod ex))
    (let [payload (parse-payload ex)
          _ (penholder! ex payload)
          res (graph/write-relations-batch! @!node payload)]
      (respond! ex 200 (pr-str res)))
    (respond! ex 405 (pr-str {:ok false :error "POST only"}))))

(defn- relations-route [^HttpExchange ex]
  (let [p (query-params ex)]
    (if (or (p "type") (p "types") (p "from") (p "to"))
      (with-expensive-read!
        ex #(respond! ex 200 (graph/relations-query
                              @!node {:type (p "type")
                                      :types (some-> (p "types")
                                                     (str/split #","))
                                      :from (p "from")
                                      :to (p "to")
                                      :limit (parse-limit p)
                                      :hydrate? (= "true" (p "hydrate"))})))
      (respond! ex 400
                (pr-str {:error "relations requires type, from, or to"})))))

(defn- graph-inhabited-route [^HttpExchange ex]
  (if (= "POST" (.getRequestMethod ex))
    (let [payload (parse-payload ex)
          bindings (:bindings payload)]
      (if (vector? bindings)
        (respond! ex 200
                  (pr-str {:bindings (graph/inhabitation @!node bindings)}))
        (respond! ex 400 (pr-str {:error "vector :bindings required"}))))
    (respond! ex 405 (pr-str {:ok false :error "POST only"}))))

(def ^:private max-hyperedge-window 1000)

(defn- parse-hyperedge-limit
  "Hyperedge windows are capped at 1,000 (E-futon1b-gc-wedge): a limit=10000
  request is pushed down before hydration but still means up to 10k point
  hydrations and a materialised response held in the window cache. Callers
  advance `after` instead."
  [p]
  (let [limit (parse-limit p)]
    (when (> limit max-hyperedge-window)
      (throw (gates/layered-error
              4 :invalid-limit
              {:provided (p "limit") :minimum 1 :maximum max-hyperedge-window
               :hint "advance `after` to page"})))
    limit))

(defn- parse-hyperedge-fields
  [raw]
  (when (some? raw)
    (->> (str/split raw #",")
         (map str/trim)
         (remove str/blank?)
         distinct
         vec)))

(defn- hyperedges-route [^HttpExchange ex]
  (let [p (query-params ex)]
    (if (or (p "type") (p "end") (p "end-prefix"))
      ;; Validate the window before taking a permit: a 400 must not count as
      ;; an admitted-then-errored read in the holder stats.
      (let [limit (parse-hyperedge-limit p)
            opts {:type (p "type") :end (p "end")
                  :end-prefix (p "end-prefix")
                  :limit limit
                  :after (p "after")
                  :repo (p "repo")
                  :source-file (p "source-file")
                  :mission (p "mission")
                  :fields (parse-hyperedge-fields (p "fields"))
                  :valid-as-of (parse-instant (or (p "valid-as-of")
                                                  (p "as-of")))
                  :system-as-of (parse-instant (p "system-as-of"))
                  ;; Exact totals are opt-in: counting scans the full matching
                  ;; type, and false enables bounded-window caching.
                  :include-total? (= "true" (p "include-total"))
                  :latest? (= "true" (p "latest"))}
            respond #(respond! ex 200 (graph/hyperedges-query
                                       @!node opts fxt/timed-q))]
        ;; A current clock projection is one indexed SQLite window, not a
        ;; corpus read. Every fallback keeps today's admission path.
        ;; Fix C: a backfilled current doc projection is the same shape of
        ;; read for any type, so it takes the same bypass.
        (if (or (graph/clock-projection-servable? opts)
                (graph/type-projection-servable? opts))
          (respond)
          (with-expensive-read! ex respond)))
      (respond! ex 400 (pr-str {:error "type or end parameter required"})))))

(defn- census-route [^HttpExchange ex]
  (let [p (query-params ex)]
    (if (or (p "type") (p "entity-type"))
      (with-expensive-read!
        ex #(respond! ex 200 (pr-str (graph/census
                                      @!node {:type (p "type")
                                              :entity-type (p "entity-type")}))))
      (respond! ex 400
                (pr-str {:error "census requires ?type=<hx-type> or ?entity-type=<type>"})))))

;; ---------------------------------------------------------------------------
;; P6b: scope sidecar routes (futon1b-scopeindex). The ns owns the schema and
;; the Q6/Q7/Q8 read fns; here is only the HTTP seam.
;; ---------------------------------------------------------------------------

(def ^:private scope-lines-re #"^(\d+)-(\d+)$")

(defn- parse-scope-lines
  "Parse ?lines=a-b into [a b] longs; nil when malformed or a > b. Q7's
   overlap is CLOSED-interval (futon1b-scopeindex ns docstring)."
  [raw]
  (when-let [[_ a b] (re-matches scope-lines-re (str raw))]
    (let [a (Long/parseLong a) b (Long/parseLong b)]
      (when (<= a b) [a b]))))

(defn- scopes-route
  "GET /api/alpha/scopes — P6b scope sidecar reads (futon1b-scopeindex).
   Exactly one selector:
     ?paper=P            → Q6 scopes-of-paper
     ?paper=P&lines=a-b  → Q7 scopes-overlapping (closed interval)
     ?kind=K             → Q8 scopes-of-kind
   Optional ?run=R restricts the read to one run. 400 on missing,
   conflicting or malformed params (same shapes as census-route); typed
   503 :scope-sidecar-unavailable when the sidecar is not attached (no
   store-dir at startup, or text init failed — the XTDB routes still
   serve then, so this is a refusal, not a 500)."
  [^HttpExchange ex]
  (if-not (= "GET" (.getRequestMethod ex))
    (respond! ex 405 (pr-str {:ok false :error "GET only"}))
    (let [ds @text/!ds]
      (if-not ds
        (respond! ex 503 (pr-str {:ok false
                                  :error :scope-sidecar-unavailable
                                  :hint "sidecar attaches only when the server has a store-dir"}))
        (let [p (query-params ex)
              paper (not-empty (p "paper"))
              kind (not-empty (p "kind"))
              run (not-empty (p "run"))
              lines-raw (p "lines")
              opts (cond-> {} run (assoc :run run))]
          (cond
            (= (some? paper) (some? kind))
            (respond! ex 400
                      (pr-str {:error "scopes requires exactly one of ?paper=P or ?kind=K"}))

            (and kind (some? lines-raw))
            (respond! ex 400 (pr-str {:error "?lines= applies only with ?paper="}))

            (and paper (some? lines-raw))
            (if-let [[a b] (parse-scope-lines lines-raw)]
              (let [rows (scope/scopes-overlapping ds paper a b opts)]
                (respond! ex 200 (pr-str {:ok true :scopes rows :count (count rows)})))
              (respond! ex 400 (pr-str {:error "malformed ?lines= (expected a-b with a <= b)"
                                        :provided lines-raw})))

            paper
            (let [rows (scope/scopes-of-paper ds paper opts)]
              (respond! ex 200 (pr-str {:ok true :scopes rows :count (count rows)})))

            :else
            (let [rows (scope/scopes-of-kind ds kind opts)]
              (respond! ex 200 (pr-str {:ok true :scopes rows :count (count rows)})))))))))

(defn- scope-index-runs-from-env!
  "P6b: index the run dirs listed in FUTON1B_SCOPE_RUNS (colon-separated;
   unset or empty = none). Called in a background future at startup: a
   slow or missing run directory must not delay serving, and one failing
   run must not stop the others (or the server) — same contract as the
   [fts] catch-up thread. Returns the number of runs successfully
   indexed, so tests can assert the empty-env case indexes nothing."
  []
  (let [runs (->> (str/split (or (System/getenv "FUTON1B_SCOPE_RUNS") "") #":")
                  (map str/trim)
                  (remove str/blank?))]
    (reduce (fn [n run-dir]
              (try
                (let [{:keys [run rows elapsed-ms skipped]}
                      (scope/index-run! run-dir)]
                  (println (format "[scopeindex] run %s rows %s ms %s%s"
                                   run rows elapsed-ms
                                   (if skipped " (watermark unchanged)" "")))
                  (inc n))
                (catch Throwable t
                  (println (format "[scopeindex] run %s failed: %s"
                                   run-dir (.getMessage t)))
                  n)))
            0 runs)))

(defn- write-log-route
  "GET /api/alpha/write-log?limit=N&kind=put-failed|shape — read-only view of
  the rescue/failure record (in-memory tail; :file names the durable copy)."
  [^HttpExchange ex]
  (if (= "GET" (.getRequestMethod ex))
    (let [p (query-params ex)
          limit (some-> (p "limit") (Long/parseLong))
          kind (some-> (p "kind") keyword)]
      (respond! ex 200
                (pr-str (assoc (write-log/entries
                                [graph/!shape-log ev/!shape-log]
                                {:limit limit :kind kind})
                               :ok true))))
    (respond! ex 405 {:ok false :error "GET only"})))

(defn- restart-readiness-route [^HttpExchange ex]
  (if (= "GET" (.getRequestMethod ex))
    (respond! ex 200 (graph/restart-readiness-status @!node))
    (respond! ex 405 {:ok false :error "GET only"})))

(defn- types-route [^HttpExchange ex]
  (let [method (.getRequestMethod ex)
        tail (uri-tail ex "/api/alpha/types")]
    (cond
      (and (= method "GET") (str/blank? tail))
      (respond! ex 200 (pr-str (graph/list-types @!node)))

      (and (= method "POST") (#{"parent" "merge"} tail))
      (let [payload (parse-payload ex)]
        (respond! ex 200 (pr-str (graph/types-mutate! @!node (keyword tail) payload))))

      :else
      (respond! ex 404 (pr-str {:error {:reason :not-found :path (str "/types/" tail)}})))))

(defn- memory-search-route [^HttpExchange ex]
  (let [p (query-params ex)
        opts (cond-> {:limit (parse-limit p)}
               (p "type")   (assoc :type (keyword (p "type")))
               (p "author") (assoc :author (p "author"))
               (p "since")  (assoc :since (p "since"))
               (p "tags")   (assoc :tags (mapv keyword (str/split (p "tags") #",")))
               (p "text")   (assoc :text (p "text")))]
    (with-expensive-read!
      ex #(respond! ex 200 (pr-str (zm/memory-search @!node opts))))))

(defn- respond-memory-projection!
  [^HttpExchange ex opts]
  (respond! ex 200
            (pr-str
             (cond-> (graph/memory-projection-components @!node opts)
               (request-trace-id ex)
               (assoc :trace-id (request-trace-id ex))))))

(defn- memory-projection-route
  "POST a bounded read-only multi-endpoint memory projection.

  This is POST because the bounded endpoint vector and temporal basis are a
  structured query, not because it mutates the store."
  [^HttpExchange ex]
  (if (= "POST" (.getRequestMethod ex))
    (let [payload (parse-payload ex)
          opts {:endpoints (:endpoints payload)
                :limit (or (:limit payload) 10)
                :valid-as-of
                (parse-instant (or (:valid-as-of payload)
                                   (:as-of payload)))
                :system-as-of
                (parse-instant (:system-as-of payload))}]
      ;; Current projection is a synchronously maintained in-memory index,
      ;; not a corpus scan. It must remain available while the heavyweight
      ;; WM census holds both expensive-read permits. Explicit bitemporal
      ;; projection still reaches XTDB and therefore retains admission.
      (if (or (:valid-as-of opts) (:system-as-of opts))
        (with-expensive-read! ex #(respond-memory-projection! ex opts))
        (respond-memory-projection! ex opts)))
    (respond! ex 405 (pr-str {:ok false :error "POST only"}))))

(defn- text-search-route
  "GET /api/alpha/evidence/text-search — unified content/attribute candidate
   search with store-side re-check. q is optional; tags is repeatable.
   scope defaults to acts (the explicit participant-act allow-list); scope=all
   requests the legacy unscoped population.
   ?df=t1,t2 returns index-only document frequencies; ?stats=true returns
   index stats instead. POST {:op :catch-up} (penholder-gated) starts a
   background catch-up/rebuild."
  [^HttpExchange ex]
  (let [method (.getRequestMethod ex)
        p (query-params ex)
        tags (->> (query-param-values ex "tags")
                  (mapcat #(str/split % #","))
                  (map str/trim)
                  (remove str/blank?)
                  vec)]
    (cond
      (= method "POST")
      (let [payload (parse-payload ex)
            _ (penholder! ex payload)]
        (future
          (try (println "[fts] catch-up:" (pr-str (text/catch-up! @!node)))
               (catch Throwable t (println "[fts] catch-up failed:" (.getMessage t)))))
        (respond! ex 202 (pr-str {:ok true :started :catch-up})))

      (not= method "GET")
      (respond! ex 405 (pr-str {:ok false :error "GET (search) or POST (catch-up)"}))

      (= "true" (p "stats"))
      (respond! ex 200 (pr-str (assoc (text/stats @!node)
                                      :ok true
                                      :hx (hx/hx-stats))))

      (not (str/blank? (str (p "df"))))
      (let [terms (->> (str/split (p "df") #",")
                       (map str/trim)
                       (remove str/blank?)
                       vec)
            ;; df now honours the same filters as search. Until 2026-08-19 these
            ;; were silently DROPPED -- ?df=x&type=:memory returned whole-index
            ;; numbers with HTTP 200, indistinguishable from a scoped answer.
            filters (cond-> {}
                      (p "author") (assoc :author (p "author"))
                      (p "session-id") (assoc :session-id (p "session-id"))
                      (p "since") (assoc :since (p "since"))
                      (p "before") (assoc :before (p "before"))
                      (p "type") (assoc :type (p "type"))
                      (p "claim-type") (assoc :claim-type (p "claim-type"))
                      (seq tags) (assoc :tags tags)
                      (p "subject-type") (assoc :subject-type (p "subject-type"))
                      (p "subject-id") (assoc :subject-id (p "subject-id"))
                      (p "pattern-id") (assoc :pattern-id (p "pattern-id")))]
        (if (> (count terms) text/max-df-terms)
          (respond! ex 400
                    (pr-str {:error "too many df terms"
                             :maximum text/max-df-terms}))
          (respond! ex 200
                    (pr-str (assoc (text/document-frequencies terms filters)
                                   :ok true)))))

      (= "memory-sidecar" (p "source"))
      ;; Advisory 狗 recall: ev_fts/ev_attr/ev_tags rank and filter, ev_doc
      ;; supplies the public memory fields. It performs no XTDB read and does
      ;; not consume an expensive-read permit; memory-recall-search caps the
      ;; requested limit at 20.
      (if (str/blank? (str (p "q")))
        (respond! ex 400 (pr-str {:ok false :error "q required for memory-sidecar"}))
        (respond! ex 200
                  (pr-str (assoc (text/memory-recall-search
                                  {:q (p "q") :limit (parse-limit p)})
                                 :ok true))))

      :else
      (with-expensive-read!
        ex
        #(let [scope-param (some-> (p "scope") str/lower-case)
               scope (cond
                       (or (nil? scope-param) (= "" scope-param)
                           (= "acts" scope-param)) :acts
                       (= "all" scope-param) :all
                       :else ::invalid)
               params (cond-> {:limit (parse-limit p)
                               :offset (parse-text-offset p)
                               :scope scope
                               :hydrate (not= "false"
                                              (str/lower-case
                                               (str (p "hydrate"))))}
                        (not (str/blank? (str (p "q"))))
                        (assoc :q (p "q"))
                        (p "author") (assoc :author (p "author"))
                        (p "session-id") (assoc :session-id (p "session-id"))
                        (p "since") (assoc :since (p "since"))
                        (p "before") (assoc :before (p "before"))
                        (p "type") (assoc :type (p "type"))
                        (p "claim-type") (assoc :claim-type (p "claim-type"))
                        (seq tags) (assoc :tags tags)
                        (p "subject-type") (assoc :subject-type (p "subject-type"))
                        (p "subject-id") (assoc :subject-id (p "subject-id"))
                        (p "pattern-id") (assoc :pattern-id (p "pattern-id"))
                        (p "include-ephemeral")
                        (assoc :include-ephemeral
                               (= "true" (str/lower-case
                                          (p "include-ephemeral")))))]
           (if (= ::invalid scope)
             (respond! ex 400 (pr-str {:ok false :error "scope must be acts or all"}))
             (respond! ex 200 (pr-str (assoc (text/search @!node params)
                                             :ok true)))))))))

(defonce ^:private !server-executors (atom {}))

(defn- bounded-executor
  "A fixed worker pool with a finite handoff queue. JDK HttpServer otherwise
  feeds Executors/newFixedThreadPool's unbounded queue: timed-out clients can
  accumulate thousands of Exchange objects until the dispatcher itself OOMs."
  [threads queue-capacity]
  (request-executor/bounded-executor threads queue-capacity))

(defn stop-server!
  "Stop a server returned by start-server! and release its worker threads."
  [^HttpServer server]
  (.stop server 0)
  ;; Cancel the FTS repair loop too — it closes over the node, so leaving it
  ;; scheduled past shutdown means a catch-up against a closed node every
  ;; interval, forever.
  (text/stop-periodic-catch-up!)
  (hx/stop-periodic-catch-up!)
  (when-let [{:keys [executor companions]} (get @!server-executors server)]
    (swap! !server-executors dissoc server)
    (.shutdownNow ^java.util.concurrent.ExecutorService executor)
    (doseq [{companion-server :server companion-executor :executor} companions]
      (.stop ^HttpServer companion-server 0)
      (.shutdownNow ^java.util.concurrent.ExecutorService companion-executor)))
  nil)

(defn- socket-address [bind-host port]
  (if (str/blank? bind-host)
    (InetSocketAddress. (int port))
    (InetSocketAddress. ^String bind-host (int port))))

(defn- await-log-replay!
  "Block until the node has processed every message submitted to its log
  (per database), or until timeout-ms passes. Returns the final status keys."
  ([node] (await-log-replay! node 600000))
  ([node timeout-ms]
   (let [deadline (+ (System/currentTimeMillis) timeout-ms)
         caught-up? (fn [{:keys [latest-submitted-msg-ids latest-processed-msg-ids]}]
                      ;; XTDB 2.1: {db-name [msg-id-per-partition ...]}
                      (every? (fn [[db submitted]]
                                (let [processed (vec (get latest-processed-msg-ids db))]
                                  (every? (fn [[i s]]
                                            (or (nil? s)
                                                (let [p (get processed i)]
                                                  (and (some? p) (>= p s)))))
                                          (map-indexed vector submitted))))
                              latest-submitted-msg-ids))]
     (loop []
       (let [status (select-keys (xt/status node)
                                 [:latest-submitted-msg-ids :latest-processed-msg-ids])]
         (cond
           (caught-up? status)
           (do (println "[startup] log replay complete" (pr-str status)) status)

           (> (System/currentTimeMillis) deadline)
           (throw (ex-info "log replay did not finish before Arxana rebuild" status))

           :else (do (Thread/sleep 500) (recur))))))))

(defn start-server! [{:keys [store-dir port health-port node bind-host
                             write-log-path arxana-index-path]}]
  (gates/seed-mission-contract!)
  (reset! !node (or node (zm/open-store store-dir)))
  ;; A freshly opened node replays its log tail in the background, so for the
  ;; first seconds after open the store is still changing under every boot
  ;; step below (Arxana rebuild, memory projection, sidecar checkpoints).
  ;; Wait for replay to reach the submitted log head before any of them read
  ;; it. See TN-arxana-source-sequence.md (outage 2026-11-17).
  (await-log-replay! @!node)
  (reset! !arxana-index
          (when-let [path (or arxana-index-path
                              (when store-dir (str store-dir "/arxana-index.db")))]
            (let [idx (arxana-index/open-index path)]
              ;; rebuild! refuses a moving source; await-log-replay! above
              ;; is what makes the source still at this point.
              (arxana-index/rebuild! idx @!node)
              idx)))
  ;; Warrants describe the previous node's store, if any.
  (graph/invalidate-alias-warrants!)
  ;; Durable write log: every rescue and failed put appended beside the store.
  (when-let [path (or write-log-path
                      (when store-dir (write-log/file-path store-dir)))]
    (println "[write-log] durable record at"
             (write-log/attach-file! path [graph/!shape-log ev/!shape-log])))
  ;; Build the coherent current-memory projection before accepting traffic.
  ;; A failed/bounded build is a startup failure, never a partially warm route.
  (println "[memory-projection] current index"
           (pr-str (graph/initialize-memory-projection! @!node)))
  ;; D1 sidecar: open/create the FTS5 db beside the store, then catch up in
  ;; the background (first boot = full build; steady state = the tail since
  ;; last-at). Failures here must not block serving.
  ;;
  ;; No store-dir (a caller-supplied node) means no sidecar location that
  ;; belongs to this store: it used to resolve to /fts5-evidence.db, shared by
  ;; every such server, whose checkpoint then described some other store.
  ;; Evidence tag reads trust that checkpoint (futon1b-evidence tag-window),
  ;; so a borrowed one silently truncates them.
  (if-not store-dir
    (println "[fts] no store-dir: sidecar not attached")
  (try
    (let [{:keys [path last-at]} (text/init! {:store-dir store-dir})]
      (hx/init!)
      (ent/init!)
      (ent/set-page-permit! ent-page-with-permit!)
      ;; P6b: scope tables on the same sidecar. The DDL is cheap and
      ;; idempotent, so it stays on the startup path; run indexing does
      ;; not — see the future below.
      (scope/init!)
      (println (format "[fts] sidecar at %s (last-at %s)" path (or last-at "none — full build")))
      ;; P6b: index FUTON1B_SCOPE_RUNS off the startup path (background
      ;; future): a slow/absent run dir must not delay serving, and a
      ;; failing run must not stop the server (scope-index-runs-from-env!
      ;; catches per run). No startup-periodic re-index in this packet —
      ;; re-indexing is an operator action until claude-12 says otherwise.
      (future (scope-index-runs-from-env!))
      (doto (Thread. (fn []
                       (try (println "[fts] catch-up:" (pr-str (text/catch-up! @!node)))
                            (catch Throwable t
                              (println "[fts] catch-up failed:" (.getMessage t))))
                       ;; Until this completes, evidence reads keep scanning
                       ;; the store (text/complete? is false).
                       (try (println "[fts] reconcile:" (pr-str (text/reconcile! @!node)))
                            (catch Throwable t
                              (println "[fts] reconcile failed:" (.getMessage t))))

                       (try (println "[hxindex] boot catch-up:"
                                     (pr-str (hx-catch-up-with-permit!)))
                            (catch Throwable t
                              (println "[hxindex] boot catch-up failed:"
                                       (.getMessage t))))
                       ;; No entity fill here: before an operator explicitly
                       ;; calls ent/fill!, this reports :not-filled and reads
                       ;; remain disabled.
                       (try (println "[entindex] boot catch-up:"
                                     (pr-str (ent-catch-up-with-permit!)))
                            (catch Throwable t
                              (println "[entindex] boot catch-up failed:"
                                       (.getMessage t))))
                       ;; A fill is started only by an operator. One that a
                       ;; restart interrupted resumes here, from its saved
                       ;; checkpoint, yielding to interactive reads; the
                       ;; periodic catch-up then opens the read gate.
                       (when (ent/fill-in-progress?)
                         (future
                           (try (println "[entindex] resumed fill:"
                                         (pr-str (ent/fill! @!node :min-free-permits
                                                            catch-up-min-free-permits)))
                                (catch Throwable t
                                  (println "[entindex] resumed fill failed:"
                                           (.getMessage t))))))
                       ;; Only after the boot build: the repair loop is
                       ;; single-flighted against it anyway, but starting it
                       ;; here keeps the first run a genuine tail scan.
                       (try (println "[fts] periodic catch-up:"
                                     (pr-str (text/start-periodic-catch-up! @!node)))
                            (catch Throwable t
                              (println "[fts] periodic catch-up not started:"
                                       (.getMessage t))))
                       (try (println "[hxindex] periodic catch-up:"
                                     (pr-str (hx/start-periodic-catch-up!
                                              @!node
                                              ;; each run is a cheap journal
                                              ;; repair; the audit gates itself
                                              :interval-ms (env-ms "FUTON1B_HX_REPAIR_MS" 60000)
                                              :catch-up-fn hx-catch-up-with-permit!)))
                            (catch Throwable t
                              (println "[hxindex] periodic catch-up not started:"
                                       (.getMessage t))))
                       (try (println "[entindex] periodic catch-up:"
                                     (pr-str (ent/start-periodic-catch-up!
                                              @!node
                                              :catch-up-fn ent-catch-up-with-permit!)))
                            (catch Throwable t
                              (println "[entindex] periodic catch-up not started:"
                                       (.getMessage t))))))
        (.setDaemon true)
        (.start)))
    (catch Throwable t
      (println "[fts] init failed (serving continues):" (.getMessage t)))))
  (let [server (HttpServer/create (socket-address bind-host port) 50)
        ;; Eight request workers keep short reads moving while projection
        ;; builds wait on their lock (benchmarks/tuning-2026-09-11-r3).
        executor (bounded-executor 8 16)
        health-server (when health-port
                        (HttpServer/create (socket-address bind-host health-port) 8))
        health-executor (when health-server (bounded-executor 1 4))]
    (.createContext server "/health" (handler health))
    ;; NB JDK HttpServer matches contexts by raw string prefix — the longer
    ;; /api/alpha/hyperedges context must be registered so it wins over
    ;; /api/alpha/hyperedge for the plural query route (same for entities).
    (.createContext server "/api/alpha/hyperedge" (handler hyperedge-route))
    ;; Var indirection lets a namespace reload update the admission split
    ;; without restarting the single-process XTDB store.
    (.createContext server "/api/alpha/hyperedges" (handler #'hyperedges-route))
    (.createContext server "/api/alpha/evidence" (handler evidence-route))
    ;; Registered by var so a later namespace reload reaches the route.
    (.createContext server "/api/alpha/derived" (handler #'derived-route))
    (.createContext server "/api/alpha/memory/assert" (handler memory-assert-route))
    ;; M-jvm-arxana increment 2: authenticated conditional command route.
    (.createContext server "/api/alpha/arxana/command" (handler #'arxana-command-route))
    (.createContext server "/api/alpha/arxana/query" (handler #'arxana-query-route))
    ;; longer prefix wins (see NB above): text-search must out-rank /evidence
    ;; By var, so a reload of this ns reaches the live route (see /scopes).
    (.createContext server "/api/alpha/evidence/text-search" (handler #'text-search-route))
    (.createContext server "/api/alpha/entity" (handler entity-route))
    (.createContext server "/api/alpha/entities" (handler entities-route))
    (.createContext server "/api/alpha/entities/latest" (handler entities-latest-route))
    ;; longer prefix wins (see NB above): batch must out-rank /entities
    (.createContext server "/api/alpha/entities/batch" (handler entities-batch-route))
    (.createContext server "/api/alpha/documents/retract" (handler documents-retract-route))
    (.createContext server "/api/alpha/relation" (handler relation-route))
    (.createContext server "/api/alpha/relations" (handler relations-route))
    ;; longer prefix wins (see NB above): batch must out-rank /relations
    (.createContext server "/api/alpha/relations/batch" (handler relations-batch-route))
    (.createContext server "/api/alpha/hyperedges/batch" (handler hyperedges-batch-route))
    (.createContext server "/api/alpha/graph/inhabited" (handler graph-inhabited-route))
    (.createContext server "/api/alpha/census" (handler census-route))
    ;; Registered through the VAR, not the fn value: createContext captures
    ;; its handler argument, and routes captured by value keep calling the
    ;; old closure until a restart (TN-entities-speedups-2026-09-26.md:
    ;; "start-server! registers each route by VALUE, not by var"). Passing
    ;; #'scopes-route lets a later reload of this ns take effect live.
    (.createContext server "/api/alpha/scopes" (handler #'scopes-route))
    (.createContext server "/api/alpha/write-log" (handler write-log-route))
    (.createContext server "/api/alpha/restart-readiness"
                    (handler restart-readiness-route))
    (.createContext server "/api/alpha/types" (handler types-route))
    (.createContext server "/api/alpha/memory/search" (handler memory-search-route))
    (.createContext server "/api/alpha/memory/projection"
                    (handler memory-projection-route))
    (.setExecutor server executor)
    (when health-server
      (.createContext health-server "/health" (handler health))
      (.setExecutor health-server health-executor))
    (swap! !server-executors assoc server
           {:executor executor
            :companions (cond-> []
                          health-server
                          (conj {:server health-server :executor health-executor}))})
    (.start server)
    (when health-server (.start health-server))
    (println (format "futon1b-server up on %s:%d (store %s)"
                     (or (not-empty bind-host) "*") port store-dir))
    (when health-server
      (println (format "futon1b independent liveness up on :%d" health-port)))
    server))

(defn- parse-args [args]
  (loop [args args opts {:store-dir "migration-store-21" :port 7073}]
    (if-not (seq args)
      opts
      (case (first args)
        "--store-dir" (recur (nnext args) (assoc opts :store-dir (second args)))
        "--port"      (recur (nnext args) (assoc opts :port (Long/parseLong (second args))))
        "--bind-host" (recur (nnext args) (assoc opts :bind-host (second args)))
        "--health-port" (recur (nnext args) (assoc opts :health-port
                                                    (Long/parseLong (second args))))
        "--drawbridge-port" (recur (nnext args) (assoc opts :drawbridge-port
                                                        (Long/parseLong (second args))))
        (throw (ex-info (str "Unknown arg: " (first args)) {:args args}))))))

(defn- start-drawbridge!
  "Drawbridge + /eval on 127.0.0.1 (futon1b-drawbridge), for the serving JVM
   only: started from -main, never from start-server!, so tests and embedded
   nodes get no eval endpoint. Port from --drawbridge-port, else
   FUTON1B_DRAWBRIDGE_PORT, else 6769; 0 disables. A missing token is a
   startup failure, not a silent skip."
  [{:keys [drawbridge-port]}]
  (let [port (or drawbridge-port
                 (some-> (System/getenv "FUTON1B_DRAWBRIDGE_PORT") Long/parseLong)
                 6769)]
    (when (pos? port)
      (let [start! (requiring-resolve 'futon1b-drawbridge/start!)
            token ((requiring-resolve 'futon1b-drawbridge/read-token))]
        (start! {:port port :token token})))))

(defn -main [& args]
  (let [opts (parse-args args)]
    (start-server! opts)
    (start-drawbridge! opts))
  ;; block forever — the server owns this JVM.
  @(promise))
