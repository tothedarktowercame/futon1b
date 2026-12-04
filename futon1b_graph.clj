;; futon1b-graph — the A3/A4/A5 slices of E-futon1b-operational-switchover:
;; entities + relations (writes with the full gate stack), hyperedge reads,
;; census, and the type registry, per API-CONTRACT.md §4-§8.
;;
;; Deviations (deliberate, mirrored in API-CONTRACT/README):
;; - success envelopes carry :rescue instead of :tx-id/:path/id (no proof
;;   paths in v1);
;; - relation public :type = :relation/type (futon1a derives it from
;;   provenance :note; no live-path caller reads it);
;; - hyperedge :hx/type is NOT auto-registered as a type doc — matching
;;   futon1a's actual types-from-doc source (entity/relation/intent only),
;;   not the folklore;
;; - entities/latest guards its limit parse (futon1a 500s on a bad value).
(ns futon1b-graph
  (:require [clojure.string :as str]
            [futon1b-gates :as gates]
            [migration.transform :as xf]
            [migration.ingest :as ingest]
            [futon1b-xt :as fxt]
            [futon1b-hxindex :as hx]
            [futon1b-entindex :as ent]
            [futon1b-request-executor :as request-executor]
            [xtdb.api :as xt]))

;; ---------------------------------------------------------------------------
;; Shared write plumbing: transform + rescue ladder + verified read-back.
;; ---------------------------------------------------------------------------

(defonce !shape-log (xf/make-shape-log))

(defonce ^:private entity-write-stripes
  (vec (repeatedly 256 #(Object.))))

(def ^:dynamic *entity-write-locking?*
  "Rebindable only for the same-id ordering bad-case test. Production writes
  always hold the stripe from the XTDB mutation through the awaited hook."
  true)

(defn- entity-stripe [id]
  (Math/floorMod (hash (str id)) (count entity-write-stripes)))

(defn- with-entity-id-locks
  "Run F while holding every entity-id stripe in ascending numeric order.
  Ordering prevents batch deadlock; unrelated stripes remain concurrent.

  Lock order: stripes are taken BEFORE the node monitor
  (`with-memory-projection-mutation`), as retract-documents! does. Nothing
  may write an entity while holding the node monitor. Checked 2026-09-30:
  the node-locked sections in futon1b_server.clj write hyperedges,
  evidence and act receipts only."
  [ids f]
  (if-not *entity-write-locking?*
    (f)
    (let [locks (->> ids
                     (map entity-stripe)
                     distinct
                     sort
                     (mapv entity-write-stripes))]
      ((reduce (fn [inner lock]
                 #(locking lock (inner)))
               f
               (reverse locks))))))


(declare with-entity-mutation with-entity-docs-mutation)

(defn put-verified!
  "Transform, put through the rescue ladder, verify by read-back.
  Returns the rescue stage keyword (:ok/:rescued-1/:rescued-2) or throws
  the L0-shaped error (503) if the doc is absent after all stages.
  For :entities while the sidecar serves, the read-back tries the sidecar
  point read first (the index hook for this very write is awaited just
  above); a miss or a throwing sidecar falls back to the XTDB read-back
  (`fxt/present?`), which stays authoritative. The XTDB read-back is a
  whole-table scan at today's store size (measured 2026-11-14: 5–7 s for
  one id), which made every entity POST take seconds; the fallback keeps
  verification correct when the sidecar is closed, broken or stale. A
  closed sidecar gate skips the fast path entirely."
  [node table doc]
  (let [xdoc (xf/transform-doc doc !shape-log {:log-stringify? true})
        write! (fn []
                 (let [put! #(ingest/put-doc-with-rescue! node table xdoc !shape-log)
                       res (if (= :entities table)
                             (with-entity-docs-mutation [doc xdoc] put!)
                             (put!))
                       index! (fn []
                                (let [stored (if (= res :ok)
                                               xdoc
                                               (first (fxt/hydrate-by-ids
                                                       node :entities [(:xt/id xdoc)])))]
                                  (ent/await-hook! (ent/on-put! stored))))
                       sidecar-fast? (try
                                       (and (= :entities table) (ent/reads-usable?))
                                       (catch Throwable _ false))
                       ok? (if sidecar-fast?
                             ;; Fast path: the sidecar point read after
                             ;; this write's index hook. Never
                             ;; authoritative: a nil (or a throwing
                             ;; sidecar) falls back to the XTDB read-back,
                             ;; so verification does not depend on the
                             ;; sidecar — a failed hook must not fail the
                             ;; verified write.
                             (do (index!)
                                 (try
                                   (or (some? (ent/entity-by-id (:xt/id xdoc)))
                                       (fxt/present? node table (:xt/id xdoc)))
                                   (catch Throwable _
                                     (fxt/present? node table (:xt/id xdoc)))))
                             (when (fxt/present? node table (:xt/id xdoc))
                               (when (= :entities table) (index!))
                               true))]
                   (if ok?
                     (if (keyword? res) res :ok)
                     (throw (gates/layered-error
                             0 :postcommit-missing-entities
                             {:xt/id (:xt/id xdoc) :table table})))))]
    (if (= :entities table)
      (with-entity-id-locks [(:xt/id xdoc)] write!)
      (write!))))

;; ---------------------------------------------------------------------------
;; Type registry (A5) — futon1a.model.type-registry ported.
;; ---------------------------------------------------------------------------

(defn- type-id->xt-id [kind type-id]
  (str "type|" (name kind) "|" (if (keyword? type-id) (str type-id) (str type-id))))

(defn- infer-parent [type-id]
  (when (keyword? type-id)
    (when-let [ns' (namespace type-id)]
      (keyword ns'))))

(defn type-doc [{:keys [type-id kind parent aliases]}]
  {:xt/id (type-id->xt-id kind type-id)
   :type/id type-id
   :type/kind kind
   :type/parent (or parent (infer-parent type-id))
   :type/aliases (vec (distinct (filter keyword? (or aliases []))))})

(defn register-types!
  "Idempotent type registration for the types a write introduces (futon1a
  tx-ops-for-docs, minus the every-write re-put: we skip types already
  present so live writes don't accrete identical doc versions)."
  [node kind-type-pairs]
  (doseq [{:keys [kind type-id]} kind-type-pairs
          :when (keyword? type-id)
          td [(type-doc {:type-id type-id :kind kind})
              (when-let [p (infer-parent type-id)]
                (type-doc {:type-id p :kind kind}))]
          :when (and td (not (fxt/present? node :type-catalog (:xt/id td))))]
    (put-verified! node :type-catalog td)))

(defn list-types [node]
  (let [docs (filter :type/kind (fxt/safe-q node '(from :type-catalog [*])))]
    ;; NB unlike the other reads, /types keeps :xt/id (contract §8: pulled [*]).
    {:types (->> docs
                 (sort-by (fn [m] (str (name (:type/kind m)) "|" (str (:type/id m)))))
                 vec)}))

(defn- normalize-type [t]
  (cond (keyword? t) t
        (and (string? t) (str/starts-with? t ":")) (keyword (subs t 1))
        (string? t) (keyword t)
        :else nil))

(defn- elapsed-ms
  [started-ns]
  (/ (double (- (System/nanoTime) started-ns)) 1000000.0))

(defn types-mutate!
  "POST /types/parent and /types/merge (body-only penholder — contract §8).
  op = :parent | :merge."
  [node op payload]
  (gates/authorize! (some-> (:penholder payload) str str/trim not-empty))
  (let [type-id (normalize-type (:type/id payload))
        kind (normalize-type (:type/kind payload))]
    (when-not (and type-id kind)
      (throw (gates/layered-error 4 :missing-required
                                  {:required [:type/id :type/kind]})))
    (when (and (= op :merge) (not (sequential? (:type/aliases payload))))
      (throw (gates/layered-error 4 :invalid-type-aliases
                                  {:got (:type/aliases payload)})))
    (let [existing (fxt/q1 node (fxt/pq '[p-id]
                                        '(-> (from :type-catalog [*])
                                             (where (= xt/id p-id)))
                                        (type-id->xt-id kind type-id)))
          base (or existing (type-doc {:type-id type-id :kind kind}))
          doc (case op
                :parent (assoc base :type/parent (normalize-type (:type/parent payload)))
                :merge (assoc base :type/aliases
                              (vec (distinct (map normalize-type (:type/aliases payload))))))]
      {:ok true :rescue (put-verified! node :type-catalog doc)})))

;; ---------------------------------------------------------------------------
;; Entities (A3) — §5. Ensure-by-name minting + full gate stack.
;; ---------------------------------------------------------------------------

(defn- uuid-shaped? [s]
  (and (string? s)
       (re-matches #"[0-9a-fA-F]{8}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{12}" s)))

;; Alias scans (`entity/name`, `entity/external-id`) have no index, so they
;; are full scans of :entities. With `[*]` each one is ~13 s (every row's
;; nested `entity/props` is materialised — see fxt/hydrate-by-ids); on narrow
;; columns the same scan is well under a second. So: narrow scan → ids →
;; hydrate by `_id IN`. E-fetch-entity-miss-path (2026-08-23): a 404 from
;; fetch-entity paid two `[*]` scans, 27 s.

;; ---------------------------------------------------------------------------
;; Alias warrants (2026-09-26).
;;
;; Even narrow, the alias scan cost ~5.5 s under load on 2026-09-26, and the
;; futon3c memory cascade asked for pattern ids that have no entity, one after
;; another, re-asking the same ids on every receipt. Each miss held one of the
;; four query permits for the whole scan, so unrelated reads queued behind it.
;;
;; A scan result is kept as a warrant, after the Test Registry's: the answer
;; plus the basis it holds under. The basis is this process's boot id and a
;; generation counter that every :entities write bumps before and after its
;; transaction (`with-entity-mutation`); `start-server!` bumps it too, since
;; a warrant describes one node's store. A warrant is used only while its
;; basis is still the current one, checked when it is read, so a scan that
;; overlaps a write can be stored but never served: the post-bump has already
;; retired its basis. (The pre-bump is not needed for that; it keeps the
;; window in which an overlapping scan is stored at all short.)
;;
;; This is sound only because this process is the store's single writer: the
;; embedded node is held by futon1b-server, and every :entities put or delete
;; goes through put-verified! (which bumps for :entities itself),
;; write-entities-batch! or retract-documents!. A write made any other way (an
;; nREPL form calling xt/execute-tx directly) must call
;; `invalidate-alias-warrants!`.
;;
;; "Absent" means the narrow scan returned no rows. run-guarded maps
;; "table not found" and "not all variables in scope" to [] as well; on
;; :entities both mean no row has those columns, which is the same answer.
;;
;; Narrowed 2026-09-30 (claude-1, for Joe): a put or batch write retires only
;; the warrants for the names and external-ids of the docs it writes, through
;; a per-key generation in the basis. Every warrant a write could make false
;; is covered: an absence or positive warrant for a value the written doc now
;; carries is retired; a positive warrant for a value the doc no longer
;; carries lists an id whose hydrated doc fails the re-check below. With the
;; global bump on every write, all 2598 warrants issued before the 09-30
;; restart were retired before any reuse (:honoured 0, generation 196893),
;; because the file watcher writes entities constantly. Retractions still
;; retire everything (they do not read the deleted docs' names).
;;
;; An absence warrant is returned in the entity route's 404 body, so a caller
;; can tell "scanned, not there" from a failure. A scan that errors throws and
;; issues nothing. A positive warrant only names ids; the docs are hydrated
;; fresh and re-checked against V, and a failed re-check discards it.
;; ---------------------------------------------------------------------------

(def ^:private alias-boot-id (str (random-uuid)))

(defonce ^:private !entity-generation (atom 0))

(def ^:private max-warranted-subject-chars
  "Subjects are client-supplied path segments; longer ones are answered but
  not kept, so the cache is bounded in bytes as well as entries."
  1024)

(def ^:private max-alias-warrants
  "Warrants are small ({key ids basis}); the cascade's working set is a few
  hundred pattern ids. Oldest are evicted past this."
  8192)

(defonce ^:private !alias-warrants (atom {:entries {} :insertion-order []}))

(defonce ^:private !alias-warrant-stats
  (atom {:issued 0 :honoured 0 :rechecked-out 0 :superseded 0}))

(defonce ^:private !alias-key-generation (atom {}))

(def ^:private max-alias-key-generations
  "Distinct written names tracked; past this, everything is retired and the
  map starts again (sound: the global generation moves too)."
  100000)

(defn- current-alias-basis
  ([] {:boot alias-boot-id :entity-generation @!entity-generation})
  ([k] (assoc (current-alias-basis)
              :key-generation (get @!alias-key-generation k 0))))

(defn invalidate-alias-warrants!
  "Retire every alias warrant: bump the generation and drop the entries."
  []
  (swap! !entity-generation inc)
  (reset! !alias-key-generation {})
  (reset! !alias-warrants {:entries {} :insertion-order []})
  nil)

(defn with-entity-mutation
  "Run F, a write to :entities, retiring alias warrants before and after."
  [f]
  (invalidate-alias-warrants!)
  (try (f) (finally (invalidate-alias-warrants!))))

(defn- alias-keys-of
  "The warrant keys a doc's alias values could answer: its name for both
  scans, its external-id for the external scan."
  [docs]
  (distinct
   (for [d docs
         [v ks] [[(:entity/name d) [false true]] [(:entity/external-id d) [true]]]
         :when (some? v)
         e? ks]
     [v e?])))

(defn- retire-alias-keys! [ks]
  (if (> (count @!alias-key-generation) max-alias-key-generations)
    (invalidate-alias-warrants!)
    (do (swap! !alias-key-generation
               (fn [m] (reduce #(update %1 %2 (fnil inc 0)) m ks)))
        (swap! !alias-warrants update :entries #(apply dissoc % ks))))
  nil)

(defn with-entity-docs-mutation
  "Run F, a put of DOCS to :entities, retiring before and after only the
  warrants for the alias values those docs carry."
  [docs f]
  (let [ks (vec (alias-keys-of docs))]
    (retire-alias-keys! ks)
    (try (f) (finally (retire-alias-keys! ks)))))

(defn alias-warrant-snapshot
  "Warrant count, current basis and counters for /health."
  []
  (merge {:basis (current-alias-basis)
          :entries (count (:entries @!alias-warrants))}
         @!alias-warrant-stats))

(defn- current-warrant [k]
  (let [w (get-in @!alias-warrants [:entries k])]
    (when (and w (= (:warrant/basis w) (current-alias-basis k)))
      w)))

(defn- store-warrant! [k w]
  (swap! !alias-warrants
         (fn [{:keys [entries insertion-order]}]
           (let [order (cond-> insertion-order
                         (not (contains? entries k)) (conj k))
                 overflow (max 0 (- (count order) max-alias-warrants))]
             {:entries (apply dissoc (assoc entries k w) (take overflow order))
              :insertion-order (vec (drop overflow order))}))))

(defn- scan-alias-ids
  "Ordered distinct ids whose `entity/name` or (when EXTERNAL?)
  `entity/external-id` equals V. Name matches sort before external-id
  matches; ties by id."
  [node v external?]
  (if (ent/reads-usable?)
    (ent/alias-ids v external?)
    (let [rows (if external?
               (fxt/safe-q node (fxt/pq '[p-v]
                                        '(-> (from :entities [xt/id entity/name entity/external-id])
                                             (where (or (= entity/name p-v)
                                                        (= entity/external-id p-v))))
                                        v))
               (fxt/safe-q node (fxt/pq '[p-v]
                                        '(-> (from :entities [xt/id entity/name])
                                             (where (= entity/name p-v)))
                                        v)))]
      (->> rows
           (sort-by (fn [r] [(if (= v (:entity/name r)) 0 1)
                             (str (:xt/id r))]))
           (map :xt/id)
           distinct
           vec))))

(defn- alias-match? [v external? doc]
  (or (= v (:entity/name doc))
      (and external? (= v (:entity/external-id doc)))))

(defn entities-by-alias-warranted
  "Full docs whose `entity/name` or (when EXTERNAL?) `entity/external-id`
  equals V, as {:docs [...] :warrant {...}}. The docs are always read from
  the store; the warrant says which scan named them and under what basis."
  [node v external?]
  (let [k [v (boolean external?)]
        hydrate #(if (seq %)
                   (if (ent/reads-usable?)
                     ;; Point reads on the sidecar primary key. The XTDB
                     ;; hydrate below is a per-id equality scan over the
                     ;; whole table (seconds at 62k rows, measured live
                     ;; 2026-11-14: 4.7 s for one id vs 2 ms here), so it
                     ;; runs only when the sidecar gate is closed.
                     (ent/docs-by-ids %)
                     (fxt/hydrate-by-ids node :entities % fxt/safe-q))
                   [])
        reused (current-warrant k)
        docs (when reused (hydrate (:warrant/ids reused)))]
    (if (and reused
             (= (count docs) (count (:warrant/ids reused)))
             (every? #(alias-match? v external? %) docs))
      (do (swap! !alias-warrant-stats update :honoured inc)
          {:docs docs :warrant (assoc reused :warrant/reused? true)})
      (let [_ (when reused (swap! !alias-warrant-stats update :rechecked-out inc))
            basis (current-alias-basis k)
            ids (scan-alias-ids node v external?)
            docs (filterv #(alias-match? v external? %) (hydrate ids))
            w {:warrant/claim (if (seq docs) :resolved :absent)
               :warrant/subject v
               :warrant/fields (if external?
                                 [:entity/name :entity/external-id]
                                 [:entity/name])
               :warrant/ids (mapv :xt/id docs)
               :warrant/basis basis
               :warrant/issued-at (str (java.time.Instant/now))}]
        (if (and (= basis (current-alias-basis k))
                 (<= (count (str v)) max-warranted-subject-chars))
          (do (store-warrant! k w)
              (swap! !alias-warrant-stats update :issued inc))
          (swap! !alias-warrant-stats update :superseded inc))
        {:docs docs :warrant (assoc w :warrant/reused? false)}))))

(defn- entities-by-alias [node v external?]
  (:docs (entities-by-alias-warranted node v external?)))

(defn- entities-by-name [node name']
  (entities-by-alias node name' false))

(defn fetch-entity-warranted
  "futon1a f1g/fetch-entity: :xt/id → :entity/name → :entity/external-id,
  deterministic smallest-id pick on duplicates. UUID-shaped ids are minted
  ids, never names/external-ids, so the alias scan is skipped for them.
  Returns {:doc d} or, when the alias scan ran, {:doc d-or-nil :warrant w}."
  [node id]
  (if-let [doc (if (ent/reads-usable?)
                 (ent/entity-by-id id)
                 (fxt/q1 node (fxt/pq '[p-id]
                                      '(-> (from :entities [*])
                                           (where (= xt/id p-id)))
                                      id)))]
    {:doc doc}
    (if (uuid-shaped? id)
      {:doc nil}
      (let [{:keys [docs warrant]} (entities-by-alias-warranted node id true)]
        {:doc (first docs) :warrant warrant}))))

(defn fetch-entity [node id]
  (:doc (fetch-entity-warranted node id)))

(defn public-entity
  "futon1a normalize-entity: the compat public shape."
  [doc]
  (cond-> {:id (or (:entity/id doc) (:xt/id doc))
           :name (:entity/name doc)
           :type (:entity/type doc)
           :external-id (:entity/external-id doc)
           :source (:entity/source doc)}
    (:entity/props doc) (assoc :props (:entity/props doc))
    (:media/sha256 doc) (assoc :media/sha256 (:media/sha256 doc))))

(def ^:private retractable-tables
  "Tables that POST /api/alpha/documents/retract will delete from.

  `:relations` added 2026-08-13. It was an oversight, not a policy: the
  deletion body is already table-generic (`[:delete-docs table id]`), the
  post-commit read-back check is generic, and the `:hyperedges`-only follow-up
  work (query-cache invalidation, memory-projection refresh) is guarded by an
  explicit table test, so relations skip it harmlessly.

  Why it mattered: since the watcher began writing patterns as entities, one
  pattern is 15 documents — 1 pattern entity, 7 clause entities, and 7
  `:pattern/has-*` relations. Without `:relations` here, deleting or re-filing
  a pattern could remove 8 of the 15 and strand 7 relations pointing at
  documents that no longer exist. codex-3 correctly refused to implement that
  partial cleanup. See zone.hyperreal.enterprises/2026-08-13-relations-retraction.html

  Cascade (the store inferring which relations belong to a retracted entity)
  was considered and deferred: it would put pattern semantics in the substrate,
  where the caller already knows them. Callers name every document they want
  removed and get atomicity plus read-back verification for free."
  #{:entities :hyperedges :relations})

(declare invalidate-hyperedge-query-cache!
         refresh-memory-projection-component!)

(defn with-memory-projection-mutation
  "Serialize a store mutation and its projection refresh for one node."
  [node f]
  (locking node (f)))

(defn retract-documents!
  "Atomically retract entity/hyperedge documents after validating the whole
  request. Deletes are idempotent; every requested id is read back after the
  transaction so XTDB's silent-drop failure mode cannot report success."
  [node payload]
  (let [requested (:documents payload)]
    (when-not (and (sequential? requested) (seq requested) (every? map? requested))
      (throw (gates/layered-error 4 :invalid-document-retraction
                                  {:expected :non-empty-seq-of-maps})))
    (let [documents
          (->> requested
               (mapv (fn [{:keys [table id]}]
                       (let [table (cond
                                     (keyword? table) table
                                     (string? table) (keyword table)
                                     :else nil)]
                         (when-not (and (contains? retractable-tables table)
                                        (string? id) (not (str/blank? id)))
                           (throw (gates/layered-error
                                   4 :invalid-document-retraction
                                   {:allowed-tables retractable-tables
                                    :document {:table table :id id}})))
                         ;; M-jvm-arxana D7-DR4: arxana-owned documents are
                         ;; immutable through generic routes; no retraction.
                         (when (gates/arxana-id? id)
                           (gates/reject-reserved-arxana!
                            {:site :documents-retract :table table :id id}))
                         {:table table :id id})))
               distinct
               vec)
          ;; Resolve each retracted hyperedge's type BEFORE the delete, so only
          ;; that type's cached windows are dropped. Unresolved is not the same
          ;; as "no types": `safe-q` swallows a tolerated error and returns
          ;; EMPTY (see the hydration comment below), and a doc that is already
          ;; gone also reads empty. Either way we would skip invalidation and
          ;; keep serving a cached window that still contains the deleted edge
          ;; -- stale data, which is strictly worse than the slowness this
          ;; scoping exists to fix. So track resolution failure explicitly and
          ;; fall back to the full flush: the cost of being wrong here is one
          ;; slow rebuild, the cost of being wrong the other way is a lie.
          retracted-hyperedge-types
          (reduce (fn [acc {:keys [table id]}]
                    (if-not (= :hyperedges table)
                      acc
                      (if-let [t (:hx/type
                                  (first
                                   (fxt/safe-q
                                    node
                                    (fxt/pq '[p-id]
                                            '(-> (from :hyperedges [hx/type])
                                                 (where (= xt/id p-id)))
                                            id))))]
                        (update acc :types conj t)
                        (assoc acc :unresolved? true))))
                  {:types #{} :unresolved? false}
                  documents)
          entity-ids (keep #(when (= :entities (:table %)) (:id %)) documents)]
      (with-entity-id-locks
        entity-ids
        (fn []
          (with-memory-projection-mutation
            node
            (fn []
             (let [delete! #(xt/execute-tx node
                                           (mapv (fn [{:keys [table id]}]
                                                   [:delete-docs table id])
                                                 documents))]
               (if (seq entity-ids)
                 (with-entity-mutation delete!)
                 (delete!)))
             (let [remaining (filterv (fn [{:keys [table id]}]
                                        (fxt/present? node table id))
                                      documents)]
               (when (seq remaining)
                 (throw (gates/layered-error 0 :postcommit-retraction-failed
                                             {:remaining remaining}))))
             (if (:unresolved? retracted-hyperedge-types)
               (invalidate-hyperedge-query-cache!)
               (doseq [t (:types retracted-hyperedge-types)]
                 (invalidate-hyperedge-query-cache! t)))
             (doseq [{:keys [table id]} documents
                     :when (= :hyperedges table)]
               (hx/on-delete! id)
               (refresh-memory-projection-component! node id))
             (doseq [id entity-ids]
               (ent/await-hook! (ent/on-delete! id)))
              {:ok true :count (count documents) :documents documents})))))))

(defn entity-by-external
  "GET /api/alpha/entity?source=…&external-id=… (contract §5): both params
  required (L4 400); multiple matches → L1 409 :external-id-ambiguous."
  [node {:keys [source external-id]}]
  (when (or (str/blank? (str source)) (str/blank? (str external-id)))
    (throw (gates/layered-error 4 :missing-required
                                {:required [:source :external-id]})))
  (let [matches (fxt/safe-q node (fxt/pq '[p-source p-external-id]
                                         '(-> (from :entities [*])
                                              (where (= entity/source p-source)
                                                     (= entity/external-id p-external-id)))
                                         source external-id))]
    (cond
      (empty? matches)
      [404 {:error {:reason :not-found
                    :identity {:source source :external-id external-id}}}]
      (> (count matches) 1)
      (throw (gates/layered-error 1 :external-id-ambiguous
                                  {:candidates (mapv :entity/id matches)}))
      :else [200 {:entity (first matches)}])))

(defn- ensure-entity-id
  "Ensure semantics (futon1_write.clj:34-60): requested :id → existing by
  :entity/name (prefer matching type, then smallest id) → fresh UUID."
  [node {:keys [id name' type]} batch-candidates]
  (or id
      (let [candidates (concat (entities-by-name node name')
                               (filter #(= name' (:entity/name %)) batch-candidates))
            preferred (or (seq (filter #(= type (:entity/type %)) candidates))
                          (seq candidates))]
        (some->> preferred (sort-by #(str (:entity/id %))) first :entity/id))
      (str (random-uuid))))

(defn- build-entity
  "Validate and build one entity without writing it."
  ([node payload] (build-entity node payload []))
  ([node payload batch-candidates]
   (let [name' (:name payload)
         type (normalize-type (:type payload))]
     (when (or (str/blank? (str name')) (nil? type))
       (throw (gates/layered-error 4 :missing-required
                                   {:required [:name :type]
                                    :got (select-keys payload [:name :type])})))
     ;; M-jvm-arxana D7-DR4: arxana/* is reserved; only the authenticated
     ;; conditional command route may create or mutate it.
     (gates/gate-reserved-namespace! {:site :entity-write}
                                     {:type type :props (:props payload)})
     (let [id (ensure-entity-id node {:id (:id payload) :name' name' :type type}
                                batch-candidates)
           doc (cond-> {:xt/id id :entity/id id :entity/name name' :entity/type type}
                 (:external-id payload) (assoc :entity/external-id (:external-id payload))
                 (:source payload) (assoc :entity/source (:source payload))
                 (map? (:props payload)) (assoc :entity/props (:props payload)))
           gate-res (gates/gate-entity-id! doc)]
       {:doc doc
        :type type
        :queued? (:queued? gate-res)
        :public (public-entity doc)}))))

(defn write-entity!
  "POST /api/alpha/entity — the route where every gate fires (contract §5)."
  [node payload]
  (let [{:keys [doc type queued? public]} (build-entity node payload)
        rescue (put-verified! node :entities doc)]
      (register-types! node [{:kind :entity :type-id type}])
      (cond-> {:profile "default"
               :entity public
               :rescue rescue}
        queued? (assoc :queued? true))))

(defn write-entities-batch!
  "POST /api/alpha/entities/batch (contract §5 batch variant).
  {:entities [<per-item shape of write-entity!> ...]}. Every item is built and
  gate-validated before the first entity write, so an invalid item makes the
  batch all-or-nothing. The entity docs commit in one execute-tx. XTDB 2 batch
  puts can drop rows silently, so every doc is read back; each absent doc runs
  through the per-doc rescue ladder and an unrescuable absence throws the L0
  error. Type registration runs after verified entity persistence, once for
  every distinct entity type, and may use its own verified transactions.
  Envelope carries :rescue instead of :tx-id/:path-id. A transport/commit or
  post-commit rescue failure is not an atomic rollback guarantee: callers must
  treat an error after validation as indeterminate and read back by entity id."
  [node payload]
  (when-not (contains? payload :entities)
    (throw (gates/layered-error 4 :missing-required {:required [:entities]})))
  (let [entities (:entities payload)]
    (when-not (and (sequential? entities) (seq entities) (every? map? entities))
      (throw (gates/layered-error 4 :invalid-entities-batch
                                  {:expected :non-empty-seq-of-maps
                                   :got (if (sequential? entities)
                                          (mapv (comp str type) entities)
                                          (str (type entities)))})))
    (let [built (reduce (fn [acc entity]
                          (conj acc (build-entity node entity (mapv :doc acc))))
                        [] entities)
          docs (mapv #(xf/transform-doc (:doc %) !shape-log {:log-stringify? true})
                     built)
          rescue
          (with-entity-id-locks
            (map :xt/id docs)
            (fn []
              (let [rescue
                    (with-entity-docs-mutation
                     docs
                     (fn []
                       (try (xt/execute-tx
                             node (mapv (fn [d] [:put-docs :entities d]) docs))
                            (catch Exception _ nil))
                       (let [present (fxt/present-ids node :entities (map :xt/id docs))]
                        (into {}
                             (keep (fn [d]
                                     (when-not (contains? present (:xt/id d))
                                       (let [res (ingest/put-doc-with-rescue!
                                                  node :entities d !shape-log)]
                                         (if (fxt/present? node :entities (:xt/id d))
                                           [(:xt/id d) (if (keyword? res) res :ok)]
                                           (throw (gates/layered-error
                                                   0 :postcommit-missing-entities
                                                   {:xt/id (:xt/id d)
                                                    :table :entities})))))))
                             docs))))
                    rescued-ids (set (keys rescue))
                    rescued-docs (into {}
                                       (map (juxt :xt/id identity))
                                       (fxt/hydrate-by-ids node :entities rescued-ids))]
                (doseq [doc docs]
                  (ent/await-hook!
                   (ent/on-put! (get rescued-docs (:xt/id doc) doc))))
                rescue)))]
      (register-types! node (mapv (fn [t] {:kind :entity :type-id t})
                                  (distinct (map :type built))))
      (cond-> {:profile "default"
               :count (count built)
               :entities (mapv :public built)}
        (some :queued? built) (assoc :queued? true)
        (seq rescue) (assoc :rescue rescue)))))

(defn entities-latest
  "GET /api/alpha/entities/latest — generic branch + the pattern/library
  sigil annotation (contract §5).

  Until 2026-08-23 the sigil join was a MEMBERSHIP filter: a pattern without
  a `:pattern/has-sigil` relation was not returned at all. After the 08-14
  re-ingest rewrote pattern ids to slugs the UUID-keyed relations matched
  nothing and Zone served `{:entities []}` with HTTP 200 — 1,372 rows present,
  0 returned, no error a consumer could see. Sigil presence is now an
  ATTRIBUTE (`:sigiled? true`) and the envelope carries `:sigil-join` so an
  empty library and a broken join are distinguishable. When the entity-index
  gate holds, entity bodies come from ent_node; the pattern/library relation
  query remains on XTDB."
  ([node opts]
   (entities-latest node opts fxt/safe-q))
  ([node {:keys [type limit]} query-fn]
   (let [t (normalize-type type)
         n (long (max 1 (or limit 1)))
         indexed? (ent/reads-usable?)
         ;; ids first, hydrate by `_id IN` (see fxt/hydrate-by-ids): the
         ;; whole-type `[*]` pull was ~12 s for 1,351 pattern/library rows.
         all (if indexed?
               (ent/type-page {:type t})
               (fxt/hydrate-by-ids
                node :entities
                (mapv :xt/id
                      (query-fn node (fxt/pq '[p-type]
                                             '(-> (from :entities [xt/id entity/type])
                                                  (where (= entity/type p-type)))
                                             t)))
                query-fn))
         library? (= t :pattern/library)
         sigil-src-ids (when library?
                         (->> (query-fn node '(-> (from :relations [relation/type relation/src])
                                                  (where (= relation/type :pattern/has-sigil))))
                              (map :relation/src) set))
         sigiled? (fn [d] (contains? sigil-src-ids (:entity/id d)))
         matched (when library? (count (filter sigiled? all)))
         docs (->> all
                   (group-by :entity/name)
                   (map (fn [[_ ds]] (first (sort-by #(str (:entity/id %)) ds))))
                   (sort-by #(str (:entity/name %)))
                   (take n)
                   (mapv (fn [d] (cond-> (public-entity d)
                                   library? (assoc :sigiled? (sigiled? d))))))]
     (when (and library? (seq all) (zero? matched))
       (println (format "[futon1b-sigil-join] BROKEN: %d pattern/library rows, %d has-sigil relation srcs, 0 matched"
                        (count all) (count sigil-src-ids))))
     (cond-> {:profile "default"
              :type (if t (subs (str t) 1) (str type))
              :entities docs}
       indexed? (assoc :ent-index {:checkpoint (ent/checkpoint)})
       library? (assoc :sigil-join {:patterns (count all)
                                    :relation-srcs (count sigil-src-ids)
                                    :matched matched})))))

(defn entities-query-refusal
  "The one admissibility rule for an entities read, or nil. Called twice on
  purpose: by the route BEFORE it takes an expensive-read permit (a 400 must
  not count as an admitted-then-errored read in the holder stats) and by
  `entities-query` itself, so an in-process caller cannot construct the same
  combination the route refuses.

  `after` resumes the stable xt/id ordering; :ordered? false drops that
  ordering, so the page is an arbitrary slice of the type and the id a caller
  would resume from means nothing (measured: three unordered windows returned
  the same rows, and that set was not the first N by id --
  TN-entities-speedups-2026-09-26.md §2). Paging an unordered read both skips
  and repeats rows, so the combination is refused rather than served."
  [{:keys [after ordered?] :or {ordered? true}}]
  (when (and after (not ordered?))
    (gates/layered-error
     4 :unordered-page-has-no-cursor
     {:after after
      :hint "drop `after`, or ask for the ordered page (omit `ordered=false`)"})))

(defn- entities-query-indexed
  [{:keys [type limit after include-total?]
    :or {include-total? true}}]
  (let [t (normalize-type type)
        limited? (and (int? limit) (pos? limit))
        docs (ent/type-page {:type t :after after :limit limit})
        next-cursor (when (and limited? (= limit (count docs)))
                      (some-> docs peek :xt/id str))]
    (cond-> {:entities (mapv #(dissoc % :xt/id) docs)
             :count (if include-total?
                      (ent/type-count t)
                      {:absent :not-requested})
             :ent-index {:checkpoint (ent/checkpoint)}}
      next-cursor (assoc :next-cursor next-cursor))))

(defn entities-query
  "Backend-neutral typed entity read. Returns raw entity documents so callers
  can inspect domain fields written before the HTTP cutover as well as the
  equivalent fields carried in :entity/props by post-cutover writes. :count is
  the true type total; :next-cursor resumes the stable xt/id ordering.

  :include-total? defaults to true. When false the count statement is not
  issued at all and :count is the typed absence {:absent :not-requested} --
  never nil and never 0, so a caller cannot read \"not asked for\" as \"none\".
  The count is a second full scan of the type (~5.2 s for 331 mission rows,
  TN-entities-speedups-2026-09-26.md), and no caller outside this repo's own
  tests reads it.

  :ordered? defaults to true. On the XTDB fallback, false drops `order-by` and
  the response carries no :next-cursor. The entity index is ordered by
  (type,id) at no extra cost, so its false case may return that stable order
  and a cursor. An unordered read with `after` remains refused: see
  `entities-query-refusal`. When reads-usable? holds, bodies and optional total
  come from ent_node and the response carries :ent-index with its checkpoint."
  ([node opts]
   (entities-query node opts fxt/safe-q))
  ([node {:keys [type limit after include-total? ordered?]
          :or {include-total? true ordered? true}
          :as opts} query-fn]
   (when-let [refusal (entities-query-refusal opts)]
     (throw refusal))
   (if (ent/reads-usable?)
     (entities-query-indexed opts)
     (let [t (normalize-type type)
         limited? (and (int? limit) (pos? limit))
         ;; Values ride as parameters (see fxt/pq); the form varies only by
         ;; which clauses are present, so the compiled plan is reused.
         params (cond-> '[p-type]
                  after (conj 'p-after)
                  limited? (conj 'p-limit))
         args (cond-> [t]
                after (conj after)
                limited? (conj limit))
         clauses (cond-> ['(= entity/type p-type)]
                   after (conj '(> xt/id p-after)))
         query-tail (cond-> [(cons 'where clauses)]
                      ordered? (conj '(order-by {:val xt/id :dir :asc}))
                      limited? (conj '(limit p-limit)))
         ;; Ordered id window on narrow columns, then hydrate by `_id IN` —
         ;; `[*]` under a type predicate is ~13 s here (see fxt/hydrate-by-ids).
         window-ids (mapv :xt/id
                          (query-fn node
                                    (apply fxt/pq params
                                           (cons '-> (cons '(from :entities [xt/id entity/type]) query-tail))
                                           args)))
         docs (fxt/hydrate-by-ids node :entities window-ids query-fn)
         total (when include-total?
                 (count (query-fn node
                                  (fxt/pq '[p-type]
                                          '(-> (from :entities [xt/id entity/type])
                                               (where (= entity/type p-type)))
                                          t))))
         window (vec docs)
         ;; The cursor advances over the SERVER window (ids), not the hydrated
         ;; docs, so a dropped row cannot end a walk early.
         ;; Only an ordered window has a resumption point (§2 of the note):
         ;; the last id of an arbitrary slice says nothing about what remains.
         next-cursor (when (and ordered? (int? limit) (pos? limit)
                                (= limit (count window-ids)))
                       (peek window-ids))]
     (cond-> {:entities (mapv #(dissoc % :xt/id) window)
              :count (if include-total? total {:absent :not-requested})}
       next-cursor (assoc :next-cursor next-cursor))))))

;; ---------------------------------------------------------------------------
;; Relations (A3) — §6. Stable rel| ids, both key spellings.
;; ---------------------------------------------------------------------------


(defn- resolve-rel-endpoint
  "src/dst: entity name | :entity/id | raw UUID string | map with
  :id/:entity/id/:name (futon1_write.clj:110-122). Unresolvable → the
  contract's raw-500 wart."
  [node x]
  (or (cond
        (map? x) (or (some->> (or (:id x) (:entity/id x)) (str))
                     (some->> (:name x) (resolve-rel-endpoint node)))
        (string? x)
        (or (when (fxt/present? node :entities x) x)
            (some->> (entities-by-name node x)
                     (sort-by #(str (:entity/id %))) first :entity/id)
            (when (uuid-shaped? x) x))
        :else nil)
      (throw (ex-info "relation requires resolvable src/dst and type" {:got x}))))

(defn- stable-relation-id [src-id type-kw dst-id prov]
  (str "rel|" src-id "|" (if (keyword? type-kw) (subs (str type-kw) 1) (str type-kw))
       "|" dst-id "|" (str (or (:note prov) "")) "|" (str (or (:order prov) ""))))

(defn write-relation!
  "POST /api/alpha/relation (contract §6)."
  [node payload]
  (let [type (normalize-type (:type payload))
        src (:src payload)
        dst (:dst payload)]
    (when (or (nil? type) (nil? src) (nil? dst))
      (throw (gates/layered-error 4 :missing-required
                                  {:required [:type :src :dst]})))
    ;; M-jvm-arxana D7-DR4: reserved namespace refusal on generic routes.
    (gates/gate-reserved-namespace! {:site :relation-write} {:type type})
    (let [prov (or (:provenance payload)
                   (when (map? (:props payload))
                     {:note (:label (:props payload)) :props (:props payload)}))
          src-id (resolve-rel-endpoint node src)
          dst-id (resolve-rel-endpoint node dst)
          rel-id (or (:id payload) (stable-relation-id src-id type dst-id prov))
          doc (cond-> {:xt/id rel-id :relation/id rel-id :relation/type type
                       :relation/src src-id :relation/dst dst-id
                       :relation/from src-id :relation/to dst-id}
                prov (assoc :relation/provenance prov))
          rescue (put-verified! node :relations doc)]
      (register-types! node [{:kind :relation :type-id type}])
      {:profile "default"
       :relation {:id rel-id :type type :relation/type type
                  :src-id src-id :dst-id dst-id :provenance prov}
       :rescue rescue})))

(defn write-relations-batch!
  "POST /api/alpha/relations/batch (contract §6 batch variant).
  {:relations [<per-item shape of write-relation!> ...]}. All validation and
  endpoint resolution run before the first write, and §6 batch semantics
  require every resolved endpoint to already exist in :entities (L2
  :missing-endpoint) — stricter than the single route's uuid pass-through.
  The whole batch commits in one execute-tx; XTDB 2 batch puts can drop rows
  silently (E-futon1a-to-futon1b 2026-07-10), so every doc is read back and
  an absent one escalates through the per-doc rescue ladder, throwing the
  L0 error if still absent. Envelope carries :rescue instead of
  :tx-id/:path/id, per this port's deviations."
  [node payload]
  (when-not (contains? payload :relations)
    (throw (gates/layered-error 4 :missing-required {:required [:relations]})))
  (let [rels (:relations payload)]
    (when-not (and (sequential? rels) (seq rels) (every? map? rels))
      (throw (gates/layered-error 4 :invalid-relations-batch
                                  {:expected :non-empty-seq-of-maps
                                   :got (if (sequential? rels)
                                          (mapv (comp str type) rels)
                                          (str (type rels)))})))
    (let [built
          (mapv
           (fn [r]
             (when (or (nil? (:type r)) (nil? (:src r)) (nil? (:dst r)))
               (throw (gates/layered-error 4 :missing-required
                                           {:required [:type :src :dst]
                                            :got (select-keys r [:type :src :dst])})))
             ;; M-jvm-arxana D7-DR4: reserved namespace refusal (batch too).
             (gates/gate-reserved-namespace! {:site :relations-batch-write}
                                             {:type (:type r)})
             (let [type (normalize-type (:type r))
                   prov (or (:provenance r)
                            (when (map? (:props r))
                              {:note (:label (:props r)) :props (:props r)}))
                   src-id (resolve-rel-endpoint node (:src r))
                   dst-id (resolve-rel-endpoint node (:dst r))
                   rel-id (or (:id r) (stable-relation-id src-id type dst-id prov))]
               {:doc (cond-> {:xt/id rel-id :relation/id rel-id :relation/type type
                              :relation/src src-id :relation/dst dst-id
                              :relation/from src-id :relation/to dst-id}
                       prov (assoc :relation/provenance prov))
                :public {:id rel-id :type type :relation/type type
                         :src-id src-id :dst-id dst-id :provenance prov}}))
           rels)
          missing (->> built
                       (mapcat (fn [{:keys [doc]}]
                                 [(:relation/from doc) (:relation/to doc)]))
                       distinct
                       (remove #(fxt/present? node :entities %))
                       vec)]
      (when (seq missing)
        (throw (gates/layered-error 2 :missing-endpoint {:missing missing})))
      (let [docs (mapv #(xf/transform-doc (:doc %) !shape-log {:log-stringify? true})
                       built)]
        (try (xt/execute-tx node (mapv (fn [d] [:put-docs :relations d]) docs))
             (catch Exception _ nil))
        (let [rescue
              (into {}
                    (keep (fn [d]
                            (when-not (fxt/present? node :relations (:xt/id d))
                              (let [res (ingest/put-doc-with-rescue!
                                         node :relations d !shape-log)]
                                (if (fxt/present? node :relations (:xt/id d))
                                  [(:xt/id d) (if (keyword? res) res :ok)]
                                  (throw (gates/layered-error
                                          0 :postcommit-missing-entities
                                          {:xt/id (:xt/id d) :table :relations})))))))
                    docs)]
          (register-types! node (mapv (fn [t] {:kind :relation :type-id t})
                                      (distinct (map (comp :relation/type :doc) built))))
          (cond-> {:profile "default"
                   :count (count built)
                   :relations (mapv :public built)}
            (seq rescue) (assoc :rescue rescue)))))))

(defn relations-query
  "Typed relation read used by substrate consumers. Filters are conjunctive;
  the response preserves both legacy from/to and src/dst spellings."
  [node {:keys [type types from to limit hydrate?]}]
  (let [types (or (seq types) (when type [type]))
        query-for (fn [relation-type]
                    (let [specs (cond-> []
                                  relation-type
                                  (conj ['p-type '(= relation/type p-type)
                                         (normalize-type relation-type)])
                                  from (conj ['p-from '(= relation/from p-from) from])
                                  to (conj ['p-to '(= relation/to p-to) to]))
                          clauses (mapv second specs)
                          form (cond-> (list '-> '(from :relations [xt/id relation/id relation/type
                                                                  relation/from relation/to
                                                                  relation/src relation/dst
                                                                  relation/provenance]))
                                 (seq clauses) (concat [(cons 'where clauses)]))]
                      (apply fxt/pq (mapv first specs) form (mapv #(nth % 2) specs))))
        docs (if (seq types)
               (mapcat #(fxt/safe-q node (query-for %)) types)
               (fxt/safe-q node (query-for nil)))
        docs (sort-by #(str (or (:relation/id %) (:xt/id %))) docs)
        docs (if (and (int? limit) (pos? limit)) (take limit docs) docs)
        result {:relations (mapv #(dissoc % :xt/id) docs)
                :count (count docs)}]
    (if-not hydrate?
      result
      (let [ids (into #{} (mapcat #(keep % [:relation/from :relation/to])) docs)
            entities (->> (fxt/safe-q node '(from :entities [*]))
                          (filter #(contains? ids (or (:entity/id %) (:xt/id %))))
                          (mapv #(dissoc % :xt/id)))]
        (assoc result :entities entities)))))

(defn- entity-ids-of-type
  [node type]
  (into #{} (map :xt/id)
        (fxt/safe-q node
                    (fxt/pq '[p-type]
                            '(-> (from :entities [xt/id entity/type])
                                 (where (= entity/type p-type)))
                            (normalize-type type)))))

(defn- entity-type-inhabited?
  [node type]
  (boolean
   (seq (fxt/safe-q node
                    (fxt/pq '[p-type]
                            '(-> (from :entities [xt/id entity/type])
                                 (where (= entity/type p-type))
                                 (limit 1))
                            (normalize-type type))))))

(defn- hyperedge-type-inhabited?
  [node type endpoint-types]
  (let [docs (fxt/safe-q node
                         (fxt/pq '[p-type]
                                 '(-> (from :hyperedges [xt/id hx/type hx/endpoints])
                                      (where (= hx/type p-type)))
                                 (normalize-type type)))
        required (mapv #(entity-ids-of-type node %) endpoint-types)]
    (boolean
     (some (fn [doc]
             (let [endpoints (set (:hx/endpoints doc))]
               (every? #(some endpoints %) required)))
           docs))))

(defn inhabitation
  "Evaluate semantic graph bindings without exposing an XTDB query language.
  Results retain input order and contain only authoritative existence claims."
  [node bindings]
  (mapv (fn [{:keys [kind type endpoint-types] :as binding}]
          (assoc binding :inhabited?
                 (case kind
                   :entity (entity-type-inhabited? node type)
                   :hyperedge (hyperedge-type-inhabited? node type endpoint-types)
                   false)))
        bindings))

;; ---------------------------------------------------------------------------
;; Hyperedge reads (A4) — §4.
;; ---------------------------------------------------------------------------

(declare hyperedge-from temporal-pq)

(defn hyperedge-by-id
  "GET /api/alpha/hyperedge/{id} (id = URL-decoded URI tail)."
  ([node id] (hyperedge-by-id node id {}))
  ([node id temporal]
   (when-let [doc (fxt/q1 node (temporal-pq
                                temporal
                                (fxt/pq '[p-id]
                                        (list '->
                                              (hyperedge-from '[*] temporal)
                                              '(where (= xt/id p-id)))
                                        id)))]
     (when (:hx/id doc) (dissoc doc :xt/id)))))

(def ^:private hyperedge-window-cols
  '[xt/id hx/type prop/timestamp prop/repo prop/source-file])

(def ^:private hyperedge-window-field-sources
  {"hx/id" :xt/id
   "hx/type" :hx/type
   "hx/endpoints" :hx/endpoints
   "prop/timestamp" :prop/timestamp
   "prop/repo" :prop/repo
   "prop/source-file" :prop/source-file
   "prop/mission" :prop/mission
   ;; the whole props map (mission-control's inventory reads only this)
   "hx/props" :hx/props})

(defn- hyperedge-window-field-source
  [field]
  (or (hyperedge-window-field-sources field)
      (when (str/starts-with? field "hx/props.")
        :hx/props)))

(defn- field-path
  [field]
  (mapv keyword (str/split field #"\.")))

(defn- project-hyperedge-fields
  [doc fields]
  (let [missing (Object.)]
    (reduce
     (fn [out field]
       (let [path (field-path field)
             source-path (if (= "hx/id" field) [:xt/id] path)
             value (get-in doc source-path missing)]
         (if (identical? missing value)
           out
           (assoc-in out path value))))
     {}
     fields)))

(defn- fields-fit-hyperedge-window?
  [fields]
  (and (seq fields)
       (every? hyperedge-window-field-source fields)))

(defn- column-symbol
  [column]
  (symbol (namespace column) (name column)))

(defn- hyperedge-window-columns
  [{:keys [fields latest? repo source-file mission]}]
  (if-not (seq fields)
    ;; a where-clause column must be bound in the from, or XTDB rejects the
    ;; query and safe-q reads that as an empty result
    (cond-> hyperedge-window-cols mission (conj 'prop/mission))
    (->> (concat [:xt/id :hx/type]
                 (when latest? [:prop/timestamp])
                 (when repo [:prop/repo])
                 (when source-file [:prop/source-file])
                 (when mission [:prop/mission])
                 (keep hyperedge-window-field-source fields))
         distinct
         (mapv column-symbol))))

;; As-of instants are query PARAMETERS, never literals in the form.
;;
;; Until 2026-11-14 `hyperedge-from` wrote `(at #xt/instant "…")` into the
;; query, so every as-of read at a new instant compiled a new XTDB plan (the
;; `pq` rule in futon1b_xt.clj). futon3c's pattern-card refresh reads as of
;; "now" on every turn: 1,862 of the 2,937 cached query strings were this one
;; shape, and the full plan cache held 4.2 GB of the 8 GB heap
;; (holes/E-xtdb-plan-cache-heap.md, 2026-11-14 live measurement). With
;; parameters, every as-of read of one shape shares one plan. The parameter
;; names match futon1b_evidence's temporal specs.
;;
;; `hyperedge-from` emits the parameter symbols; every query built on it must
;; pass through `temporal-pq`, which appends the parameters and their values.
;; A query that skips it fails on an unbound symbol instead of leaking plans.

(def ^:private temporal-params
  [[:valid-as-of 'p-valid-as-of]
   [:system-as-of 'p-system-as-of]])

(defn- hyperedge-from
  [bindings temporal]
  (let [opts (cond-> {:bind bindings}
               (:valid-as-of temporal) (assoc :for-valid-time '(at p-valid-as-of))
               (:system-as-of temporal) (assoc :for-system-time '(at p-system-as-of)))]
    (if (> (count opts) 1)
      (list 'from :hyperedges opts)
      (list 'from :hyperedges bindings))))

(defn- temporal-pq
  "Add TEMPORAL's as-of instants to PQ, a `fxt/pq` vector
   `[(fn params body) & args]` whose body uses `hyperedge-from`."
  [temporal [[_fn params body] & args]]
  (let [present (filter #(get temporal (first %)) temporal-params)]
    (into [(list 'fn (into (vec params) (map second present)) body)]
          (concat args (map #(get temporal (first %)) present)))))

(defn- fetch-hyperedge-doc
  ([node id temporal]
   (fetch-hyperedge-doc node id temporal fxt/safe-q))
  ([node id temporal query-fn]
   (first (query-fn node (temporal-pq
                          temporal
                          (fxt/pq '[p-id]
                                  (list '-> (hyperedge-from '[*] temporal)
                                        '(where (= xt/id p-id)))
                                  id))))))

;; PER-DOC HYDRATION, deliberately. Restored 2026-08-02 after the batched form
;; measured as a large regression on the live store.
;;
;; The batched attempt (2b887d3, chunked in 71b7c1e) replaced these point
;; lookups with a variadic `or` of id equalities, because XTQL has no working
;; set-membership predicate over a list — `in`, `contains?` and `any` are all
;; rejected on type grounds, though SQL `WHERE _id IN (?,?)` works
;; (probe_in_predicate.clj).
;;
;; Two things went wrong, in order of severity:
;;
;;   1. A disjunction of id equalities is NOT index-backed. Measured on the live
;;      34,480-doc `code/v05/var` type: a single `(= xt/id x)` costs ~50ms, but
;;      ONE 50-clause `or` costs ~40s — 50 rows in 40.4s, 100 rows in 76.8s,
;;      linear in chunks at ~40s each. The same shape on a 6,000-doc fixture ran
;;      5000 rows in 15.5s, which is why the fixture hid it entirely.
;;      Against that, this per-doc loop costs ~50ms/row: ~2.5s for those 50 rows.
;;      The batched form was therefore ~16x SLOWER on real data, while holding an
;;      expensive-read permit throughout and starving every other reader.
;;
;;   2. The disjunction also overruns the JVM method-size limit past ~250
;;      clauses ("Syntax error compiling reify*", then `xtdb.error.Fault`), and
;;      when the failure text matches `safe-q`'s tolerated patterns it is
;;      swallowed and the read returns EMPTY — a 200 with silent data loss.
;;
;; So this is slow-but-honest: O(n) point lookups at ~50ms each, 4 in flight.
;; Do NOT "optimise" it back into a disjunction without re-measuring on the LIVE
;; store — a fixture will report the opposite result. If a batched form is
;; wanted, test the SQL surface (`WHERE _id IN (…)`) first and check whether it
;; plans as index lookups; that is the open question for JUXT recorded in
;; TN-xtdb2-query-ceilings-and-ingest-memory-2026-08-02.md.
(defn- hydrate-hyperedge-window
  "Hydrate an ordered projected window with bounded concurrency, preserving
  order. Full hyperedge bodies never participate in the corpus-wide sort."
  [node projected temporal query-fn]
  (->> projected
       (partition-all 4)
       (mapcat (fn [batch]
                 (->> batch
                      (mapv #(future (fetch-hyperedge-doc node (:xt/id %) temporal
                                                         query-fn)))
                      (mapv deref))))
       (keep identity)))

(def ^:private indexed-read-chunk-size
  "Ids per `_id IN (?, …)` statement on the P2b indexed read path. Measured
  2026-09-26 on the live store (575 code/v05/edits candidates at one
  endpoint): the per-statement fixed cost dominates at every size, so one
  large statement always wins — the narrow re-check projection
  (_id, hx$type, hx$endpoints) ran 575-in-one in 1.8 s vs 2.0 s at chunks
  of 1000, 4.0 s at 500 and 10.4 s at 100; `SELECT *` for a 100-id window
  ran 3.6 s in one statement vs 13.8 s at chunks of 25. pgjdbc caps bind
  parameters at 32767, so 1000 is far inside the wire limit."
  1000)

(def ^:private indexed-point-read-max
  "Up to this many ids, fetch-hyperedge-cols-by-ids reads each id with
  `_id = ?` instead of one `_id IN`. Measured 2026-10-29 on the live store
  (1.05M hyperedges): `_id = ?` took 25-37 ms per id (65-74 ms for
  `SELECT *`), while `_id IN` scanned the whole table at 2.4 s for 5 ids,
  so every indexed read paid seconds and held a query permit throughout,
  starving evidence writes (504s). Above this size the single scan is
  cheaper again."
  250)

(defn- sql-column
  "SQL column name for a hyperedge attribute keyword (:hx/type → \"hx$type\",
  :xt/id → \"_id\")."
  [kw]
  (if (= :xt/id kw)
    "_id"
    (str (namespace kw) "$" (name kw))))

(defn- fetch-hyperedge-cols-by-ids
  "COLS (attribute keywords; :xt/id is always selected) for IDS from
  :hyperedges, via chunked SQL `_id IN (?, …)`, in the order of IDS;
  missing ids are dropped. COLS nil/empty selects full documents
  (`SELECT *`). A column no row has ever had is simply absent from the
  result maps (verified live 2026-09-26: unknown columns do not error), so
  fields naming one project to nothing, exactly as the XTQL scan path."
  [node cols ids query-fn]
  (let [ids (vec ids)
        select (if (seq cols)
                 (str "SELECT "
                      (str/join ", " (mapv sql-column (distinct (cons :xt/id cols))))
                      " FROM hyperedges WHERE _id IN (")
                 "SELECT * FROM hyperedges WHERE _id IN (")
        rows (if (<= (count ids) indexed-point-read-max)
               ;; Point reads, four at a time (the query-permit width).
               (let [point (str/replace select #"_id IN \($" "_id = ?")]
                 (->> ids
                      (partition-all 4)
                      (mapcat (fn [batch]
                                (->> batch
                                     (mapv #(future (query-fn node [point %])))
                                     (mapcat deref))))))
               (mapcat (fn [chunk]
                         (query-fn node
                                   (into [(str select
                                               (str/join ", " (repeat (count chunk) "?"))
                                               ")")]
                                         chunk)))
                       (partition-all indexed-read-chunk-size ids)))
        by-id (into {} (map (fn [doc] [(:xt/id doc) doc])) rows)]
    (into [] (keep by-id) ids)))

(defn- hyperedges-indexed-type-end
  "P2 (DESIGN-hyperedge-scope-sidecar-2026-09-26 §7): serve a type+end read
  from the SQLite sidecar and RE-CHECK every candidate against XTDB.
  P2b: the re-check reads only the narrow projection (id, type, endpoints)
  — measured 2026-09-26 on the live store at 1.8 s for 575 candidates vs
  9.6 s for hydrate-by-ids' `SELECT *` — and full documents are read only
  for the rows that pass AND survive the window cut to `limit`. With
  `fields`, the full read selects only the columns those fields need
  (hyperedge-window-field-source) and projects exactly as the scan path.
  The re-check drops ids deleted since the last catch-up and rows whose
  type or endpoints changed unhooked, so a stale candidate is never
  returned. What the re-check cannot see — a fresh hyperedge missing from
  the index after a hook failure — is gated upstream by hx/reads-usable?
  (falls back to the scan).

  Ordering (str id ascending), windowing (first N) and the response shape
  ({:hyperedges … :count N}, NO cursor — the scan path's end branch emits
  none) are the existing path's; :hx-index is the only added key, present
  only when the index served. `after` is deliberately not applied: the
  existing end branch ignores it (cursor machinery lives in the type
  branch), and byte-for-byte parity is the contract."
  [node {:keys [targets t n fields]} query-fn]
  (let [target-strs (set (map str targets))
        match? (fn [row]
                 (and (or (nil? t) (= t (normalize-type (:hx/type row))))
                      (some target-strs (map str (:hx/endpoints row)))))
        ;; Candidate pages of n, keyset on hx_id: the re-check can drop stale
        ;; candidates, so a page may yield fewer than n live rows; keep
        ;; pulling until the window fills or the index is exhausted, or the
        ;; scan path would return MORE rows than the index on any lag.
        ids (loop [after "" acc []]
              (if (>= (count acc) n)
                (vec (take n acc))
                (let [cands (hx/type-end-candidates
                             {:type t :endpoints targets :after after :fetch n})]
                  (if (empty? cands)
                    acc
                    (let [live (->> (fetch-hyperedge-cols-by-ids
                                     node [:hx/type :hx/endpoints] cands query-fn)
                                    (filter match?)
                                    (map :xt/id))]
                      (recur (last cands) (into acc live)))))))
        ;; Full documents only for the returned window, projected to the
        ;; requested fields' source columns when `fields` was supplied.
        docs (fetch-hyperedge-cols-by-ids
              node (when (seq fields)
                     (vec (keep hyperedge-window-field-source fields)))
              ids query-fn)
        out (mapv #(if (seq fields)
                     (project-hyperedge-fields % fields)
                     (dissoc % :xt/id))
                  docs)]
    {:hyperedges out
     :count (count out)
     :hx-index {:checkpoint (hx/checkpoint)
                :hook-failures (:hook-failures @hx/!stats)}}))

(defn- hyperedges-indexed-type
  "P3: serve a type-ONLY read (`type` + `limit`/`after`/`include-total`/
  `fields` — no end, repo, source-file, mission, latest or as-of) from the
  SQLite sidecar, re-checking every candidate against XTDB exactly as P2b
  does for type+end. The re-check drops ids deleted since the last catch-up
  and rows whose type changed unhooked; it reads the type TOGETHER with the
  full documents (or the `fields` columns) in one `_id IN` read per
  candidate page, since each such read scans the whole table (2026-09-30).

  Ordering (xt/id ascending), the keyset cursor (`after` = the last xt/id
  of the previous window, strict >) and `next-cursor` (emitted whenever the
  window came back full, even on an exact final page) are byte-for-byte the
  type branch's, so a cursor minted by either path resumes correctly on the
  other. `include-total` is the sidecar's hx_node count for the
  type — exact only up to the checkpoint plus hook repairs, (zero-endpoint
  hyperedges included, P3c); :count and
  :count-exact? keep the existing path's semantics. :hx-index is the only
  added response key."
  [node {:keys [t n after include-total? fields]} query-fn]
  (let [match? (fn [row] (= t (normalize-type (:hx/type row))))
        ;; The re-check and the body read are ONE `_id IN` read: each is a
        ;; scan of the whole hyperedges table (1,050,467 rows on 2026-09-30:
        ;; 6.2 s for the type column, 18.0 s for SELECT *, 8.3 s for
        ;; type+endpoints+props, 389 mission-doc ids), so reading the type
        ;; with the requested columns and filtering here saves a full scan.
        cols (when (seq fields)
               (vec (distinct (cons :hx/type (keep hyperedge-window-field-source fields)))))
        ;; Same pull-until-full loop as P2b: the re-check can drop stale
        ;; candidates, so a candidate page may yield fewer than n live rows.
        docs (loop [after (str (or after "")) acc []]
               (if (>= (count acc) n)
                 (vec (take n acc))
                 (let [cands (hx/type-candidates
                              {:type t :after after :fetch n})]
                   (if (empty? cands)
                     acc
                     (let [live (filter match?
                                        (fetch-hyperedge-cols-by-ids
                                         node cols cands query-fn))]
                       (recur (last cands) (into acc live)))))))
        ids (mapv :xt/id docs)
        out (mapv #(if (seq fields)
                     (project-hyperedge-fields % fields)
                     (dissoc % :xt/id))
                  docs)
        ;; The type branch emits a cursor whenever the server window is
        ;; full; `ids` IS the server window here (post re-check, pre cut —
        ;; identical by construction).
        next-cursor (when (= n (count ids)) (peek ids))]
    (cond-> {:hyperedges out
             :count (if include-total?
                      (hx/type-count t)
                      (count out))
             :count-exact? (boolean include-total?)
             :hx-index {:checkpoint (hx/checkpoint)
                        :hook-failures (:hook-failures @hx/!stats)}}
      next-cursor (assoc :next-cursor next-cursor))))

(defn- hyperedges-clock-projection
  "Serve a current-valid clock window wholly from the SQLite sidecar."
  [{:keys [n after fields]}]
  (let [docs (hx/clock-window {:after after :limit n})
        ids (mapv :xt/id docs)
        out (mapv #(if (seq fields)
                     (project-hyperedge-fields % fields)
                     (dissoc % :xt/id))
                  docs)
        next-cursor (when (= n (count docs)) (peek ids))]
    (cond-> {:hyperedges out :count (count out) :count-exact? false
             :clock-projection {:served? true :checkpoint (hx/checkpoint)}}
      next-cursor (assoc :next-cursor next-cursor))))

(defn clock-projection-servable?
  "True when OPTS can be answered wholly from the current SQLite projection,
   without entering XTDB. The HTTP route uses this to bypass expensive-read
   admission; keep it identical to the projection branch below."
  [{:keys [type end end-prefix limit latest? include-total? repo source-file mission
           valid-as-of system-as-of]}]
  (and (= :clock/clocked-on (normalize-type type))
       (not latest?) (int? limit) (pos? limit) (not include-total?)
       ;; end/end-prefix reads take their own (XTDB) branches in
       ;; hyperedges-query-uncached before the type branch; they must keep the
       ;; expensive-read permit, so they are never projection-servable.
       (not (or end end-prefix repo source-file mission valid-as-of system-as-of))
       (hx/reads-usable?)
       (hx/clock-projection-ready?)))

(defn- hyperedges-type-doc-projection
  "Fix C (M-ways-of-working finding 3, Joe 2026-11-06 \"OK to C\"): serve the
   walk's type-only paging shape (`type` + `limit`/`after`/`include-total`/
   `fields`) wholly from the SQLite sidecar's current-doc projection - no
   XTDB round-trip. The P3 re-check path it replaces pays one point read
   per candidate id (25-37 ms each measured 2026-10-29; 25.6 s for a live
   100-row page of mission-scope/pattern on 2026-11-06) purely to drop rows
   the sidecar already knows are current. Ordering, keyset cursor,
   next-cursor and include-total (hx/type-count) semantics are the type
   branch's, so a cursor minted by either path resumes correctly on the
   other. Exact only up to the checkpoint plus hook repairs; :hx-index
   annotates the source like every indexed read, :doc-projection marks that
   XTDB was never entered."
  [{:keys [t n after include-total? fields mission repo source-file]}]
  (let [{:keys [docs next-cursor]}
        (cond
          source-file
          (let [docs (hx/type-source-file-docs {:type t :repo repo :source-file source-file
                                               :after after :limit n})]
            {:docs docs :next-cursor (when (= n (count docs)) (:xt/id (peek docs)))})
          mission
          ;; type + mission (the scope ingest's per-binder read): the cursor
          ;; is the last candidate scanned, since the exact mission check
          ;; can leave a page short of n.
          (let [{:keys [docs last-candidate full?]}
                (hx/type-mission-docs {:type t :mission mission :after after :limit n})]
            {:docs docs :next-cursor (when full? last-candidate)})
          :else
          (let [docs (hx/type-docs {:type t :after after :limit n})
                ids (mapv :xt/id docs)]
            {:docs docs :next-cursor (when (= n (count ids)) (peek ids))}))
        out (mapv #(if (seq fields)
                     (project-hyperedge-fields % fields)
                     (dissoc % :xt/id))
                  docs)]
    (cond-> {:hyperedges out
             :count (if include-total? (hx/type-count t) (count out))
             :count-exact? (boolean include-total?)
             :hx-index {:checkpoint (hx/checkpoint)
                        :hook-failures (:hook-failures @hx/!stats)}
             :doc-projection {:served? true}}
      next-cursor (assoc :next-cursor next-cursor))))

(defn type-projection-servable?
  "True when OPTS (bounded type-only, type+mission, or indexed
   type+repo+source-file; no end/end-prefix, latest or as-of) fit the current doc
   projection, without entering XTDB. The HTTP route uses this to bypass
   expensive-read admission, exactly as the clock projection. Keep the
   conditions identical to the projection branch in hyperedges-query-uncached."
  [{:keys [type end end-prefix limit latest? repo source-file mission
           valid-as-of system-as-of include-total?]}]
  (and (some? type)
       (not (or end end-prefix latest? valid-as-of system-as-of))
       (or (not (or repo source-file))
           (and (string? repo) (string? source-file) (not mission)
                (not include-total?) (hx/source-file-projection-ready?)))
       ;; type + mission is served too (hx/type-mission-docs), except with
       ;; include-total, whose exact mission count the projection lacks.
       (not (and mission include-total?))
       (int? limit) (pos? limit)
       (hx/reads-usable?)
       (hx/node-index-ready?)
       (hx/doc-projection-ready?)))

(defn- hyperedges-indexed-type-end-prefix
  "P3d (DESIGN-hyperedge-scope-sidecar-2026-09-26 §7 item 3, Q3): serve a
  type + endpoint-PREFIX read from the SQLite sidecar. There is NO scan
  fallback for this shape (today it is paging + client post-filter); the
  caller refuses with a typed 503 when hx/reads-usable? is false rather
  than scanning the type.

  Candidates come from a [prefix, prefix-successor) range scan of hx_edge,
  keyset-paged on hx_id exactly as P3. Every candidate is RE-CHECKED against
  XTDB with the narrow projection (id, type, endpoints) — a live row must
  keep the type AND have some endpoint equal to or beginning with the
  prefix — and full documents (or the `fields` columns) are read only for
  the rows that pass AND survive the window cut. Ordering (xt/id
  ascending), keyset cursor and next-cursor semantics are P3's, so a cursor
  minted here resumes correctly on a later call. `include-total` is the
  sidecar's count(DISTINCT hx_id) over the range — exact only up to the
  checkpoint plus hook repairs; :count and :count-exact? keep the P3
  semantics. :hx-index is the only added response key."
  [node {:keys [t prefix n after include-total? fields]} query-fn]
  (let [match? (fn [row]
                 (and (= t (normalize-type (:hx/type row)))
                      (some #(str/starts-with? (str %) prefix)
                            (:hx/endpoints row))))
        ;; Same pull-until-full loop as P2b/P3: the re-check can drop stale
        ;; candidates, so a candidate page may yield fewer than n live rows.
        ids (loop [after (str (or after "")) acc []]
              (if (>= (count acc) n)
                (vec (take n acc))
                (let [cands (hx/type-end-prefix-candidates
                             {:type t :prefix prefix :after after :fetch n})]
                  (if (empty? cands)
                    acc
                    (let [live (->> (fetch-hyperedge-cols-by-ids
                                     node [:hx/type :hx/endpoints] cands query-fn)
                                    (filter match?)
                                    (map :xt/id))]
                      (recur (last cands) (into acc live)))))))
        docs (fetch-hyperedge-cols-by-ids
              node (when (seq fields)
                     (vec (keep hyperedge-window-field-source fields)))
              ids query-fn)
        out (mapv #(if (seq fields)
                     (project-hyperedge-fields % fields)
                     (dissoc % :xt/id))
                  docs)
        next-cursor (when (= n (count ids)) (peek ids))]
    (cond-> {:hyperedges out
             :count (if include-total?
                      (hx/type-end-prefix-count t prefix)
                      (count out))
             :count-exact? (boolean include-total?)
             :hx-index {:checkpoint (hx/checkpoint)
                        :hook-failures (:hook-failures @hx/!stats)}}
      next-cursor (assoc :next-cursor next-cursor))))

(defn- hyperedges-query-uncached
  "GET /api/alpha/hyperedges?type=… and/or end=… (+limit/latest/after,
  +repo/source-file/mission for type-only queries). When end is present, type
  is an optional pushed-down filter rather than a competing branch. :count is
  the returned window count by default. Explicit include-total opts type-only
  queries into the true type total when unfiltered (contract §4)."
  [node {:keys [type end end-prefix limit repo source-file mission after latest? include-total? fields]
         :or {include-total? false}
         :as opts}
   query-fn]
  (let [temporal (select-keys opts [:valid-as-of :system-as-of])]
  (cond
    end-prefix
    ;; P3d: type + endpoint prefix, served ONLY from the sidecar (no scan
    ;; path exists for this shape — today it is paging + client post-filter).
    (let [prefix (str end-prefix)
          t (some-> type normalize-type)]
      (when-not t
        (throw (gates/layered-error
                4 :missing-required
                {:required ["type"] :hint "end-prefix requires type"})))
      (when (str/blank? prefix)
        (throw (gates/layered-error
                4 :invalid-end-prefix
                {:hint "end-prefix must be a non-empty string; refusing to scan the type"})))
      (when (or (:valid-as-of temporal) (:system-as-of temporal))
        (throw (gates/layered-error
                4 :invalid-end-prefix
                {:hint "end-prefix reads do not support as-of; drop valid-as-of/system-as-of"})))
      (if (hx/reads-usable?)
        (hyperedges-indexed-type-end-prefix
         node {:t t :prefix prefix :n (long (or limit 100)) :after after
               :include-total? include-total? :fields fields} query-fn)
        (throw (gates/layered-error
                0 :hx-index-unusable
                {:hint "end-prefix reads are served only from the hyperedge sidecar; no scan fallback"
                 :checkpoint (hx/checkpoint)
                 :hook-failures (:hook-failures @hx/!stats)}))))

    end
    (let [end-id (if (uuid-shaped? end)
                   (or (some-> (fetch-entity node end) :entity/name) end)
                   end)
          targets (distinct [end end-id])
          n (long (or limit 100))
          t (some-> type normalize-type)]
      ;; Typed or not: an untyped end read is a seek on the sidecar's
      ;; (endpoint, pos, hx_id) index (2026-11-14; see type-end-candidates).
      (if (and (not (or (:valid-as-of temporal) (:system-as-of temporal)))
               (hx/reads-usable?))
        (hyperedges-indexed-type-end
         node {:targets targets :t t :n n :fields fields} query-fn)
        (let [projected (->> targets
                         (mapcat
                          (fn [target]
                            (let [clauses (cond-> ['(= ep p-target)]
                                            t (conj '(= hx/type p-type)))
                                  params (cond-> '[p-target p-limit] t (conj 'p-type))
                                  args (cond-> [target n] t (conj t))]
                              (query-fn
                               node
                               (temporal-pq
                                temporal
                                (apply fxt/pq params
                                       (list '->
                                             (hyperedge-from
                                              '[xt/id hx/type hx/endpoints] temporal)
                                             '(unnest {:ep hx/endpoints})
                                             (cons 'where clauses)
                                             '(return xt/id)
                                             '(order-by {:val xt/id :dir :asc})
                                             '(limit p-limit))
                                       args))))))
                         (reduce (fn [by-id row]
                                   (assoc by-id (:xt/id row) row)) {})
                         vals
                         (sort-by #(str (:xt/id %)))
                         (take n))
          docs (hydrate-hyperedge-window node projected temporal query-fn)
          out (mapv #(if (seq fields)
                       (project-hyperedge-fields % fields)
                       (dissoc % :xt/id))
                    docs)]
          {:hyperedges out :count (count out)})))

    type
    (let [t (normalize-type type)
          limited? (and (not latest?) (int? limit) (pos? limit))]
      (cond
        (clock-projection-servable? opts)
        (hyperedges-clock-projection
         {:n (long limit) :after after :fields fields})

        ;; Fix C: the walk's type-only paging shape, served wholly from the
        ;; current doc projection when it is backfilled — no XTDB round-trip
        ;; (see hyperedges-type-doc-projection). Falls through to the P3
        ;; re-check path when the projection is not ready, and to the scan
        ;; path when the sidecar is unusable, so every guard below keeps its
        ;; existing meaning.
        (type-projection-servable? opts)
        (hyperedges-type-doc-projection
         {:t t :n (long limit) :after after
          :include-total? include-total? :fields fields :mission mission
          :repo repo :source-file source-file})

        (and limited?
               (not (or repo source-file mission))
               (not (or (:valid-as-of temporal) (:system-as-of temporal)))
               (hx/reads-usable?)
               ;; P3c: type-only candidates come from hx_node; a pre-P3c
               ;; sidecar stays on the scan path until its first catch-up
               ;; backfills the table.
               (hx/node-index-ready?))
        ;; P3: type-only bounded read from the sidecar; the cursor and
        ;; include-total semantics are the scan path's (see
        ;; hyperedges-indexed-type's docstring).
        (hyperedges-indexed-type
         node {:t t :n (long limit) :after after
               :include-total? include-total? :fields fields} query-fn)

        :else
        (let [;; Values ride as parameters (fxt/pq) so the compiled plan is keyed
          ;; on which filters are present, not on their values.
          specs (cond-> [['p-type '(= hx/type p-type) t]]
                  ;; denormalized :prop/* columns (H4) let repo/source-file
                  ;; push down — the [*] whole-type pull timed out live on
                  ;; the 259k-doc edits type (2026-07-11)
                  repo (conj ['p-repo '(= prop/repo p-repo) repo])
                  source-file (conj ['p-source-file '(= prop/source-file p-source-file)
                                     source-file])
                  ;; mission-scope/* rows denormalize :hx/props :mission the
                  ;; same way; the scope ingest reads one mission's rows per
                  ;; binder and was paying for the whole type each call.
                  mission (conj ['p-mission '(= prop/mission p-mission) mission])
                  after (conj ['p-after '(> xt/id p-after) after])
                  limited? (conj ['p-limit nil limit]))
          params (mapv first specs)
          args (mapv #(nth % 2) specs)
          clauses (keep second specs)
          query-tail (cond-> [(cons 'where clauses)]
                       latest? (conj '(order-by {:val prop/timestamp :dir :desc})
                                     '(limit 1))
                       limited? (conj '(order-by {:val xt/id :dir :asc})
                                      '(limit p-limit)))
          bounded? (or latest? (and (int? limit) (pos? limit)))
          selected (query-fn
                    node
                    (temporal-pq
                     temporal
                     (apply fxt/pq params
                            (cons '->
                                  (cons (hyperedge-from
                                         (if bounded?
                                           (hyperedge-window-columns opts)
                                           '[*])
                                         temporal)
                                        query-tail))
                            args)))
          window-only? (and bounded? (fields-fit-hyperedge-window? fields))
          docs (if (and bounded? (not window-only?))
                 (hydrate-hyperedge-window node selected temporal query-fn)
                 selected)
          total (when include-total?
                  (if (or latest? repo source-file mission)
                    (count docs)
                    (count (query-fn node (temporal-pq
                                           temporal
                                           (fxt/pq '[p-type]
                                                   (list '->
                                                         (hyperedge-from
                                                          '[xt/id hx/type] temporal)
                                                         '(where (= hx/type p-type)))
                                                   t))))))
          prop-get (fn [d k kw-col]
                     (or (get d kw-col)
                         (get-in d [:hx/props (keyword k)])
                         (get-in d [:hx/props k])))
          filtered (cond->> docs
                     repo (filter #(= repo (str (prop-get % "repo" :prop/repo))))
                     source-file (filter #(= source-file
                                             (str (prop-get % "source-file" :prop/source-file))))
                     mission (filter #(= mission (str (prop-get % "mission" :prop/mission)))))
          ;; Limited non-latest queries are ordered and bounded inside XTDB;
          ;; never hydrate the whole typed collection and truncate in Clojure.
          sorted (if (or latest? (and (int? limit) (pos? limit)))
                   filtered
                   (sort-by #(str (:xt/id %)) filtered))
          limited-seq (if (and (not latest?) (int? limit) (pos? limit))
                        (take limit sorted)
                        sorted)
          limited (vec limited-seq)
          out (mapv #(if (seq fields)
                       (project-hyperedge-fields % fields)
                       (dissoc % :xt/id))
                    limited)
          ;; The cursor advances over the SERVER window (`docs`), not the
          ;; client-filtered one. repo/source-file are re-filtered in Clojure
          ;; after the bounded read, so deriving the cursor from `limited` ended
          ;; a walk the moment any row was dropped — silently returning partial
          ;; results, and precisely on the repo+cursor path callers page with.
          ;; Emit whenever the SERVER returned a full window; the last projected
          ;; id is the correct resume point regardless of what survived filtering.
          server-window (vec docs)
          next-cursor (when (and (not latest?)
                                 (int? limit) (pos? limit)
                                 (= limit (count server-window)))
                        (:xt/id (peek server-window)))]
      (cond-> {:hyperedges out
               :count (if (or (not include-total?) latest? repo source-file mission)
                        (count out)
                        total)
               :count-exact? (boolean include-total?)}
        (= :clock/clocked-on t)
        (assoc :clock-projection
               {:served? false
                :fallback (if (and (hx/reads-usable?)
                                   (hx/clock-projection-ready?))
                            :unsupported-query
                            :sidecar-not-current)})
        next-cursor (assoc :next-cursor next-cursor))))))))

(def ^:private max-hyperedge-query-cache-entries
  "Entries retained before FIFO eviction. Sized against the WORST case, not the
  typical one: `cacheable?` below admits any window up to limit 1000, and the
  widest live type (`mission-scope/pattern`, ~2.5 KB/doc) measured 239 KB at
  limit 100 -- so a single entry can hold ~2.4 MB, not the ~240 KB a page-sized
  window suggests. 48 x 2.4 MB is ~115 MB worst case, under 3% of this JVM's
  4 GB heap, which was ExitOnOOM-killed once on 2026-08-23 and is not to be
  sized optimistically. One `cascade-real/graph` walk creates 20 entries (the
  key includes `:after`), so 48 holds two concurrent walks -- which is the point:
  the previous ceiling of 32 was BELOW that and full-flushed on reaching it, so
  the cache destroyed itself mid-walk with no writes involved at all."
  48)

(defonce ^:private !hyperedge-query-cache
  (atom {:entries {}
         :insertion-order []}))

(defn- normalize-hyperedge-query-opts
  [opts]
  (cond-> opts
    (:type opts) (update :type normalize-type)))

(defn- cache-entry
  [cache-key]
  (get-in @!hyperedge-query-cache [:entries cache-key]))

(defn- cache-put!
  [cache-key result generation]
  (swap! !hyperedge-query-cache
         (fn [{:keys [entries insertion-order] :as state}]
           ;; A query begun before invalidation may finish afterwards. It may
           ;; return its snapshot to that caller, but must not cache it for a
           ;; subsequent read after the write has completed.
           (if (not= generation (:generation state))
             state
             (let [new-key? (not (contains? entries cache-key))
                   order (cond-> insertion-order new-key? (conj cache-key))
                   entries (assoc entries cache-key result)
                   overflow (max 0 (- (count order) max-hyperedge-query-cache-entries))
                   evicted (take overflow order)]
               (assoc state :entries (apply dissoc entries evicted)
                      :insertion-order (vec (drop overflow order))))))))

(defn invalidate-hyperedge-query-cache!
  "Invalidate materialized bounded query windows after a hyperedge mutation.
  With a type, retain windows for every other normalized hyperedge type. The
  zero-arity form remains a full safety/test flush."
  ([]
   (swap! !hyperedge-query-cache
          #(assoc % :entries {} :insertion-order [] :generation (inc (or (:generation %) 0))))
   nil)
  ([type]
   (let [t (normalize-type type)]
     (swap! !hyperedge-query-cache
            (fn [{:keys [entries insertion-order generation]}]
              (let [keep-key? (fn [[_ opts]] (not= t (:type opts)))]
                {:generation (inc (or generation 0))
                 :entries (into {} (filter (comp keep-key? key)) entries)
                 :insertion-order (filterv keep-key? insertion-order)}))))
   nil))

(defn hyperedges-query
  "Read hyperedges, materializing bounded type windows that explicitly waive an
  exact total. The cache is invalidated synchronously by every server mutation."
  ([node opts]
   (hyperedges-query node opts fxt/safe-q))
  ([node opts query-fn]
   (let [opts (normalize-hyperedge-query-opts opts)
         {:keys [type limit include-total?] :or {include-total? false}} opts
         ;; Only windows at or below the served ceiling are retained; anything
         ;; larger is served uncached (E-futon1b-gc-wedge).
         cacheable? (and type (int? limit) (pos? limit) (<= limit 1000)
                         (false? include-total?))
         cache-key [node opts]]
     (if-not cacheable?
       (hyperedges-query-uncached node opts query-fn)
       (if-let [cached (cache-entry cache-key)]
         cached
         (let [generation (:generation @!hyperedge-query-cache)
               result (hyperedges-query-uncached node opts query-fn)]
           (cache-put! cache-key result generation)
           result))))))

(def ^:private max-memory-projection-endpoints 20)
(def ^:private max-memory-projection-limit 100)
(def ^:private max-memory-projection-index-components 5000)
(def ^:private memory-projection-quiescence-timeout-ms
  (or (when-let [s (System/getenv "FUTON1B_PROJECTION_QUIESCENCE_TIMEOUT_MS")]
        (try (Long/parseLong (.trim ^String s)) (catch Exception _ nil)))
      600000))
(def ^:private memory-projection-quiescence-poll-ms 500)
;; Byte-offset quiescence is necessary but not sufficient: node-watermark is
;; compared by whole-map equality and carries :system-time, so anything the
;; node advances during the build window fails the check. On a 22 GB store the
;; select+hydrate window is seconds, which is long enough for that to happen
;; with no external writer at all — observed on Dionysus 2026-08-14, where a
;; fresh boot failed 295 consecutive times against a quiet store. Rebuild
;; rather than certifying a mixed snapshot, the same choice the point-refresh
;; path already makes below.
(def ^:private max-memory-projection-build-attempts
  (or (when-let [s (System/getenv "FUTON1B_PROJECTION_BUILD_ATTEMPTS")]
        (try (Long/parseLong (.trim ^String s)) (catch Exception _ nil)))
      5))
(defonce ^:private !memory-projection-indexes (atom {}))
(defonce ^:private !memory-projection-generations (atom {}))

(defn- memory-projection-generation
  [node]
  (get @!memory-projection-generations node 0))

(defn- advance-memory-projection-generation!
  [node]
  (get (swap! !memory-projection-generations update node (fnil inc 0))
       node))

(defn- node-watermark
  "Return the XTDB progress coordinates that delimit a coherent current read.

  A node can accept queries while replaying its durable log.  An index built
  across two different coordinates is not a current projection, even when
  every individual query succeeded."
  [node]
  (select-keys (xt/status node)
               [:latest-completed-txs
                :latest-submitted-msg-ids
                :latest-processed-msg-ids]))

(defn- max-msg-offset
  "Largest XTDB log coordinate in a status map. These values are BYTE
   OFFSETS, not message counts."
  [offsets]
  (->> (tree-seq coll? seq offsets)
       (filter number?)
       (reduce max -1)))

(defn restart-readiness-status
  "Expose the running node's submitted/processed byte offsets for the
   operator pre-restart gate."
  [node]
  (let [status (xt/status node)
        submitted (:latest-submitted-msg-ids status)
        processed (:latest-processed-msg-ids status)]
    {:unit "bytes"
     :latest-submitted-byte-offset (max-msg-offset submitted)
     :latest-processed-byte-offset (max-msg-offset processed)
     :submitted-byte-offsets submitted
     :processed-byte-offsets processed}))

(defn wait-for-indexing-quiescence!
  "Wait boundedly until XTDB's processed BYTE OFFSET reaches its submitted
   BYTE OFFSET. Returns timing/status evidence; throws loudly on timeout."
  ([node]
   (wait-for-indexing-quiescence!
    node memory-projection-quiescence-timeout-ms
    memory-projection-quiescence-poll-ms))
  ([node timeout-ms poll-ms]
   (let [started (System/nanoTime)]
     (loop []
       (let [{:keys [latest-submitted-byte-offset
                     latest-processed-byte-offset]
              :as status} (restart-readiness-status node)
             waited-ms (elapsed-ms started)]
         (cond
           (<= latest-submitted-byte-offset latest-processed-byte-offset)
           (assoc status :waited-ms waited-ms)

           (>= waited-ms timeout-ms)
           (throw (gates/layered-error
                   0 :indexing-quiescence-timeout
                   {:unit "bytes"
                    :waited-ms waited-ms
                    :timeout-ms timeout-ms
                    :latest-submitted-byte-offset
                    latest-submitted-byte-offset
                    :latest-processed-byte-offset
                    latest-processed-byte-offset}))

           :else
           (do (Thread/sleep (long poll-ms))
               (recur))))))))

(defn- any-equals
  "Disjunction of equalities against PARAM-SYMS (one per value; the values
  ride as query parameters — see fxt/pq)."
  [binding param-syms]
  (if (= 1 (count param-syms))
    (list '= binding (first param-syms))
    (cons 'or (map #(list '= binding %) param-syms))))

(defn- hydrate-memory-components
  "Hydrate selected ids through bounded indexed point reads.

  XTDB 2.1 turns both OR-filtered `[ * ]` queries and a rel/from join into
  additional table scans on the live corpus. Point predicates use the fast id
  path; the process-wide query semaphore keeps their concurrency bounded."
  [node edge-ids temporal]
  (if (seq edge-ids)
    (->> edge-ids
         (partition-all 4)
         (mapcat
          (fn [batch]
            (->> batch
                 (mapv
                  (fn [edge-id]
                    (future
                      (when-let [edge (fetch-hyperedge-doc node edge-id temporal)]
                        (let [memory-id
                              (get-in edge [:hx/props :roles :entry])
                              entry
                              (when (string? memory-id)
                                (fxt/q1
                                 node
                                 (fxt/pq '[p-id]
                                         '(-> (from :evidence [*])
                                              (where (= xt/id p-id)))
                                         memory-id)))]
                          (when entry
                            {:hyperedge-id edge-id
                             :hx/type (:hx/type edge)
                             :hx/endpoints (:hx/endpoints edge)
                             :hx/props (:hx/props edge)
                             :memory-id memory-id
                             :evidence/id (:evidence/id entry)
                             :evidence/type (:evidence/type entry)
                             :evidence/claim-type
                             (:evidence/claim-type entry)
                             :evidence/author (:evidence/author entry)
                             :evidence/session-id
                             (:evidence/session-id entry)
                             :evidence/body (:evidence/body entry)}))))))
                 (mapv deref))))
         (keep identity)
         vec)
    []))

(defn- hydrated-row->component
  [{:keys [hyperedge-id]
    hyperedge-type :hx/type
    hyperedge-endpoints :hx/endpoints
    hyperedge-props :hx/props
    evidence-id :evidence/id
    evidence-type :evidence/type
    claim-type :evidence/claim-type
    author :evidence/author
    session-id :evidence/session-id
    body :evidence/body}]
  {:hyperedge-id hyperedge-id
   :edge {:hx/id hyperedge-id
          :hx/type hyperedge-type
          :hx/endpoints hyperedge-endpoints
          :hx/props hyperedge-props}
   :entry
   (cond-> {:evidence/id evidence-id
            :evidence/type evidence-type
            :evidence/claim-type claim-type
            :evidence/author author
            :evidence/session-id session-id}
     (map? body) (assoc :evidence/body (select-keys body [:hook])))})

(defn- build-memory-projection-index
  [revision components source-watermark source-generation]
  (let [components (if (map? components) (vals components) components)
        components-by-id (into {} (map (juxt :hyperedge-id identity)) components)
        by-endpoint
        (->> components
             (reduce
              (fn [index component]
                (reduce (fn [index' endpoint]
                          (update index' endpoint (fnil conj []) component))
                        index
                        (get-in component [:edge :hx/endpoints])))
              {})
             (reduce-kv
              (fn [index endpoint endpoint-components]
                (assoc index endpoint
                       (vec (sort-by :hyperedge-id endpoint-components))))
              {}))]
    {:revision revision
     :built-at (str (java.time.Instant/now))
     :source-watermark source-watermark
     :source-generation source-generation
     :components-by-id components-by-id
     :by-endpoint by-endpoint}))

(defn initialize-memory-projection!
  "Build the bounded current-state memory index before the HTTP listener starts.

  This is a materialized projection, not a TTL cache: successful memory/assert
  puts and retractions advance it synchronously. Historical reads bypass it."
  [node]
  (let [requested (System/nanoTime)
        operation-id (str (java.util.UUID/randomUUID))]
   (println "[memory-projection]" (pr-str {:operation-id operation-id :stage :waiting-for-lock
                                          :http-task (request-executor/task-observation)}))
   (locking !memory-projection-indexes
    (let [started (System/nanoTime)]
      (println "[memory-projection]" (pr-str {:operation-id operation-id :stage :lock-acquired
                                             :lock-wait-ms (elapsed-ms requested)}))
      (loop [attempt 1]
        (let [quiescence (wait-for-indexing-quiescence! node)
              source-watermark (node-watermark node)
              source-generation (memory-projection-generation node)
              selected+
              (fxt/safe-q
               node
               (list '->
                     '(from :hyperedges [xt/id hx/type])
                     (list 'where (list '= 'hx/type :memory/assert))
                     (list 'return 'xt/id)
                     (list 'order-by {:val 'xt/id :dir :asc})
                     (list 'limit
                           (inc max-memory-projection-index-components))))]
          (println "[memory-projection]"
                   (pr-str {:operation-id operation-id :stage :selected
                            :attempt attempt :quiescence-wait-ms (:waited-ms quiescence)
                            :selected-count (count selected+) :elapsed-ms (elapsed-ms started)}))
          (when (> (count selected+) max-memory-projection-index-components)
            (throw (gates/layered-error
                    0 :memory-projection-index-bound-exceeded
                    {:maximum max-memory-projection-index-components
                     :observed-at-least (count selected+)})))
          (let [rows (hydrate-memory-components
                      node (mapv :xt/id selected+) {})
                components (mapv hydrated-row->component rows)
                _observed-watermark (node-watermark node)
                ;; Only a memory mutation invalidates the build. The global
                ;; watermark moves on every evidence append, so gating on it
                ;; livelocked: 80-250 s per hydrate, never quiet, 5 attempts.
                moved? (not= source-generation
                             (memory-projection-generation node))]
            (println "[memory-projection]"
                     (pr-str {:operation-id operation-id :stage :hydrated
                              :attempt attempt :source-moved? moved?
                              :elapsed-ms (elapsed-ms started)}))
            (when (and moved?
                       (>= attempt max-memory-projection-build-attempts))
              (throw (gates/layered-error
                      0 :memory-projection-source-moved-after-quiescence
                      {:build-attempts attempt
                       :max-build-attempts max-memory-projection-build-attempts
                       :source-generation source-generation
                       :observed-generation (memory-projection-generation node)})))
            (if moved?
              (recur (inc attempt))
              (let [prior-revision
                    (get-in @!memory-projection-indexes [node :revision] 0)
                    index
                    (build-memory-projection-index
                     (inc prior-revision) components source-watermark
                     source-generation)]
                (swap! !memory-projection-indexes assoc node index)
                {:revision (:revision index)
                 :component-count (count components)
                 :endpoint-count (count (:by-endpoint index))
                 :build-attempts attempt
                 :quiescence-wait-ms (:waited-ms quiescence)
                 :build-ms (elapsed-ms started)})))))))))

(defn refresh-memory-projection-component!
  "Point-refresh one current memory/assert component after its verified put.

  The global XTDB watermark is NOT a coherence signal here: every evidence
  append moves it, so on a live store it moves inside almost every point read.
  Falling back to a full rebuild on that (as this did until 2026-09-29) held
  the node lock for up to 18 minutes per memory write and exhausted the
  request workers. Every memory/assert writer calls this after its own
  transaction under `with-memory-projection-mutation`, so a crossing memory
  mutation re-reads its own component; the one read here is current for
  `edge-id`."
  [node edge-id]
  (if-not (contains? @!memory-projection-indexes node)
    ;; No index yet (first build in flight): flag the generation so that build
    ;; is not certified without this mutation.
    (advance-memory-projection-generation! node)
    (locking !memory-projection-indexes
      (let [row (first (hydrate-memory-components node [edge-id] {}))
            component (when (= :memory/assert (:hx/type row))
                        (hydrated-row->component row))
            observed-watermark (node-watermark node)
            projection-relevant?
            (or component
                (contains? (get-in @!memory-projection-indexes
                                   [node :components-by-id])
                           edge-id))]
        (when projection-relevant?
          (let [source-generation
                (advance-memory-projection-generation! node)]
            (swap! !memory-projection-indexes
                   update node
                   (fn [{:keys [revision components-by-id]}]
                     (build-memory-projection-index
                      (inc revision)
                      (cond-> (dissoc components-by-id edge-id)
                        component (assoc edge-id component))
                      observed-watermark
                      source-generation))))))))
  nil)

(defn refresh-memory-projection-component-from-docs!
  "Point-refresh a newly committed memory/assert component from the exact
  documents submitted in the same transaction.

  The caller must hold `with-memory-projection-mutation` across the transaction
  and this refresh. Unlike the generic refresh above, this path does not read
  the two documents back from XTDB after the caller has already verified them."
  [node hyperedge-doc evidence-doc]
  (locking !memory-projection-indexes
    (when (contains? @!memory-projection-indexes node)
      (let [edge-id (:xt/id hyperedge-doc)
            evidence-id (:xt/id evidence-doc)
            memory-id (get-in hyperedge-doc [:hx/props :roles :entry])
            component
            (when (and (= :memory/assert (:hx/type hyperedge-doc))
                       (= evidence-id memory-id))
              (hydrated-row->component
               {:hyperedge-id edge-id
                :hx/type (:hx/type hyperedge-doc)
                :hx/endpoints (:hx/endpoints hyperedge-doc)
                :hx/props (:hx/props hyperedge-doc)
                :memory-id memory-id
                :evidence/id (:evidence/id evidence-doc)
                :evidence/type (:evidence/type evidence-doc)
                :evidence/claim-type (:evidence/claim-type evidence-doc)
                :evidence/author (:evidence/author evidence-doc)
                :evidence/session-id (:evidence/session-id evidence-doc)
                :evidence/body (:evidence/body evidence-doc)}))
            source-watermark (node-watermark node)
            source-generation (advance-memory-projection-generation! node)]
        (swap! !memory-projection-indexes
               update node
               (fn [{:keys [revision components-by-id]}]
                 (build-memory-projection-index
                  (inc revision)
                  (cond-> (dissoc components-by-id edge-id)
                    component (assoc edge-id component))
                  source-watermark
                  source-generation))))))
  nil)

(defn- current-memory-projection-index
  [node]
  (locking !memory-projection-indexes
    (when-not (= (memory-projection-generation node)
                 (get-in @!memory-projection-indexes
                         [node :source-generation]))
      (initialize-memory-projection! node))
    (get @!memory-projection-indexes node)))

(defn memory-projection-snapshot
  "Built/current status of the memory projection for /health (futon1b-sidecars).
  Reads the two atoms only: takes no lock and never builds."
  []
  (let [idx @!memory-projection-indexes
        gens @!memory-projection-generations]
    {:built? (boolean (seq idx))
     :current? (boolean (and (seq idx)
                             (every? (fn [[node m]]
                                       (= (get gens node 0) (:source-generation m)))
                                     idx)))
     :generations (vec (vals gens))}))

(defn- validate-memory-projection-request
  [{:keys [endpoints limit]}]
  (let [endpoints (vec (distinct endpoints))
        endpoint-count (count endpoints)]
    (when-not (and (pos? endpoint-count)
                   (<= endpoint-count max-memory-projection-endpoints)
                   (every? #(and (string? %) (not (str/blank? %))) endpoints))
      (throw (gates/layered-error
              4 :invalid-memory-projection-endpoints
              {:minimum 1
               :maximum max-memory-projection-endpoints
               :provided endpoint-count})))
    (when-not (and (int? limit)
                   (pos? limit)
                   (<= limit max-memory-projection-limit))
      (throw (gates/layered-error
              4 :invalid-memory-projection-limit
              {:minimum 1
               :maximum max-memory-projection-limit
               :provided limit})))
    endpoints))

(defn- memory-projection-components-uncached
  "Resolve several memory endpoints through one bounded membership scan.

  The response carries compact edge/entry components rather than duplicating
  the shared memory contract in Futon1b. Futon3c validates and projects these
  components with futon2.aif.memory-contract/compact-memory. Every requested
  endpoint gets a deterministic group; distinct edges and evidence entries are
  hydrated once per request."
  [node {:keys [endpoints limit valid-as-of system-as-of]}]
  (let [started (System/nanoTime)
        endpoints (validate-memory-projection-request
                   {:endpoints endpoints :limit limit})
        endpoint-count (count endpoints)
        temporal {:valid-as-of valid-as-of :system-as-of system-as-of}
        raw-limit (* endpoint-count limit)
        selection-start (System/nanoTime)
        endpoint-params (mapv #(symbol (str "p-ep" %)) (range endpoint-count))
        selected-rows+
        (fxt/safe-q
         node
         (temporal-pq
         temporal
         (apply fxt/pq endpoint-params
         (list '->
               (hyperedge-from '[xt/id hx/type hx/endpoints] temporal)
               (list 'unnest '{:matched-endpoint hx/endpoints})
               (list 'where
                     (list '= 'hx/type :memory/assert)
                     (any-equals 'matched-endpoint endpoint-params))
               (list 'return 'xt/id 'matched-endpoint)
               ;; A temporal scan can expose several system-time versions of
               ;; one edge. Collapse those versions before applying the
               ;; bounded-window sentinel, so the guard counts endpoint-edge
               ;; results rather than physical history rows.
               (list 'aggregate 'xt/id 'matched-endpoint)
               (list 'order-by
                     {:val 'matched-endpoint :dir :asc}
                     {:val 'xt/id :dir :asc})
               (list 'limit (inc raw-limit)))
         endpoints)))
        ;; Keep the invariant explicit at the application boundary as well:
        ;; XTDB should already have grouped these rows, but repeated identical
        ;; projections must never consume the distinct-result budget.
        selected+ (vec (distinct selected-rows+))
        selection-ms (elapsed-ms selection-start)]
      (when (> (count selected+) raw-limit)
        (throw (gates/layered-error
                4 :memory-projection-result-bound-exceeded
                {:endpoint-count endpoint-count
                 :per-endpoint-limit limit
                 :maximum raw-limit})))
      (let [selected (vec selected+)
            edge-ids (->> selected (map :xt/id) distinct vec)
            hydration-start (System/nanoTime)
            hydrated (hydrate-memory-components node edge-ids temporal)
            hydration-ms (elapsed-ms hydration-start)
            entry-ids (->> hydrated (map :memory-id) distinct vec)
            hydrated-by-id
            (into {} (map (juxt :hyperedge-id identity)) hydrated)
            projection-start (System/nanoTime)
            selected-by-endpoint (group-by :matched-endpoint selected)
            groups
            (mapv
             (fn [endpoint]
               (let [selected-rows
                     (take limit (get selected-by-endpoint endpoint []))
                     rows (into [] (keep #(get hydrated-by-id (:xt/id %)))
                     selected-rows)
                     components (mapv hydrated-row->component rows)]
                 {:endpoint endpoint
                  :components components
                  :audit {:selected-count (count rows)
                          :missing-edge-or-entry-count
                          (- (count selected-rows)
                             (count rows))}}))
             endpoints)
            projection-ms (elapsed-ms projection-start)]
        {:ok true
         :endpoints endpoints
         :limit limit
         :temporal-basis
         (cond-> {:mode (if (or valid-as-of system-as-of) :as-of :current)}
           valid-as-of (assoc :valid-as-of (str valid-as-of))
           system-as-of (assoc :system-as-of (str system-as-of)))
         :groups groups
         :audit {:selected-row-count (count selected)
                 :distinct-edge-count (count edge-ids)
                 :distinct-entry-count (count entry-ids)
                 :hydrated-component-count (count hydrated)
                 :dropped-component-count (- (count edge-ids)
                                             (count hydrated))}
         :timing {:endpoint-selection-ms selection-ms
                  :component-hydration-ms hydration-ms
                  :projection-ms projection-ms
                  :service-total-ms (elapsed-ms started)}})))

(defn memory-projection-components
  "Resolve current memory endpoints from the synchronously maintained
  projection. Explicit bitemporal reads retain the bounded XTDB path."
  [node {:keys [endpoints limit valid-as-of system-as-of] :as request}]
  (if (or valid-as-of system-as-of)
    (memory-projection-components-uncached node request)
    (let [started (System/nanoTime)
          endpoints (validate-memory-projection-request
                     {:endpoints endpoints :limit limit})
          index (current-memory-projection-index node)
          lookup-start (System/nanoTime)
          groups
          (mapv
           (fn [endpoint]
             (let [components (vec (take limit
                                         (get-in index [:by-endpoint endpoint] [])))]
               {:endpoint endpoint
                :components components
                :audit {:selected-count (count components)
                        :missing-edge-or-entry-count 0}}))
           endpoints)
          components (mapcat :components groups)
          edge-ids (set (map :hyperedge-id components))
          entry-ids (set (map #(get-in % [:entry :evidence/id]) components))
          lookup-ms (elapsed-ms lookup-start)]
      {:ok true
       :endpoints endpoints
       :limit limit
       :temporal-basis {:mode :current
                        :projection-revision (:revision index)
                        :projection-generation (:source-generation index)
                        :projection-built-at (:built-at index)}
       :groups groups
       :audit {:selected-row-count (count components)
               :distinct-edge-count (count edge-ids)
               :distinct-entry-count (count entry-ids)
               :hydrated-component-count (count edge-ids)
               :dropped-component-count 0}
       :timing {:projection-lookup-ms lookup-ms
                :service-total-ms (elapsed-ms started)}})))

;; ---------------------------------------------------------------------------
;; Census (A5) — §7. Bound-type count, no doc materialization.
;; ---------------------------------------------------------------------------

(defn census
  "P3c: the :type census answers from the sidecar's hx_node table (one row
   per hyperedge, zero-endpoint hyperedges included) when the index is
   usable and backfilled, else the full typed scan. Same response shape
   plus :hx-index when the sidecar served (as in P2/P3). Exact up to the
   checkpoint plus hook repairs, like every sidecar read."
  [node {:keys [type entity-type]}]
  (cond
    type
    (if (and (hx/reads-usable?) (hx/node-index-ready?))
      {:type type :kind :hyperedge
       :count (hx/type-count (normalize-type type))
       :hx-index {:checkpoint (hx/checkpoint)
                  :hook-failures (:hook-failures @hx/!stats)}}
      {:type type :kind :hyperedge
       :count (count (fxt/safe-q node (fxt/pq '[p-type]
                                              '(-> (from :hyperedges [xt/id hx/type])
                                                   (where (= hx/type p-type)))
                                              (normalize-type type))))})
    entity-type
    {:type entity-type :kind :entity
     :count (count (fxt/safe-q node (fxt/pq '[p-type]
                                            '(-> (from :entities [xt/id entity/type])
                                                 (where (= entity/type p-type)))
                                            (normalize-type entity-type))))}))
