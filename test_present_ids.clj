(ns test-present-ids
  "fxt/present-ids on a throwaway node: both branches (per-id at or below
  equality-hydrate-max-ids, chunked IN above it) must leave out ids that are
  absent. entities/batch rescues exactly the ids this leaves out, so an
  absent id reported present would skip the rescue of a dropped write.

  Run: clojure -M:node -m test-present-ids"
  (:require [futon1b-xt :as fxt]
            [xtdb.api :as xt]
            [xtdb.node :as xtn]))

(defn- check! [label value]
  (println (if value "PASS" "FAIL") label)
  (when-not value (throw (ex-info (str "FAIL: " label) {}))))

(defn -main [& _]
  (with-open [node (xtn/start-node)]
    (let [ids (mapv #(str "ent:present:" %) (range 120))
          stored (set (take-nth 2 ids))]
      (xt/execute-tx node (mapv (fn [id] [:put-docs :entities {:xt/id id :entity/name id}])
                                stored))
      (check! "per-id branch: 10 asked, only the stored ones come back"
              (= (set (filter stored (take 10 ids)))
                 (fxt/present-ids node :entities (take 10 ids))))
      (check! "IN branch: 120 asked, only the stored ones come back"
              (= stored (fxt/present-ids node :entities ids)))
      (check! "IN branch: all absent -> empty"
              (empty? (fxt/present-ids node :entities
                                       (mapv #(str "ent:absent:" %) (range 60)))))
      (check! "the IN branch was exercised (more ids than the crossover)"
              (> (count ids) fxt/equality-hydrate-max-ids))
      (check! "IN read fails (deadline) -> per-id fallback, still only the stored ones"
              (= stored
                 (with-redefs [fxt/timed-q (fn [& _] (throw (ex-info "query cancelled during execution" {})))]
                   (fxt/present-ids node :entities ids))))
      (println "PRESENT IDS: ALL PASS")))
  (shutdown-agents))
