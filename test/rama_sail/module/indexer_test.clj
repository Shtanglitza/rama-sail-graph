(ns rama-sail.module.indexer-test
  "Module-level tests for indexer statistics consistency, tombstone pruning,
   and namespace clearing. Appends directly to the depots (bypassing the SAIL
   adapter's per-transaction netting) to exercise microbatch-level behavior.

   Uses a shared IPC fixture with unique IRIs for test isolation. State
   visibility uses settle-polling: wait-for-microbatch-processed-count counts
   depot RECORDS (not iterations), so ad-hoc counting drifts; polling on the
   observable state is simplest for these assertions.

   NOTE on probes: $$spoc etc. hold subindexed nested structures, which cannot
   be fetched wholesale by foreign-select — probe existence with (view some?)."
  (:require [clojure.test :refer :all]
            [com.rpl.rama :as rama]
            [com.rpl.rama.path :refer [keypath view]]
            [com.rpl.rama.test :as rtest]
            [rama-sail.core :refer [RdfStorageModule]]
            [rama-sail.module.indexer :as idx]
            [rama-sail.test-helpers :as th]))

(def module-name (rama/get-module-name RdfStorageModule))

(def ^:dynamic *ipc* nil)

(defn indexer-fixture [f]
  (with-open [ipc (rtest/create-ipc)]
    (rtest/launch-module! ipc RdfStorageModule {:tasks 4 :threads 2})
    (binding [*ipc* ipc]
      (f))))

(use-fixtures :once indexer-fixture)

(defn- quiesce!
  "Wait until the indexer has applied everything appended so far, statistics
   included. Quads become visible per task before the microbatch that writes
   the statistics has finished everywhere, so polling on quads alone let
   statistics assertions (and the next test's baselines) race the indexer."
  []
  (th/wait-indexed! *ipc* module-name))

;; Each test starts from a settled indexer: baselines read at the start of a
;; test must not move because an earlier test's records are still in flight.
(use-fixtures :each (fn [f] (quiesce!) (f)))

(defn unique-iri [base]
  (str "<http://ex/" base "-" (System/nanoTime) ">"))

(defn- depot [] (rama/foreign-depot *ipc* module-name "*triple-depot"))
(defn- pstate [name] (rama/foreign-pstate *ipc* module-name name))

(defn- global-stat [k]
  (or (rama/foreign-select-one (keypath k) (pstate "$$global-stats")) 0))

(defn- subject-present? [s]
  (boolean (rama/foreign-select-one [(keypath s) (view some?)] (pstate "$$spoc"))))

(defn settle!
  "Poll until f returns truthy (up to ~15s), then allow a grace period for
   any straddled microbatch iterations to land. Returns the last value of f."
  [f]
  (quiesce!)
  (loop [i 0]
    (let [v (f)]
      (cond
        v (do (quiesce!) (f))
        (>= i 60) v
        :else (do (Thread/sleep 250) (recur (inc i)))))))

;;; ---------------------------------------------------------------------------
;;; S1: duplicate operations must not double-count statistics
;;; ---------------------------------------------------------------------------

(deftest test-duplicate-adds-count-once
  (testing "two :add appends of the same quad increment stats exactly once"
    ;; Regression: the existence check and the $$quad-tx-time write were
    ;; separated by partitioner hops, so duplicates in one microbatch each saw
    ;; 'not present' and stats were permanently double-counted.
    (let [s (unique-iri "dup-add-s")
          p (unique-iri "dup-add-p")
          o "\"dup-value\""
          c (unique-iri "dup-add-g")
          triples-before (global-stat :total-triples)
          subjects-before (global-stat :total-subjects)
          preds-before (global-stat :total-predicates)]
      (rama/foreign-append! (depot) [:add [s p o c]])
      (rama/foreign-append! (depot) [:add [s p o c]])
      (is (settle! #(some? (rama/foreign-select-one (keypath p :count)
                                                    (pstate "$$predicate-stats"))))
          "add must become visible")
      (is (= 1 (rama/foreign-select-one (keypath p :count) (pstate "$$predicate-stats")))
          "predicate :count must be 1, not 2")
      (is (= 1 (rama/foreign-select-one (keypath p :distinct-subjects) (pstate "$$predicate-stats"))))
      (is (= 1 (rama/foreign-select-one (keypath p :distinct-objects) (pstate "$$predicate-stats")))
          "the duplicate add may create the $$posc entry first; it still counts once")
      (is (= (inc triples-before) (global-stat :total-triples))
          ":total-triples must grow by exactly 1")
      (is (= (inc subjects-before) (global-stat :total-subjects))
          "S3: a brand-new subject increments :total-subjects once")
      (is (= (inc preds-before) (global-stat :total-predicates))
          "S3: a brand-new predicate increments :total-predicates once"))))

(deftest test-duplicate-dels-count-once
  (testing "two :del appends of the same quad decrement stats exactly once"
    (let [s (unique-iri "dup-del-s")
          p (unique-iri "dup-del-p")
          o "\"dup-del-value\""
          c (unique-iri "dup-del-g")]
      (rama/foreign-append! (depot) [:add [s p o c]])
      (is (settle! #(subject-present? s)))
      (let [triples-after-add (global-stat :total-triples)]
        (rama/foreign-append! (depot) [:del [s p o c]])
        (rama/foreign-append! (depot) [:del [s p o c]])
        (settle! #(not (subject-present? s)))
        (is (not (subject-present? s)) "quad deleted")
        (is (= 0 (or (rama/foreign-select-one (keypath p :count) (pstate "$$predicate-stats")) 0))
            "predicate :count must return to 0")
        (is (= 0 (rama/foreign-select-one (keypath p :distinct-subjects) (pstate "$$predicate-stats"))))
        (is (= 0 (rama/foreign-select-one (keypath p :distinct-objects) (pstate "$$predicate-stats"))))
        (is (= (dec triples-after-add) (global-stat :total-triples))
            ":total-triples must shrink by exactly 1, not 2")))))

;;; ---------------------------------------------------------------------------
;;; S2: deleting the last quad prunes empty containers
;;; ---------------------------------------------------------------------------

(deftest test-delete-prunes-empty-containers
  (testing "deleting a subject's only quad removes its entries from all indices"
    ;; Regression: empty sets/maps were left behind forever, growing the
    ;; indices without bound under churn workloads.
    (let [s (unique-iri "prune-s")
          p (unique-iri "prune-p")
          o (unique-iri "prune-o")
          c (unique-iri "prune-g")
          present? (fn [pstate-name k]
                     (boolean (rama/foreign-select-one [(keypath k) (view some?)]
                                                       (pstate pstate-name))))]
      (rama/foreign-append! (depot) [:add [s p o c]])
      (is (settle! #(subject-present? s)))
      (rama/foreign-append! (depot) [:del [s p o c]])
      (settle! #(not (subject-present? s)))
      (is (not (present? "$$spoc" s))
          "$$spoc subject entry must be pruned, not left as an empty map")
      (is (not (present? "$$posc" p)) "$$posc predicate entry must be pruned")
      (is (not (present? "$$ospc" o)) "$$ospc object entry must be pruned")
      (is (not (present? "$$cspo" c)) "$$cspo context entry must be pruned")
      (is (not (present? "$$quad-tx-time" s))
          "$$quad-tx-time subject entry must be pruned"))))

(deftest test-subject-and-predicate-vanish-decrements-totals
  (testing "S3: deleting a subject's/predicate's last triple decrements the global totals"
    (let [s (unique-iri "vanish-s")
          p (unique-iri "vanish-p")
          o "\"vanish-value\""
          c (unique-iri "vanish-g")
          subjects-before (global-stat :total-subjects)
          preds-before (global-stat :total-predicates)]
      (rama/foreign-append! (depot) [:add [s p o c]])
      (is (settle! #(subject-present? s)))
      (is (= (inc subjects-before) (global-stat :total-subjects)))
      (is (= (inc preds-before) (global-stat :total-predicates)))
      (rama/foreign-append! (depot) [:del [s p o c]])
      (settle! #(not (subject-present? s)))
      (is (= subjects-before (global-stat :total-subjects))
          "subject vanished — :total-subjects back to baseline")
      (is (= preds-before (global-stat :total-predicates))
          "predicate vanished — :total-predicates back to baseline"))))

;;; ---------------------------------------------------------------------------
;;; Occurrence counters ($$type-subject-count, $$subject-type-count) never keep
;;; a 0: a counter that reaches 0 is removed with its emptied parent map, and the
;;; add path treats nil or 0 as a first occurrence. A predicate's distinct
;;; subject/object counts follow $$spoc and $$posc.
;;; ---------------------------------------------------------------------------

(defn- has-key? [pstate-name k]
  (boolean (rama/foreign-select-one [(keypath k) (view some?)] (pstate pstate-name))))

(defn- pred-stat [p k]
  (rama/foreign-select-one (keypath p k) (pstate "$$predicate-stats")))

(defn- invoke [query-name arg]
  (rama/foreign-invoke-query (rama/foreign-query *ipc* module-name query-name) arg))

(deftest test-counters-pruned-on-last-delete-and-restored-on-readd
  (testing "the last delete removes each counter and its parent map; a re-add is a first occurrence again"
    (let [s (unique-iri "ctr-s")
          p (unique-iri "ctr-p")
          o (unique-iri "ctr-o")
          t (unique-iri "ctr-type")
          c (unique-iri "ctr-g")
          append-both! (fn [op]
                         (rama/foreign-append! (depot) [op [s p o c]])
                         (rama/foreign-append! (depot) [op [s idx/RDF-TYPE-PREDICATE t c]]))]
      (append-both! :add)
      (is (settle! #(subject-present? s)))
      (append-both! :del)
      (settle! #(not (subject-present? s)))
      (is (not (subject-present? s)) "both quads deleted")
      (is (not (has-key? "$$type-subject-count" t)) "$$type-subject-count keeps no empty map for the type")
      (is (not (has-key? "$$subject-type-count" s)) "$$subject-type-count keeps no empty map for s")
      (is (= [] (invoke "get-subjects-by-type" t)))
      (is (= [] (invoke "get-types-of-subject" s)))
      (is (= 0 (pred-stat p :count)) "the predicate's stats row stays, at 0 (known empty)")
      (is (= 0 (pred-stat p :distinct-subjects)))
      (is (= 0 (pred-stat p :distinct-objects)))

      (append-both! :add)
      (is (settle! #(subject-present? s)))
      (is (= 1 (pred-stat p :count)))
      (is (= 1 (pred-stat p :distinct-subjects)) "the re-added (p, s) is a distinct subject again")
      (is (= 1 (pred-stat p :distinct-objects)) "the re-added (p, o) is a distinct object again")
      (is (= [s] (invoke "get-subjects-by-type" t)) "the type view lists s again")
      (is (= [t] (invoke "get-types-of-subject" s)) "the subject view lists the type again"))))

(deftest test-counters-decrement-while-other-graphs-hold-the-triple
  (testing "deleting one of two graphs' copies keeps every counter at 1 and the views intact"
    (let [s (unique-iri "ctr2-s")
          p (unique-iri "ctr2-p")
          o (unique-iri "ctr2-o")
          t (unique-iri "ctr2-type")
          c1 (unique-iri "ctr2-g1")
          c2 (unique-iri "ctr2-g2")
          ctr (fn [pstate-name path] (rama/foreign-select-one path (pstate pstate-name)))]
      (doseq [c [c1 c2]]
        (rama/foreign-append! (depot) [:add [s p o c]])
        (rama/foreign-append! (depot) [:add [s idx/RDF-TYPE-PREDICATE t c]]))
      (is (settle! #(= 2 (pred-stat p :count))))
      (rama/foreign-append! (depot) [:del [s p o c1]])
      (rama/foreign-append! (depot) [:del [s idx/RDF-TYPE-PREDICATE t c1]])
      (is (settle! #(= 1 (pred-stat p :count))))
      (is (= 1 (ctr "$$type-subject-count" (keypath t s))))
      (is (= 1 (ctr "$$subject-type-count" (keypath s t))))
      (is (= 1 (pred-stat p :distinct-subjects)) "s still has a triple with p")
      (is (= 1 (pred-stat p :distinct-objects)))
      (is (= [s] (invoke "get-subjects-by-type" t)))
      (is (= [t] (invoke "get-types-of-subject" s))))))

;;; ---------------------------------------------------------------------------
;;; S4: :clear-ns must clear every partition
;;; ---------------------------------------------------------------------------

(deftest test-clear-ns-clears-all-partitions
  (testing ":clear-ns broadcast empties $$namespaces on every task"
    ;; Regression: the record landed on one task (and with a nil partition key
    ;; never reached the topology at all) so partitions kept their entries.
    (let [ns-depot (rama/foreign-depot *ipc* module-name "*namespace-depot")
          list-ns (rama/foreign-query *ipc* module-name "list-namespaces")
          prefixes (mapv #(str "p" % "-" (System/nanoTime)) (range 8))
          all-present? #(let [m (rama/foreign-invoke-query list-ns)]
                          (every? (fn [p] (contains? m p)) prefixes))
          none-present? #(let [m (rama/foreign-invoke-query list-ns)]
                           (not-any? (fn [p] (contains? m p)) prefixes))]
      (doseq [prefix prefixes]
        (rama/foreign-append! ns-depot [:set-ns prefix (str "http://ex/" prefix)]))
      (is (settle! all-present?)
          "all prefixes stored (spread across partitions)")
      (rama/foreign-append! ns-depot [:clear-ns])
      (is (settle! none-present?)
          "every partition must be cleared, not just the one the record landed on"))))

;;; ---------------------------------------------------------------------------
;;; Graph clears run in bounded slices
;;; ---------------------------------------------------------------------------
;;; A :clear-context used to delete every quad of the graph in the microbatch
;;; that carried it. Past Rama's phase timeout that microbatch fails and is
;;; retried from the start with the same data, forever: clearing a 40K-quad
;;; graph froze the indexer. Clears are now registered in $$pending-clears and
;;; applied a bounded number of quads per microbatch.

(deftest test-clear-slice
  (let [page [["s1" "p" "a"] ["s1" "p" "b"] ["s2" "p" "a"] ["s3" "p" "a"] ["s3" "q" "b"]]]
    (testing "takes whole subjects while they fit the budget"
      (is (= {:quads (subvec page 0 3) :next-cursor "s2" :exhausted? false}
             (idx/clear-slice page 10 3)))
      (is (= {:quads (subvec page 0 3) :next-cursor "s2" :exhausted? false}
             (idx/clear-slice page 10 4))
          "s3 has two quads and only one fits"))
    (testing "a subject larger than the budget is still taken, so the clear progresses"
      (is (= {:quads (subvec page 0 2) :next-cursor "s1" :exhausted? false}
             (idx/clear-slice page 10 1))))
    (testing "a short page taken whole ends the scan"
      (is (= {:quads page :next-cursor "s3" :exhausted? true}
             (idx/clear-slice page 10 100))))
    (testing "a full page may have more subjects after it"
      (is (false? (:exhausted? (idx/clear-slice page 3 100)))))
    (testing "an empty graph is done"
      (is (= {:quads [] :next-cursor "" :exhausted? true}
             (idx/clear-slice [] 10 100))))))

(deftest test-merge-pending-clear
  (is (= {:tx 5 :cursor ""} (idx/merge-pending-clear nil 5)))
  (is (= {:tx 9 :cursor ""} (idx/merge-pending-clear {:tx 5 :cursor "s7"} 9))
      "a later clear restarts the scan: quads stamped between the two may lie behind the cursor")
  (is (= {:tx 5 :cursor "s7"} (idx/merge-pending-clear {:tx 5 :cursor "s7"} 5)))
  (is (= {:tx 5 :cursor "s7"} (idx/merge-pending-clear {:tx 5 :cursor "s7"} 3))))

(defn- wait-until
  "Poll until f returns truthy or timeout-ms passes. Returns the last value of f."
  [timeout-ms f]
  (quiesce!)
  (let [deadline (+ (System/currentTimeMillis) timeout-ms)]
    (loop []
      (let [v (f)]
        (if (or v (> (System/currentTimeMillis) deadline))
          (do (quiesce!) v)
          (do (Thread/sleep 250) (recur)))))))

(defn- graph-quads [g]
  (set (rama/foreign-invoke-query (rama/foreign-query *ipc* module-name "find-triples") nil nil nil g)))

(defn- pending-clears []
  (rama/foreign-invoke-query (rama/foreign-query *ipc* module-name "pending-clear-count")))

(deftest test-clear-larger-than-budget-runs-in-slices
  ;; 7 quads per task per microbatch and 3 subjects per page: clearing this
  ;; 61-quad graph takes a dozen microbatches, each woken by the previous one.
  (with-redefs [idx/clear-quads-per-microbatch 7
                idx/clear-subjects-per-page 3]
    (let [g (unique-iri "sliced-g")
          other (unique-iri "sliced-other-g")
          p (unique-iri "sliced-p")
          subj #(str "<http://ex/sliced-s" (format "%03d" %) ">")
          ;; 40 subjects with 1-2 quads each, plus one with 10 quads (> budget)
          quads (concat (for [i (range 40), j (range (inc (mod i 2)))]
                          [(subj i) p (str "\"v" j "\"") g])
                        (for [j (range 10)] [(subj 999) p (str "\"big" j "\"") g]))
          kept [(subj 5) p "\"added after the clear\"" g]
          other-quads (for [i (range 5)] [(subj i) p "\"other\"" other])
          triples-before (global-stat :total-triples)]
      (is (= 70 (count quads)))
      (doseq [q (concat quads other-quads)]
        (rama/foreign-append! (depot) [:add q 1000]))
      (is (settle! #(= (+ triples-before 75) (global-stat :total-triples))) "load visible")

      (rama/foreign-append! (depot) [:clear-context [nil nil nil g] 2000])
      (rama/foreign-append! (depot) [:add kept 3000])
      ;; about a dozen microbatches, one slice each
      (is (wait-until 90000 #(and (zero? (pending-clears)) (= #{kept} (graph-quads g))))
          "the clear finishes and removes exactly the quads stamped at or before it")
      (is (= #{kept} (graph-quads g)))
      (is (= (set other-quads) (graph-quads other)) "another graph is untouched")
      (is (= (+ triples-before 6) (global-stat :total-triples))
          "each cleared quad is counted out exactly once")
      (is (= 6 (rama/foreign-select-one (keypath p :count) (pstate "$$predicate-stats"))))

      (testing "the indexer keeps processing after a multi-slice clear"
        (let [late [(subj 1) p "\"late\"" g]]
          (rama/foreign-append! (depot) [:add late 4000])
          (is (settle! #(= #{kept late} (graph-quads g)))))))))

(deftest test-clear-of-empty-graph-leaves-nothing-pending
  (rama/foreign-append! (depot) [:clear-context [nil nil nil (unique-iri "no-such-g")] 1000])
  (Thread/sleep 1500)
  (is (settle! #(zero? (pending-clears)))))

;;; ---------------------------------------------------------------------------
;;; Malformed depot records are dropped, not retried forever
;;; ---------------------------------------------------------------------------
;;; A record that throws in the topology fails its microbatch, which Rama
;;; retries from the start with the same data, forever. The depot accepts any
;;; object, so the indexer must not let a wrong-shaped record throw.

(deftest test-valid-depot-record
  (let [q ["<s>" "<p>" "\"o\"" "<g>"]]
    (is (idx/valid-depot-record? [:add q]))
    (is (idx/valid-depot-record? [:add q 1000]))
    (is (idx/valid-depot-record? [:del q nil]))
    (is (idx/valid-depot-record? [:clear-context [nil nil nil "<g>"] 1000]))
    (doseq [bad [nil "garbage" [] [:add] [:add nil] [:add (pop q)] [:add (conj q "<x>")]
                 [:add (assoc q 2 5)] [:add q "not-a-time"] [:add q 1000 :extra]
                 [:del (assoc q 1 nil)] [:clear-context [nil nil nil nil]]
                 [:no-such-op q] [:clear-continue ["<g>"]]]]
      (is (not (idx/valid-depot-record? bad)) (pr-str bad)))
    (testing ":config records"
      (is (idx/valid-depot-record? [:config {:commit-ops-per-microbatch 60000}]))
      (is (idx/valid-depot-record? [:config {:commit-ops-per-microbatch 1 :clear-quads-per-microbatch 5000}]))
      (doseq [bad [[:config] [:config {}] [:config nil] [:config {:no-such-option 5}]
                   [:config {:commit-ops-per-microbatch 0}] [:config {:commit-ops-per-microbatch "many"}]
                   [:config {:commit-ops-per-microbatch 5} :extra]]]
        (is (not (idx/valid-depot-record? bad)) (pr-str bad))))
    (testing ":commit records"
      (is (idx/valid-depot-record? [:commit [[:add q 1000] [:del q 1000] [:clear-context [nil nil nil "<g>"] 1000]]]))
      (doseq [bad [[:commit] [:commit nil] [:commit []] [:commit [[:add q] [:add (pop q)]]]
                   [:commit [[:commit [[:add q]]]]] [:commit [[:add q]] :extra]
                   [:commit (vec (repeat (inc idx/max-commit-ops) [:add q 1]))]]]
        (is (not (idx/valid-depot-record? bad)) (pr-str (take 2 bad)))))))

(deftest test-malformed-records-do-not-block-the-indexer
  (let [g (unique-iri "malformed-g")
        good [(unique-iri "malformed-s") (unique-iri "malformed-p") "\"ok\"" g]]
    (doseq [bad [[:add nil]
                 [:add ["<http://ex/only-s>" "<http://ex/only-p>"]]
                 [:add ["<http://ex/s>" "<http://ex/p>" 5 g]]
                 [:add ["<http://ex/s>" "<http://ex/p>" "\"o\"" g] "not-a-time"]
                 [:del ["<http://ex/s>" nil nil g]]
                 [:clear-context ["<http://ex/x>" nil nil nil]]
                 [:no-such-op ["<http://ex/s>" "<http://ex/p>" "\"o\"" g]]]]
      (rama/foreign-append! (depot) bad))
    (rama/foreign-append! (depot) [:add good])
    (is (wait-until 30000 #(= #{good} (graph-quads g)))
        "a valid record appended after malformed ones is still indexed")))

;;; ---------------------------------------------------------------------------
;;; :commit records are queued and applied in order, in bounded slices
;;; ---------------------------------------------------------------------------

(deftest test-commit-slice
  (let [ops [:a :b :c :d :e]]
    (is (= {:part [:a :b] :next-pos 2 :done? false} (idx/commit-slice ops 0 2)))
    (is (= {:part [:c :d :e] :next-pos 5 :done? true} (idx/commit-slice ops 2 10)))
    (is (= {:part [:e] :next-pos 5 :done? true} (idx/commit-slice ops 4 1)))
    (is (= {:part [] :next-pos 2 :done? false} (idx/commit-slice ops 2 0)))))

(defn- pending-commits []
  (rama/foreign-invoke-query (rama/foreign-query *ipc* module-name "pending-commit-count")))

(defn- idle? [] (and (zero? (pending-commits)) (zero? (pending-clears))))

(deftest test-commit-record-applies-all-its-ops
  (let [g (unique-iri "commit-g")
        p (unique-iri "commit-p")
        q (fn [i] [(str "<http://ex/commit-s" i ">") p (str "\"v" i "\"") g])]
    (rama/foreign-append! (depot) [:commit (vec (for [i (range 20)] [:add (q i) 1000]))])
    (is (wait-until 30000 #(= 20 (count (graph-quads g)))))
    (testing "a commit that clears the graph and adds to it: the add is stamped later and survives"
      (rama/foreign-append! (depot) [:commit [[:clear-context [nil nil nil g] 2000]
                                              [:add (q 100) 2001]
                                              [:del (q 3) 2001]]])
      (is (wait-until 30000 #(and (idle?) (= #{(q 100)} (graph-quads g))))))
    (is (= 1 (rama/foreign-select-one (keypath p :count) (pstate "$$predicate-stats"))))))

(deftest test-commits-apply-in-append-order
  ;; Commits touching the same quads must take effect in the order they were
  ;; appended: every :commit record goes to one depot partition and the queue
  ;; is drained oldest first, also across slices (budget 7 ops per microbatch).
  (with-redefs [idx/commit-ops-per-microbatch 7]
    (let [g (unique-iri "ordered-g")
          p (unique-iri "ordered-p")
          quads (vec (for [i (range 10)] [(str "<http://ex/ordered-s" i ">") p "\"v\"" g]))
          ops (fn [op tx] (mapv (fn [q] [op q tx]) quads))]
      ;; 15 rounds of add-all then delete-all, then a final add of the even ones
      (dotimes [r 15]
        (rama/foreign-append! (depot) [:commit (ops :add (+ 1000 (* 2 r)))])
        (rama/foreign-append! (depot) [:commit (ops :del (+ 1001 (* 2 r)))]))
      (rama/foreign-append! (depot) [:commit (vec (take-nth 2 (ops :add 5000)))])
      (is (wait-until 120000 #(and (idle?) (= (set (take-nth 2 quads)) (graph-quads g))))
          "final state is that of the last commit")
      (is (= (set (take-nth 2 quads)) (graph-quads g)))
      (is (= 5 (rama/foreign-select-one (keypath p :count) (pstate "$$predicate-stats")))
          "statistics match: every add and delete was applied exactly once, in order"))))

;;; ---------------------------------------------------------------------------
;;; D4: order between commits comes from the commit log, not writers' clocks
;;; ---------------------------------------------------------------------------
;;; A graph clear removes the quads stamped at or before it. The stamps used to
;;; be the committing clients' wall clocks, so two writers whose clocks
;;; disagreed got the wrong outcome although the commit log held their commits
;;; in the right order. The tx-times in these records play the writers' clocks.

(def ^:private day-ms 86400000)

(deftest test-stamp-commit-ops
  (let [q ["<s>" "<p>" "\"o\"" "<g>"]
        clear [:clear-context [nil nil nil "<g>"]]
        stamps (fn [ops clock now] (mapv #(nth % 2) (:ops (idx/stamp-commit-ops ops clock now))))]
    (testing "the writer's tx-times are replaced; ops and quads are kept"
      (is (= {:ops [[:add q 5000] [:del q 5000]] :clock 5000}
             (idx/stamp-commit-ops [[:add q 99999999] [:del q]] 0 5000))))
    (testing "the first stamp is the wall clock, or the last stamp + 1 if the clock is not past it"
      (is (= [5000] (stamps [[:add q 1]] 4999 5000)))
      (is (= [5001] (stamps [[:add q 1]] 5000 5000)) "same millisecond as the commit before")
      (is (= [7001] (stamps [[:add q 1]] 7000 5000)) "wall clock stepped back"))
    (testing "the stamp advances at each step from a clear to a quad op"
      (is (= [5000 5000 5001 5001] (stamps [clear clear [:add q 1] [:add q 1]] 0 5000)))
      (is (= [5000 5000 5001 5001 5002]
             (stamps [[:add q 9] (conj clear 8) [:add q 7] (conj clear 6) [:del q 5]] 0 5000))
          "an add before a clear shares its stamp, so the clear removes it"))
    (testing "the clock is the last stamp used, so the next commit stamps later than every op"
      (let [{:keys [clock]} (idx/stamp-commit-ops [clear [:add q 1]] 0 5000)]
        (is (= 5001 clock))
        (is (= [5002] (stamps [clear] clock 5000)))))))

(defn- quad-stamp [[s p o c]]
  (rama/foreign-select-one (keypath s p o c) (pstate "$$quad-tx-time")))

(deftest test-commit-stamps-keep-increasing-when-the-indexer-clock-does-not
  ;; The indexer's own clock can stand still or step back (clock adjustment, a
  ;; new leader on another machine); commit order must not depend on it.
  (let [g (unique-iri "clock-g")
        p (unique-iri "clock-p")
        q (fn [i] [(str "<http://ex/clock-s" i ">") p "\"v\"" g])
        started (System/currentTimeMillis)
        stamps (atom [])
        stamp! (fn [i]
                 (is (wait-until 30000 #(some? (quad-stamp (q i)))))
                 (swap! stamps conj (quad-stamp (q i))))]
    (rama/foreign-append! (depot) [:commit [[:add (q 1) 1000]]])
    (stamp! 1)
    (is (<= started (first @stamps))
        "stamped by the indexer's clock, not with the writer's tx-time")
    (with-redefs [idx/wall-clock-ms (constantly 1000)]
      (rama/foreign-append! (depot) [:commit [[:add (q 2) 1000]]])
      (stamp! 2)
      (rama/foreign-append! (depot) [:commit [[:clear-context [nil nil nil g] 1000] [:add (q 3) 1000]]])
      (stamp! 3)
      (is (wait-until 30000 #(and (idle?) (= #{(q 3)} (graph-quads g))))
          "the clear removes the earlier commits' quads and spares its own commit's add"))
    (is (apply < @stamps) "each commit is stamped later than the one before")))

(deftest test-clear-removes-quads-of-an-earlier-commit-stamped-ahead
  (let [g (unique-iri "ahead-g")
        p (unique-iri "ahead-p")
        quads (vec (for [i (range 5)] [(str "<http://ex/ahead-s" i ">") p "\"v\"" g]))
        now (System/currentTimeMillis)]
    ;; this writer's clock runs a day ahead
    (rama/foreign-append! (depot) [:commit (mapv (fn [q] [:add q (+ now day-ms)]) quads)])
    (is (wait-until 30000 #(= (set quads) (graph-quads g))))
    (rama/foreign-append! (depot) [:commit [[:clear-context [nil nil nil g] now]]])
    (is (wait-until 15000 #(and (idle?) (empty? (graph-quads g))))
        "a clear removes every quad committed before it, whatever the writers' clocks said")
    (is (zero? (or (rama/foreign-select-one (keypath p :count) (pstate "$$predicate-stats")) 0)))))

(deftest test-add-committed-after-a-clear-survives-whatever-its-stamp
  ;; The clear runs in slices (7 quads per microbatch), so it is still pending
  ;; when the later commit's add is applied, and the add's subject sorts after
  ;; every subject of the graph: the clear reaches it last.
  (with-redefs [idx/clear-quads-per-microbatch 7
                idx/clear-subjects-per-page 3]
    (let [g (unique-iri "behind-g")
          p (unique-iri "behind-p")
          old (vec (for [i (range 40)] [(format "<http://ex/behind-s%03d>" i) p "\"v\"" g]))
          late ["<http://ex/behind-s999>" p "\"added after the clear\"" g]
          now (System/currentTimeMillis)]
      (rama/foreign-append! (depot) [:commit (mapv (fn [q] [:add q now]) old)])
      (is (wait-until 30000 #(= 40 (count (graph-quads g)))))
      ;; the clearing writer's clock runs a day ahead of the adding writer's
      (rama/foreign-append! (depot) [:commit [[:clear-context [nil nil nil g] (+ now day-ms)]]])
      (rama/foreign-append! (depot) [:commit [[:add late now]]])
      (is (wait-until 60000 #(and (idle?) (= #{late} (graph-quads g))))
          "a quad committed after the clear is not removed by it")
      (is (= 1 (rama/foreign-select-one (keypath p :count) (pstate "$$predicate-stats")))))))

(deftest test-malformed-commit-is-dropped-whole
  (let [g (unique-iri "bad-commit-g")
        good [(unique-iri "bad-commit-s") (unique-iri "bad-commit-p") "\"ok\"" g]]
    (rama/foreign-append! (depot) [:commit [[:add good 1000] [:add ["<http://ex/s>" "<http://ex/p>" 5 g] 1000]]])
    (rama/foreign-append! (depot) [:add (assoc good 2 "\"marker\"")])
    (is (wait-until 30000 #(= #{(assoc good 2 "\"marker\"")} (graph-quads g)))
        "no op of a commit with a malformed op is applied; later records are")))

(deftest test-config-record-changes-the-commit-budget
  ;; Budget 3 ops per microbatch, set at runtime: a 30-op commit then needs
  ;; ten microbatches. Afterwards the default is restored for the other tests.
  (let [g (unique-iri "config-g")
        p (unique-iri "config-p")
        quads (vec (for [i (range 30)] [(str "<http://ex/config-s" i ">") p "\"v\"" g]))
        option (fn [] (rama/foreign-select-one (keypath :commit-ops-per-microbatch)
                                               (pstate "$$indexer-config") {:pkey 0}))]
    (try
      (rama-sail.core/set-indexer-option! (depot) :commit-ops-per-microbatch 3)
      (is (wait-until 30000 #(= 3 (option))) "the setting reaches the indexer")
      (rama/foreign-append! (depot) [:commit (mapv (fn [q] [:add q 1000]) quads)])
      (let [seen (loop [seen #{}]
                   (let [n (count (graph-quads g))]
                     (if (or (= 30 n) (> (count seen) 200)) (conj seen n) (do (Thread/sleep 100) (recur (conj seen n))))))]
        (is (contains? seen 30))
        (is (some #(< 0 % 30) seen) "the commit became visible in slices, so the budget applied"))
      (finally
        (rama-sail.core/set-indexer-option! (depot) :commit-ops-per-microbatch idx/commit-ops-per-microbatch)
        (wait-until 30000 #(= idx/commit-ops-per-microbatch (option)))))))

(deftest test-distinct-counts-follow-the-indexes
  (testing "adds, deletes and a graph clear in one commit (one microbatch) leave exact distinct counts"
    ;; A distinct count changes when a $$spoc s -> p or $$posc p -> o entry
    ;; appears or disappears; the changes reach the predicate's task in any
    ;; order within a microbatch. Few subjects and objects make different
    ;; quads share entries, so a -1 can arrive before a +1. Each quad appears
    ;; at most once per commit (ops of one commit run in no fixed order).
    (let [p (unique-iri "dc-p")
          gs (mapv #(unique-iri (str "dc-g" %)) (range 2))
          all-quads (vec (for [i (range 4) j (range 4) g gs]
                           [(str "<http://ex/dc-s" i ">") p (str "\"o" j "\"") g]))
          rnd (java.util.Random. 4242)
          some-of (fn [qs pct] (set (filter (fn [_] (< (.nextInt rnd 100) pct)) qs)))
          check! (fn [quads what]
                   (is (wait-until 30000 #(and (idle?) (= (count quads) (or (pred-stat p :count) 0))))
                       (str what ": :count"))
                   (is (= (count (set (map first quads))) (pred-stat p :distinct-subjects))
                       (str what ": :distinct-subjects"))
                   (is (= (count (set (map #(nth % 2) quads))) (pred-stat p :distinct-objects))
                       (str what ": :distinct-objects")))
          after1 (some-of all-quads 60)
          ;; commit 2: clear graph 0, delete some survivors, add (or re-add) some absent quads
          cleared (into #{} (remove #(= (gs 0) (nth % 3))) after1)
          dels (some-of (sort cleared) 40)
          adds (some-of (remove cleared all-quads) 50)
          after2 (into (reduce disj cleared dels) adds)]
      (rama/foreign-append! (depot) [:commit (mapv (fn [q] [:add q 1000]) (sort after1))])
      (check! after1 "after one commit of adds")
      (rama/foreign-append! (depot) [:commit (-> [[:clear-context [nil nil nil (gs 0)] 1000]]
                                                 (into (map (fn [q] [:del q 1000])) (sort dels))
                                                 (into (map (fn [q] [:add q 1000])) (shuffle (vec adds))))])
      (check! after2 "after a clear, deletes and adds in one commit")
      (is (= after2 (into (graph-quads (gs 0)) (graph-quads (gs 1))))
          "the store holds exactly the expected quads (adds into the cleared graph survive)"))))
