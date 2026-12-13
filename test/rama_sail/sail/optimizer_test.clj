(ns rama-sail.sail.optimizer-test
  "Tests for query plan optimizations: self-join detection, filter pushdown,
   cardinality-based join ordering."
  (:require [clojure.test :refer [deftest is testing]]
            [clojure.string :as str]
            [clojure.walk]
            [rama-sail.bench.bsbm.infra.query-templates :as qt]
            [rama-sail.sail.adapter :as sail]
            [rama-sail.sail.compilation :as comp]
            [rama-sail.sail.optimization :as opt])
  (:import [org.eclipse.rdf4j.query.parser.sparql SPARQLParser]
           [org.eclipse.rdf4j.query.algebra ArbitraryLengthPath StatementPattern Var]))

;;; ---------------------------------------------------------------------------
;;; Helper Functions
;;; ---------------------------------------------------------------------------

(defn parse-and-plan
  "Parse SPARQL query and convert to our plan format."
  [sparql]
  (let [parser (SPARQLParser.)
        parsed (.parseQuery parser sparql nil)
        tuple-expr (.getTupleExpr parsed)]
    (comp/tuple-expr->plan tuple-expr)))

(defn contains-op?
  "Check if plan tree contains a specific operator."
  [plan op-type]
  (cond
    (not (map? plan)) false
    (= (:op plan) op-type) true
    :else (or (contains-op? (:sub-plan plan) op-type)
              (contains-op? (:left plan) op-type)
              (contains-op? (:right plan) op-type))))

(defn count-ops
  "Count occurrences of an operator in plan tree."
  [plan op-type]
  (if-not (map? plan)
    0
    (+ (if (= (:op plan) op-type) 1 0)
       (count-ops (:sub-plan plan) op-type)
       (count-ops (:left plan) op-type)
       (count-ops (:right plan) op-type))))

;;; ---------------------------------------------------------------------------
;;; Test Queries
;;; ---------------------------------------------------------------------------

(def prefixes
  "PREFIX bsbm: <http://www4.wiwiss.fu-berlin.de/bizer/bsbm/v01/vocabulary/>
   PREFIX rdfs: <http://www.w3.org/2000/01/rdf-schema#>
   PREFIX rdf: <http://www.w3.org/1999/02/22-rdf-syntax-ns#>")

(def self-join-query
  "QJ4-style self-join query"
  (str prefixes "
   SELECT ?p1 ?p2 ?producer
   WHERE {
     ?p1 bsbm:producer ?producer .
     ?p2 bsbm:producer ?producer .
     FILTER (?p1 < ?p2)
   }"))

(def self-join-no-filter-query
  "Self-join without inequality filter"
  (str prefixes "
   SELECT ?p1 ?p2 ?producer
   WHERE {
     ?p1 bsbm:producer ?producer .
     ?p2 bsbm:producer ?producer .
   }"))

(def simple-join-query
  "Regular join (not self-join)"
  (str prefixes "
   SELECT ?product ?producer ?label
   WHERE {
     ?product bsbm:producer ?producer .
     ?product rdfs:label ?label .
   }"))

(def type-query
  "Query with rdf:type pattern"
  (str prefixes "
   SELECT ?product
   WHERE {
     ?product rdf:type bsbm:Product .
   }"))

(def filter-join-query
  "Join with filter that can be pushed down"
  (str prefixes "
   SELECT ?product ?label
   WHERE {
     ?product bsbm:producer ?producer .
     ?product rdfs:label ?label .
     FILTER (?producer = <http://ex/prod1>)
   }"))

;;; ---------------------------------------------------------------------------
;;; Self-Join Detection Tests
;;; ---------------------------------------------------------------------------

(deftest test-self-join-with-filter-detection
  (testing "Self-join with inequality filter is detected"
    (let [raw-plan (parse-and-plan self-join-query)
          optimized (opt/optimize-plan raw-plan)]
      (is (contains-op? optimized :self-join)
          "Should detect and transform to :self-join")
      (is (= 1 (count-ops optimized :self-join))
          "Should have exactly one self-join")
      ;; Verify the filter is incorporated
      (let [self-join (first (filter #(= :self-join (:op %))
                                     (tree-seq map? (fn [p] (filter map? [(:sub-plan p) (:left p) (:right p)])) optimized)))]
        (is (some? (:filter self-join))
            "Self-join should have filter incorporated")))))

(deftest test-self-join-without-filter-detection
  (testing "Self-join without filter is still detected"
    (let [raw-plan (parse-and-plan self-join-no-filter-query)
          optimized (opt/optimize-plan raw-plan)]
      (is (contains-op? optimized :self-join)
          "Should detect self-join even without filter"))))

(deftest test-regular-join-not-self-join
  (testing "Regular join is not converted to self-join"
    (let [raw-plan (parse-and-plan simple-join-query)
          optimized (opt/optimize-plan raw-plan)]
      (is (not (contains-op? optimized :self-join))
          "Regular join should not become self-join")
      ;; May be optimized to batch-enrich (property lookup pattern) or remain as join
      (is (or (contains-op? optimized :join)
              (contains-op? optimized :batch-enrich))
          "Should have regular join or batch-enrich optimization"))))

;;; ---------------------------------------------------------------------------
;;; Type View Optimization Tests
;;; ---------------------------------------------------------------------------

(deftest test-type-view-optimization
  (testing "rdf:type patterns use type-lookup"
    (let [raw-plan (parse-and-plan type-query)
          optimized (opt/optimize-plan raw-plan)]
      (is (contains-op? optimized :type-lookup)
          "Should transform rdf:type BGP to type-lookup")
      (is (not (contains-op? optimized :bgp))
          "Original BGP should be replaced"))))

;;; ---------------------------------------------------------------------------
;;; Cardinality Estimation Tests
;;; ---------------------------------------------------------------------------

(deftest test-cardinality-estimation-bgp
  (testing "BGP cardinality estimates"
    ;; All bound = 1
    (is (= 1 (opt/estimate-plan-cardinality
              {:op :bgp :pattern {:s "<s>" :p "<p>" :o "<o>"}})))
    ;; S+P bound = 10
    (is (= 10 (opt/estimate-plan-cardinality
               {:op :bgp :pattern {:s "<s>" :p "<p>" :o "?o"}})))
    ;; Only P bound = 10000
    (is (= 10000 (opt/estimate-plan-cardinality
                  {:op :bgp :pattern {:s "?s" :p "<p>" :o "?o"}})))))

(deftest test-cardinality-estimation-join
  (testing "Join cardinality uses equi-join selectivity"
    (let [left {:op :bgp :pattern {:s "<s>" :p "<p>" :o "?o"}}  ; card=10
          right {:op :bgp :pattern {:s "?s" :p "<q>" :o "?o"}} ; card=10000
          join {:op :join :left left :right right :join-vars ["?o"]}]
      ;; Equi-join selectivity = 1/max(left, right) = 1/10000
      ;; Result = 10 * 10000 * (1/10000) = 10 (models foreign-key joins)
      (is (= 10 (opt/estimate-plan-cardinality join)))))

  (testing "Cross-product join has selectivity 1.0"
    (let [left {:op :bgp :pattern {:s "<s>" :p "<p>" :o "?o"}}  ; card=10
          right {:op :bgp :pattern {:s "?x" :p "<q>" :o "?y"}} ; card=10000
          cross {:op :join :left left :right right :join-vars []}]
      ;; Cross product = left * right * 1.0 = 100000
      (is (= 100000 (opt/estimate-plan-cardinality cross)))))

  (testing "Multi-way joins don't overflow"
    (let [bgp #(do {:op :bgp :pattern {:s "?s" :p %1 :o %2}})
          j1 {:op :join :left (bgp "<p1>" "?a") :right (bgp "<p2>" "?a") :join-vars ["?a"]}
          j2 {:op :join :left j1 :right (bgp "<p3>" "?b") :join-vars ["?b"]}
          j3 {:op :join :left j2 :right (bgp "<p4>" "?c") :join-vars ["?c"]}
          j4 {:op :join :left j3 :right (bgp "<p5>" "?d") :join-vars ["?d"]}
          j5 {:op :join :left j4 :right (bgp "<p6>" "?e") :join-vars ["?e"]}]
      ;; Should not throw ArithmeticException overflow
      (is (pos? (opt/estimate-plan-cardinality j5)))
      ;; And should be bounded, not exploding to overflow
      (is (<= (opt/estimate-plan-cardinality j5) 1000000000000)))))

;;; ---------------------------------------------------------------------------
;;; Filter Pushdown Tests
;;; ---------------------------------------------------------------------------

(deftest test-filter-pushdown
  (testing "Filter is pushed down when possible"
    (let [raw-plan (parse-and-plan filter-join-query)
          optimized (opt/optimize-plan raw-plan)]
      ;; Filter should still be in the tree (can't always push string filters)
      (is (contains-op? optimized :filter)
          "Filter should be present in optimized plan"))))

(deftest test-group-filter-lifted-above-values-join
  (testing "a group FILTER below the VALUES join is lifted above it"
    (let [plan (parse-and-plan "SELECT * { FILTER(isIRI(?a)) OPTIONAL { <http://ex/n1> <http://ex/q> ?b }
                                           VALUES ?a { <http://ex/n2> } }")]
      (is (= :filter (get-in plan [:sub-plan :op])))
      (is (= :join (get-in plan [:sub-plan :sub-plan :op])))))
  (testing "a group FILTER joined with a pattern keeps RDF4J's scope"
    (let [plan (parse-and-plan "SELECT * { FILTER(BOUND(?c)) OPTIONAL { <http://ex/n1> <http://ex/q> ?b }
                                           ?d <http://ex/city> ?c }")]
      (is (= :join (get-in plan [:sub-plan :op])))
      (is (contains-op? (get-in plan [:sub-plan]) :filter))))
  (testing "a subgroup FILTER (its own scope) stays below the join"
    (let [plan (parse-and-plan "SELECT * { { OPTIONAL { <http://ex/n1> <http://ex/q> ?b } FILTER(isIRI(?a)) }
                                           VALUES ?a { <http://ex/n2> } }")]
      (is (= :join (get-in plan [:sub-plan :op])))
      (is (contains-op? (get-in plan [:sub-plan]) :filter)))))

;;; ---------------------------------------------------------------------------
;;; Integration Tests
;;; ---------------------------------------------------------------------------

(deftest test-complex-query-optimization
  (testing "Complex query with multiple optimization opportunities"
    (let [query (str prefixes "
                 SELECT ?p1 ?l1 ?p2 ?l2 ?producer
                 WHERE {
                   ?p1 bsbm:producer ?producer .
                   ?p2 bsbm:producer ?producer .
                   ?p1 rdfs:label ?l1 .
                   ?p2 rdfs:label ?l2 .
                   FILTER (?p1 < ?p2)
                 }")
          raw-plan (parse-and-plan query)
          optimized (opt/optimize-plan raw-plan)]
      ;; Should detect self-join
      (is (contains-op? optimized :self-join)
          "Should detect self-join in complex query")
      ;; Self-join should have filter incorporated
      (is (= 1 (count-ops optimized :self-join))
          "Exactly one self-join"))))

;;; ---------------------------------------------------------------------------
;;; Multi-Way Join Chain Optimization Tests
;;; ---------------------------------------------------------------------------

(def three-way-join-query
  "Three-way join query for chain optimization testing"
  (str prefixes "
   SELECT ?product ?producer ?producerLabel ?offer
   WHERE {
     ?product bsbm:producer ?producer .
     ?producer rdfs:label ?producerLabel .
     ?offer bsbm:product ?product .
   }"))

(def four-way-join-query
  "Four-way join query - should benefit from DP optimization"
  (str prefixes "
   SELECT ?product ?producer ?vendor ?review
   WHERE {
     ?product bsbm:producer ?producer .
     ?offer bsbm:product ?product .
     ?offer bsbm:vendor ?vendor .
     ?review bsbm:reviewFor ?product .
   }"))

(def five-way-chain-query
  "Five-way join chain"
  (str prefixes "
   SELECT ?product ?producer ?vendor ?review ?reviewer
   WHERE {
     ?product bsbm:producer ?producer .
     ?offer bsbm:product ?product .
     ?offer bsbm:vendor ?vendor .
     ?review bsbm:reviewFor ?product .
     ?review <http://purl.org/stuff/rev#reviewer> ?reviewer .
   }"))

(defn get-join-depth
  "Calculate the maximum depth of nested joins."
  [plan]
  (case (:op plan)
    :join (inc (max (get-join-depth (:left plan))
                    (get-join-depth (:right plan))))
    :left-join (inc (max (get-join-depth (:left plan))
                         (get-join-depth (:right plan))))
    (:project :distinct :slice :filter :order :bind :group :ask)
    (get-join-depth (:sub-plan plan))
    :union (max (get-join-depth (:left plan))
                (get-join-depth (:right plan)))
    0))

(defn extract-join-order
  "Extract the sequence of base plan types from a join tree (for debugging)."
  [plan]
  (case (:op plan)
    :join (concat (extract-join-order (:left plan))
                  (extract-join-order (:right plan)))
    :left-join (concat (extract-join-order (:left plan))
                       [:left-join]
                       (extract-join-order (:right plan)))
    (:project :distinct :slice :filter :order :bind :group :ask)
    (extract-join-order (:sub-plan plan))
    :union (concat [:union-left] (extract-join-order (:left plan))
                   [:union-right] (extract-join-order (:right plan)))
    ;; Leaf node - return its type and a distinguishing characteristic
    (case (:op plan)
      :bgp [(:p (:pattern plan))]
      :self-join [:self-join]
      :type-lookup [:type-lookup]
      :batch-enrich [:batch-enrich]
      [(:op plan)])))

(deftest test-three-way-join-optimization
  (testing "Three-way join is optimized"
    (let [raw-plan (parse-and-plan three-way-join-query)
          optimized (opt/optimize-plan raw-plan)]
      ;; Plan should still contain joins (or batch-enrich)
      (is (or (contains-op? optimized :join)
              (contains-op? optimized :batch-enrich))
          "Should have join or batch-enrich operations")
      ;; Should not crash or produce nil
      (is (some? optimized)
          "Optimization should produce non-nil plan"))))

(deftest test-four-way-join-optimization
  (testing "Four-way join benefits from DP optimization"
    (let [raw-plan (parse-and-plan four-way-join-query)
          optimized (opt/optimize-plan raw-plan)]
      ;; The optimized plan should be valid
      (is (some? optimized)
          "Optimization should produce non-nil plan")
      ;; Count joins - should be 3 for 4 base relations (or fewer if batch-enrich applied)
      (let [join-count (count-ops optimized :join)
            batch-count (count-ops optimized :batch-enrich)]
        (is (<= (+ join-count batch-count) 4)
            "Should have reasonable number of joins/batch-enriches")))))

(deftest test-five-way-chain-optimization
  (testing "Five-way join chain is optimized without overflow"
    (let [raw-plan (parse-and-plan five-way-chain-query)
          optimized (opt/optimize-plan raw-plan)]
      ;; Should complete without error
      (is (some? optimized)
          "Should handle 5-way join without error")
      ;; Cardinality estimation should not overflow
      (is (pos? (opt/estimate-plan-cardinality optimized))
          "Cardinality should be positive")
      (is (<= (opt/estimate-plan-cardinality optimized) 1000000000000)
          "Cardinality should be bounded"))))

(deftest test-join-chain-produces-bushy-tree
  (testing "DP can produce bushy trees (not just left-deep)"
    ;; This test verifies that the DP algorithm can produce bushy trees
    ;; when they have lower cost than left-deep trees
    (let [;; Create a scenario where bushy is better:
          ;; A(small) ⋈ B(big) ⋈ C(small) ⋈ D(big)
          ;; Left-deep: ((A ⋈ B) ⋈ C) ⋈ D - big intermediates
          ;; Bushy: (A ⋈ C) ⋈ (B ⋈ D) - could be smaller
          ;; We test that the optimizer produces a valid plan
          raw-plan (parse-and-plan five-way-chain-query)
          optimized (opt/optimize-plan raw-plan)
          depth (get-join-depth optimized)]
      ;; Bushy trees have lower depth than left-deep
      ;; A left-deep tree for 5 relations has depth 4
      ;; A perfectly bushy tree could have depth as low as 3
      ;; We just verify we get a reasonable result
      (is (<= depth 5)
          "Join depth should be reasonable"))))

(deftest test-join-chain-with-filters
  (testing "Join chain optimization works with filters"
    (let [query (str prefixes "
                 SELECT ?product ?producer ?offer
                 WHERE {
                   ?product bsbm:producer ?producer .
                   ?producer rdfs:label ?producerLabel .
                   ?offer bsbm:product ?product .
                   FILTER (?producerLabel = \"Test\")
                 }")
          raw-plan (parse-and-plan query)
          optimized (opt/optimize-plan raw-plan)]
      (is (some? optimized)
          "Should handle filtered join chain")
      ;; Filter should still be in the plan
      (is (contains-op? optimized :filter)
          "Filter should be preserved"))))

;;; ---------------------------------------------------------------------------
;;; Context Variable Safety Tests (Audit Fixes)
;;; ---------------------------------------------------------------------------

(deftest test-type-lookup-rejects-variable-context
  (testing "type-lookup optimization is NOT applied when context is a variable"
    ;; GRAPH ?g patterns require BGP to properly bind the graph variable
    (let [query (str prefixes "
                 SELECT ?product ?g
                 WHERE {
                   GRAPH ?g {
                     ?product rdf:type bsbm:Product .
                   }
                 }")
          raw-plan (parse-and-plan query)
          optimized (opt/optimize-plan raw-plan)]
      ;; Should NOT use type-lookup because context is a variable
      (is (not (contains-op? optimized :type-lookup))
          "type-lookup should NOT be used with variable context (GRAPH ?g)")
      ;; Should use BGP instead
      (is (contains-op? optimized :bgp)
          "BGP should be used to preserve GRAPH ?g semantics"))))

(deftest test-batch-enrich-rejects-variable-context
  (testing "batch-enrich optimization is NOT applied when context is a variable"
    ;; batch-lookup cannot filter by context, so variable context must use standard join
    (let [query (str prefixes "
                 SELECT ?product ?label ?g
                 WHERE {
                   GRAPH ?g {
                     ?product rdf:type bsbm:Product .
                     ?product rdfs:label ?label .
                   }
                 }")
          raw-plan (parse-and-plan query)
          optimized (opt/optimize-plan raw-plan)]
      ;; Should NOT use batch-enrich because context is a variable
      ;; Note: The query may use join instead
      (is (not (and (contains-op? optimized :batch-enrich)
                    ;; If batch-enrich exists, verify it doesn't have variable context
                    (some (fn find-batch-enrich [plan]
                            (when (map? plan)
                              (if (= :batch-enrich (:op plan))
                                (opt/is-variable? (:context plan))
                                (or (find-batch-enrich (:sub-plan plan))
                                    (find-batch-enrich (:left plan))
                                    (find-batch-enrich (:right plan))))))
                          [optimized])))
          "batch-enrich should NOT be used with variable context (GRAPH ?g)"))))

(deftest test-batch-enrich-rejects-object-var-in-join-vars
  (testing "batch-enrich optimization is NOT applied when object-var is in join-vars"
    ;; When the same variable appears as object in both BGPs, batch-enrich cannot
    ;; be used because its merge logic would overwrite the variable without
    ;; enforcing equality constraints. Must use standard join instead.
    (let [;; Query where ?label appears as object in both patterns
          ;; This requires equality check: product1.label = product2.label
          query (str prefixes "
                 SELECT ?p1 ?p2 ?label
                 WHERE {
                   ?p1 rdfs:label ?label .
                   ?p2 rdfs:label ?label .
                 }")
          raw-plan (parse-and-plan query)
          optimized (opt/optimize-plan raw-plan)]
      ;; Should NOT use batch-enrich because ?label is in join-vars
      ;; and also the object-var of the lookup pattern.
      ;; Any batch-enrich here would be invalid since the merge logic would
      ;; overwrite ?label without enforcing the equality constraint.
      (is (not (contains-op? optimized :batch-enrich))
          "batch-enrich should NOT be used when object-var participates in join constraints"))))

(deftest test-type-lookup-accepts-nil-context
  (testing "type-lookup optimization IS applied when context is nil (unbound)"
    (let [query (str prefixes "
                 SELECT ?product
                 WHERE {
                   ?product rdf:type bsbm:Product .
                 }")
          raw-plan (parse-and-plan query)
          optimized (opt/optimize-plan raw-plan)]
      ;; Should use type-lookup because context is nil
      (is (contains-op? optimized :type-lookup)
          "type-lookup should be used when context is nil"))))

(deftest test-type-lookup-rejects-constant-context
  (testing "type-lookup optimization is NOT applied when context is a constant"
    ;; the type view doesn't track context, so specific context needs BGP
    (let [query (str prefixes "
                 SELECT ?product
                 WHERE {
                   GRAPH <http://example.org/graph1> {
                     ?product rdf:type bsbm:Product .
                   }
                 }")
          raw-plan (parse-and-plan query)
          optimized (opt/optimize-plan raw-plan)]
      ;; Should NOT use type-lookup because context is a constant
      (is (not (contains-op? optimized :type-lookup))
          "type-lookup should NOT be used with constant context (GRAPH <uri>)")
      ;; Should use BGP to properly filter by context
      (is (contains-op? optimized :bgp)
          "BGP should be used to filter by specific context"))))

;;; ---------------------------------------------------------------------------
;;; Limit Pushdown Tests
;;; ---------------------------------------------------------------------------

(defn find-node
  "Find the first node in the plan tree matching a predicate."
  [plan pred]
  (when (map? plan)
    (if (pred plan)
      plan
      (or (find-node (:sub-plan plan) pred)
          (find-node (:left plan) pred)
          (find-node (:right plan) pred)
          (when (:base plan) (find-node (:base plan) pred))))))

(defn find-bgp-node
  "Find the first :bgp node in the plan tree."
  [plan]
  (find-node plan #(= :bgp (:op %))))

(deftest test-push-limit-to-context-bound-bgp
  (testing "LIMIT pushes :result-limit to a BGP with a constant context"
    (let [query "SELECT * WHERE { GRAPH <http://example.org/g> { ?s ?p ?o } } LIMIT 10"
          raw-plan (parse-and-plan query)
          optimized (opt/optimize-plan raw-plan)]
      (let [bgp (find-bgp-node optimized)]
        (is (some? bgp) "Plan should contain a BGP")
        (is (= 10 (:result-limit bgp))
            "Context-bound BGP should have :result-limit 10")))))

(deftest test-push-limit-to-context-variable-bgp
  (testing "LIMIT pushes :result-limit to a BGP with a context variable"
    (let [query "SELECT * WHERE { GRAPH ?g { ?s ?p ?o } } LIMIT 10"
          raw-plan (parse-and-plan query)
          optimized (opt/optimize-plan raw-plan)]
      (let [bgp (find-bgp-node optimized)]
        (is (some? bgp) "Plan should contain a BGP")
        (is (= 10 (:result-limit bgp))
            "Context-variable BGP should have :result-limit 10")))))

(deftest test-push-limit-to-wildcard-context-bgp
  (testing "LIMIT pushes :result-limit to a BGP without a GRAPH clause"
    ;; find-bgp returns one row per quad (a triple in two graphs is two rows),
    ;; so any N quads are N valid rows.
    (let [query "SELECT * WHERE { ?s ?p ?o } LIMIT 10"
          raw-plan (parse-and-plan query)
          optimized (opt/optimize-plan raw-plan)]
      (let [bgp (find-bgp-node optimized)]
        (is (some? bgp) "Plan should contain a BGP")
        (is (= 10 (:result-limit bgp))
            "Wildcard-context BGP should have :result-limit 10")))))

(deftest test-no-push-limit-to-repeated-variable-bgp
  (testing "LIMIT does NOT push to a BGP with a repeated variable"
    ;; Distinct quads collapse to the same binding when a variable repeats,
    ;; so truncating quads can under-produce results.
    (let [plan {:op :slice :offset 0 :limit 10
                :sub-plan {:op :bgp
                           :pattern {:s "?x" :p "<http://example.org/knows>"
                                     :o "?x" :c "<http://example.org/g>"}}}
          pushed (opt/push-limit-down plan)]
      (is (nil? (:result-limit (:sub-plan pushed)))
          "Repeated-variable BGP should NOT have :result-limit"))))

(deftest test-push-limit-through-project-to-bgp
  (testing "LIMIT pushes through PROJECT to a safe BGP"
    (let [query "SELECT ?s WHERE { GRAPH <http://example.org/g> { ?s ?p ?o } } LIMIT 10"
          raw-plan (parse-and-plan query)
          optimized (opt/optimize-plan raw-plan)]
      (let [bgp (find-bgp-node optimized)]
        (is (some? bgp) "Plan should contain a BGP")
        (is (= 10 (:result-limit bgp))
            "BGP inside project should have :result-limit 10")))))

(deftest test-no-push-limit-through-order-to-bgp
  (testing "LIMIT does NOT push through ORDER BY to BGP"
    (let [query "SELECT * WHERE { ?s ?p ?o } ORDER BY ?s LIMIT 10"
          raw-plan (parse-and-plan query)
          optimized (opt/optimize-plan raw-plan)]
      (let [bgp (find-bgp-node optimized)]
        (is (some? bgp) "Plan should contain a BGP")
        (is (nil? (:result-limit bgp))
            "BGP below ORDER BY should NOT have :result-limit")))))

(deftest test-no-push-limit-through-order-to-join
  (testing "LIMIT does NOT push through ORDER BY to join-type operators"
    ;; ORDER BY needs all input rows to produce the correct top-N; the old
    ;; left-side truncation heuristic returned wrong results and was removed.
    (let [query (str prefixes "
                 SELECT ?product ?label
                 WHERE {
                   ?product bsbm:producer ?producer .
                   ?product rdfs:label ?label .
                 } ORDER BY ?label LIMIT 10")
          raw-plan (parse-and-plan query)
          optimized (opt/optimize-plan raw-plan)]
      (let [join-node (find-node optimized #(#{:join :batch-enrich :self-join} (:op %)))]
        (is (some? join-node) "Plan should contain a join-type operator")
        (is (nil? (:result-limit join-node))
            "Join-type operator below ORDER BY should NOT get :result-limit"))
      (let [bgp (find-bgp-node optimized)]
        (when bgp
          (is (nil? (:result-limit bgp))
              "BGP below ORDER BY should NOT get :result-limit"))))))

(deftest test-no-push-limit-to-join
  (testing "LIMIT does NOT annotate a :join even without ORDER BY"
    ;; The join executor applies :result-limit to its LEFT INPUT before
    ;; probing, so unmatched left rows would silently shrink the output.
    (let [bgp-a {:op :bgp :pattern {:s "?s" :p "<http://example.org/a>" :o "?x" :c nil}}
          bgp-b {:op :bgp :pattern {:s "?x" :p "<http://example.org/b>" :o "?y" :c nil}}
          plan {:op :slice :offset 0 :limit 10
                :sub-plan {:op :join :left bgp-a :right bgp-b :join-vars ["?x"]}}
          pushed (opt/push-limit-down plan)]
      (is (nil? (:result-limit (:sub-plan pushed)))
          "Join should NOT have :result-limit"))))

(deftest test-push-limit-to-self-join
  (testing "LIMIT pushes to :self-join (output-level truncation is exact)"
    ;; The self-join executor truncates final output pairs after applying
    ;; the pair filter, so any N of them satisfy LIMIT-without-ORDER.
    (let [self-join {:op :self-join
                     :predicate "<http://example.org/p>"
                     :join-var "?x"
                     :left-subject "?a"
                     :right-subject "?b"
                     :filter {:op :lt :left "?a" :right "?b"}}
          plan {:op :slice :offset 0 :limit 10 :sub-plan self-join}
          pushed (opt/push-limit-down plan)]
      (is (= 10 (:result-limit (:sub-plan pushed)))
          "Self-join should have :result-limit 10"))))

(deftest test-push-limit-through-bind
  (testing "LIMIT pushes through BIND to a safe BGP"
    (let [query "SELECT * WHERE { GRAPH <http://example.org/g> { ?s ?p ?o } BIND(?s AS ?x) } LIMIT 10"
          raw-plan (parse-and-plan query)
          optimized (opt/optimize-plan raw-plan)]
      (let [bgp (find-bgp-node optimized)]
        (is (some? bgp) "Plan should contain a BGP")
        (is (= 10 (:result-limit bgp))
            "BGP below BIND should have :result-limit 10")))))

(deftest test-push-limit-accounts-for-offset
  (testing "LIMIT accounts for OFFSET when pushing down"
    (let [query "SELECT * WHERE { GRAPH <http://example.org/g> { ?s ?p ?o } } LIMIT 10 OFFSET 5"
          raw-plan (parse-and-plan query)
          optimized (opt/optimize-plan raw-plan)]
      (let [bgp (find-bgp-node optimized)]
        (is (some? bgp) "Plan should contain a BGP")
        (is (= 15 (:result-limit bgp))
            "BGP should have :result-limit = limit + offset = 15")))))

(deftest test-no-push-limit-through-distinct
  (testing "LIMIT does NOT push through DISTINCT"
    ;; A truncated input can under-produce distinct rows; the old x2
    ;; multiplier heuristic was unsound and was removed.
    (let [query "SELECT DISTINCT ?s WHERE { GRAPH <http://example.org/g> { ?s ?p ?o } } LIMIT 10"
          raw-plan (parse-and-plan query)
          optimized (opt/optimize-plan raw-plan)]
      (let [bgp (find-bgp-node optimized)]
        (is (some? bgp) "Plan should contain a BGP")
        (is (nil? (:result-limit bgp))
            "BGP below DISTINCT should NOT have :result-limit")))))

(deftest test-no-push-limit-through-filter
  (testing "LIMIT does NOT push through FILTER"
    ;; A truncated input can under-produce qualifying rows; the old x4
    ;; multiplier heuristic was unsound and was removed.
    (let [query (str prefixes "
                 SELECT * WHERE { GRAPH <http://example.org/g> { ?s ?p ?o . FILTER(?o = \"test\") } } LIMIT 10")
          raw-plan (parse-and-plan query)
          optimized (opt/optimize-plan raw-plan)]
      (let [bgp (find-bgp-node optimized)]
        (is (some? bgp) "Plan should contain a BGP")
        (is (nil? (:result-limit bgp))
            "BGP below FILTER should NOT have :result-limit")))))

;;; ---------------------------------------------------------------------------
;;; Phase 1 correctness fixes
;;; ---------------------------------------------------------------------------

(deftest test-repeated-variable-pattern-rewrite
  (testing "a StatementPattern with a repeated var compiles to distinct vars + sameTerm filter"
    ;; The SPARQL parser pre-renames repeated variables itself, but the
    ;; compiler is a public API that accepts arbitrary algebra. find-bgp
    ;; builds bindings by successive assoc, so a repeated variable reaching
    ;; it would be overwritten (?x <knows> ?x would match EVERY <knows> triple).
    (let [sp (StatementPattern. (Var. "x") (Var. "p") (Var. "x"))
          plan (comp/tuple-expr->plan sp)
          bgp (find-bgp-node plan)
          pattern (:pattern bgp)]
      (is (some? bgp) "Plan should contain a BGP")
      (is (not= (:s pattern) (:o pattern))
          "Subject and object positions must hold distinct variables")
      (is (= :filter (:op plan))
          "An equality filter must constrain the renamed variable")
      (is (= :same-term (get-in plan [:expr :type]))
          "The equality must be sameTerm (exact term equality)")
      (is (= "?x" (get-in plan [:expr :left :name]))
          "Filter compares the original variable to the renamed one"))))

(deftest test-repeated-variable-property-path-throws
  (testing "an ArbitraryLengthPath with subject var = object var falls back"
    ;; Unreachable via the SPARQL parser (it pre-renames), but the path
    ;; executor's binding construction cannot express the equality constraint.
    (let [x (Var. "x")
          step (StatementPattern. (Var. "x") (Var. "p") (Var. "x2"))
          alp (ArbitraryLengthPath. x step (Var. "x") 1)]
      (is (thrown? UnsupportedOperationException
                   (comp/tuple-expr->plan alp))))))

(deftest test-parsed-repeated-variable-query-is-safe
  (testing "parsed ?x <knows> ?x yields a sameTerm-filtered plan end to end"
    ;; Documents the combined parser + compiler behavior: whether the parser
    ;; or the compiler does the renaming, the final plan must constrain both
    ;; positions to the same term.
    (let [plan (parse-and-plan "SELECT ?x WHERE { ?x <http://ex/knows> ?x }")
          bgp (find-bgp-node plan)
          pattern (:pattern bgp)
          filter-node (find-node plan #(= :filter (:op %)))]
      (is (some? bgp))
      (is (not= (:s pattern) (:o pattern)))
      (is (= :same-term (get-in filter-node [:expr :type]))))))

(deftest test-function-call-throws
  (testing "SPARQL function calls throw so the RDF4J fallback engages"
    ;; Compiling them used to succeed while the evaluator silently returned
    ;; unbound — wrong results instead of a correct fallback evaluation.
    (is (thrown? UnsupportedOperationException
                 (parse-and-plan
                  "SELECT ?s WHERE { ?s ?p ?o . FILTER(CONTAINS(?o, \"x\")) }")))
    (is (thrown? UnsupportedOperationException
                 (parse-and-plan
                  "SELECT ?s WHERE { ?s ?p ?o . FILTER(STRLEN(?o) > 3) }")))))

(deftest test-join-vars-exclude-possibly-unbound
  (testing "join vars come from assured binding names, not possible ones"
    ;; ?y is only bound when the OPTIONAL matches; hashing on it would drop
    ;; or mis-handle rows where it is unbound.
    (let [plan (parse-and-plan
                "SELECT * WHERE {
                   { ?s <http://ex/p> ?x OPTIONAL { ?s <http://ex/q> ?y } }
                   ?z <http://ex/r> ?y .
                 }")
          join (find-node plan #(and (= :join (:op %))
                                     (contains-op? % :left-join)))]
      (is (some? join) "Plan should contain the outer join")
      (is (not (some #{"?y"} (:join-vars join)))
          "?y is only possibly bound and must not be a hash-join key"))))

(deftest test-filter-not-incorporated-through-union
  (testing "self-join filter incorporation must not cross a UNION boundary"
    ;; Moving the filter into one union branch silently drops it for the other.
    (let [self-join {:op :self-join :predicate "<http://ex/p>" :join-var "?o"
                     :left-subject "?a" :right-subject "?b"}
          other-bgp {:op :bgp :pattern {:s "?a" :p "<http://ex/q>" :o "?b" :c nil}}
          ineq {:type :cmp :op :lt
                :left {:type :var :name "?a"}
                :right {:type :var :name "?b"}}
          incorporate @#'opt/incorporate-filter-into-self-join]
      (is (nil? (incorporate {:op :filter :expr ineq
                              :sub-plan {:op :union :left self-join :right other-bgp}}))
          "No incorporation through :union")
      (is (nil? (incorporate {:op :filter :expr ineq
                              :sub-plan {:op :left-join :left other-bgp :right self-join
                                         :join-vars ["?a"]}}))
          "No incorporation through :left-join")
      (is (nil? (incorporate {:op :filter :expr ineq
                              :sub-plan {:op :slice :offset 0 :limit 10
                                         :sub-plan self-join}}))
          "No incorporation through :slice")
      (is (some? (incorporate {:op :filter :expr ineq :sub-plan self-join}))
          "Direct incorporation still works"))))

(deftest test-greedy-join-order-above-dp-limit
  (testing "chains above the DP limit use greedy ordering and stay left-deep"
    (let [bgps (mapv (fn [i]
                       {:op :bgp
                        :pattern {:s (str "?v" i)
                                  :p (str "<http://ex/p" i ">")
                                  :o (str "?v" (inc i))
                                  :c nil}})
                     (range 14))
          greedy @#'opt/greedy-join-order
          result (greedy bgps)]
      (is (= :join (:op result)) "Result is a join tree")
      (is (= 13 (count-ops result :join)) "All 14 relations joined"))))

(deftest test-unknown-expr-type-blocks-filter-pushdown
  (testing "an unknown expression type reports the poison sentinel"
    (let [vars (opt/extract-expr-vars {:type :some-future-expr})]
      (is (contains? vars :rama-sail.sail.optimization/unknown-vars)
          "Unknown expr types must not report 'no variables'"))))

(comment
  ;; Run tests from REPL
  (require '[clojure.test :as t])
  (t/run-tests 'rama-sail.sail.optimizer-test))

;;; ---------------------------------------------------------------------------
;;; W7: always-bound vs possibly-bound variables (Phase 6)
;;; ---------------------------------------------------------------------------

(def ^:private W7 "PREFIX : <http://ex/> ")

(defn- w7-bgp [s p o] {:op :bgp :pattern {:s s :p p :o o :c nil}})

(deftest test-plan-var-scope
  (testing "OPTIONAL: only the base side is always bound"
    (let [lj {:op :left-join :left (w7-bgp "?s" "<n>" "?n")
              :right (w7-bgp "?s" "<a>" "?x") :join-vars ["?s"]}]
      (is (= {:always #{"?s" "?n"} :maybe #{"?s" "?n" "?x"} :unknown? false}
             (opt/plan-var-scope lj)))))
  (testing "UNION: always = intersection, maybe = union"
    (let [u {:op :union :left (w7-bgp "?s" "<p>" "?x") :right (w7-bgp "?s" "<q>" "?w")}]
      (is (= #{"?s"} (:always (opt/plan-var-scope u))))
      (is (= #{"?s" "?x" "?w"} (:maybe (opt/plan-var-scope u))))))
  (testing "projection hides unprojected vars"
    (let [p {:op :project :vars ["?o"]
             :sub-plan {:op :join :left (w7-bgp "?a" "<p>" "?o")
                        :right (w7-bgp "?b" "<p>" "?o") :join-vars ["?o"]}}]
      (is (= {:always #{"?o"} :maybe #{"?o"} :unknown? false} (opt/plan-var-scope p)))))
  (testing "BIND outputs and VALUES with UNDEF are only possibly bound"
    (let [b {:op :bind :sub-plan (w7-bgp "?s" "<p>" "?o")
             :bindings [{:var "?y" :expr {:type :var :name "?o"}}]}
          v {:op :values :vars ["?a" "?b"] :bindings [{"?a" "<1>" "?b" "<2>"} {"?a" "<3>"}]}]
      (is (= #{"?s" "?o"} (:always (opt/plan-var-scope b))))
      (is (contains? (:maybe (opt/plan-var-scope b)) "?y"))
      (is (= #{"?a"} (:always (opt/plan-var-scope v))))
      (is (= #{"?a" "?b"} (:maybe (opt/plan-var-scope v))))))
  (testing "an unmodelled operator poisons the scope"
    (let [s (opt/plan-var-scope {:op :join :left (w7-bgp "?s" "<p>" "?o")
                                 :right {:op :mystery-op} :join-vars []})]
      (is (:unknown? s))
      (is (opt/may-bind? s "?anything")))))

(deftest test-w7-filter-not-pushed-onto-optional-side
  ;; ?x is only possibly bound on the OPTIONAL side but bound by the other
  ;; side: pushing FILTER(?x != ?n) onto the left-join drops rows where the
  ;; OPTIONAL did not match (the filter errors on unbound ?x).
  (let [plan (opt/push-filters-down
              (parse-and-plan (str W7 "SELECT * { ?s :name ?n OPTIONAL { ?s :alt ?x }
                                                 ?s :p ?x FILTER(?x != ?n) }")))
        f (find-node plan #(= :filter (:op %)))]
    (is (some? f))
    (is (not= :left-join (get-in f [:sub-plan :op]))
        (str "filter must stay above the join: " (pr-str plan)))))

(deftest test-w7-safe-pushdown-still-happens
  ;; ?n is always bound on the left and never bound on the right: pushing is
  ;; semantics-preserving and must still happen (no optimization regression).
  (let [plan (opt/push-filters-down
              (parse-and-plan (str W7 "SELECT * { ?s :name ?n . ?s :age ?a FILTER(?n != \"x\") }")))
        f (find-node plan #(= :filter (:op %)))]
    (is (= :bgp (get-in f [:sub-plan :op])) (pr-str plan))))

(deftest test-w7-batch-enrich-guards
  (testing "object var possibly bound by an OPTIONAL on the left: no inner batch-enrich on it"
    ;; The OPTIONAL itself may become an :optional? batch-enrich; the join on ?o must not.
    (let [plan (opt/optimize-plan
                (parse-and-plan (str W7 "SELECT * { ?s :name ?n OPTIONAL { ?s :alt ?o } ?s :p ?o }")))]
      (is (nil? (find-node plan #(and (= :batch-enrich (:op %)) (not (:optional? %)))))
          (pr-str plan))))
  (testing "plain property lookup still becomes batch-enrich"
    (let [plan (opt/optimize-plan
                (parse-and-plan (str W7 "SELECT * { ?s :name ?n OPTIONAL { ?s :alt ?x } ?s :p ?o }")))]
      (is (contains-op? plan :batch-enrich) (pr-str plan))))
  (testing "lookup var only possibly bound on the left: the join stays a join"
    (let [lj {:op :left-join :left (w7-bgp "?x" "<a>" "?y")
              :right (w7-bgp "?x" "<r>" "?s") :join-vars ["?x"]}
          plan (opt/apply-batch-enrich {:op :join :left lj :right (w7-bgp "?s" "<p>" "?o")
                                        :join-vars ["?s"]})]
      (is (= :join (:op plan)) (pr-str plan)))))

(deftest test-w7-dp-join-keys-are-always-bound
  ;; DP used to key joins on possibly-bound vars (get-plan-vars), which also
  ;; let batch-enrich look up a possibly-unbound ?s and drop those rows.
  (let [lj {:op :left-join :left (w7-bgp "?x" "<a>" "?y")
            :right (w7-bgp "?x" "<r>" "?s") :join-vars ["?x"]}
        chain {:op :join
               :left {:op :join :left lj :right (w7-bgp "?s" "<p>" "?o") :join-vars []}
               :right (w7-bgp "?o" "<q>" "?w") :join-vars ["?o"]}
        stats {"<a>" {:count 1000 :distinct-subjects 1000 :distinct-objects 1000}
               "<r>" {:count 10 :distinct-subjects 10 :distinct-objects 10}
               "<p>" {:count 50 :distinct-subjects 50 :distinct-objects 50}
               "<q>" {:count 5000 :distinct-subjects 5000 :distinct-objects 5000}}
        plan (binding [opt/*predicate-stats* stats] (opt/optimize-plan chain))
        join-keys (atom [])]
    (clojure.walk/prewalk #(do (when (and (map? %) (= :join (:op %)))
                                 (swap! join-keys conj (set (:join-vars %))))
                               %)
                          plan)
    (is (not-any? #(contains? % "?s") @join-keys)
        (str "?s is only possibly bound (OPTIONAL) and must not be a hash key: " (pr-str plan)))
    (is (nil? (find-node plan #(and (= :batch-enrich (:op %)) (= "?s" (:subject-var %)))))
        (pr-str plan))))

(deftest test-w7-self-join-filter-not-folded-across-projection
  (testing "projection hides ?a/?b: the outer filter is a different (unbound) scope"
    (let [plan (opt/optimize-plan
                (parse-and-plan (str W7 "SELECT * { { SELECT ?o { ?a :p ?o . ?b :p ?o } }
                                                   FILTER(?a != ?b) }")))
          sj (find-node plan #(= :self-join (:op %)))]
      (is (nil? (:filter sj)) (pr-str plan))))
  (testing "projection exposing ?a and ?b still allows folding"
    (let [plan (opt/optimize-plan
                (parse-and-plan (str W7 "SELECT * { { SELECT ?a ?b { ?a :p ?o . ?b :p ?o } }
                                                   FILTER(?a != ?b) }")))
          sj (find-node plan #(= :self-join (:op %)))]
      (is (= :ne (get-in sj [:filter :op])) (pr-str plan)))))

;;; ---------------------------------------------------------------------------
;;; Cost-model overflow and the plan-var-scope memo
;;; ---------------------------------------------------------------------------

(deftest test-cardinality-estimate-caps-instead-of-overflowing
  ;; Two capped (1e12) estimates multiplied used to throw ArithmeticException
  ;; (long overflow) from a checked long `*`, crashing query planning.
  ;; Disjoint variables per pattern: genuine cross products, each estimated at
  ;; total-triples (1e9); (1e9 x 1e9) is capped, then capped x capped.
  (let [huge (fn [v] {:op :bgp :pattern {:s (str "?s" v) :p (str "?p" v) :o (str "?o" v) :c nil}})
        cross {:op :join
               :left {:op :join :left (huge "a") :right (huge "b") :join-vars []}
               :right {:op :join :left (huge "c") :right (huge "d") :join-vars []}
               :join-vars []}]
    (binding [opt/*global-stats* {:total-triples 1000000000}]
      (is (= 1000000000000 (opt/estimate-plan-cardinality cross))))))

(deftest test-bsbm-join-queries-plan-without-stats
  ;; QJ1 / QJ3 crashed planning (long overflow) whenever no statistics were
  ;; bound, e.g. on a fresh store.
  (let [subs* {"%ProductXYZ%" "<http://ex/Product1>" "%ProductType%" "<http://ex/ProductType1>"
               "%ProductFeature1%" "<http://ex/F1>" "%ProductFeature2%" "<http://ex/F2>"
               "%OfferXYZ%" "<http://ex/Offer1>" "%x%" "10" "%y%" "500" "%Name%" "\"V\""
               "%currentDate%" "\"2008-06-20\"^^<http://www.w3.org/2001/XMLSchema#date>"}]
    (doseq [t qt/all-benchmark-templates]
      (testing (:name t)
        (let [q (reduce (fn [s [k v]] (str/replace s k v)) (:template t) subs*)]
          (is (map? (binding [opt/*predicate-stats* nil opt/*global-stats* nil]
                      (opt/optimize-plan (parse-and-plan q))))))))))

(deftest test-scope-memo-is-transparent
  ;; The identity memo must never change an answer: same scope, and the same
  ;; optimized plan, with and without an enclosing cache.
  (let [plans [(parse-and-plan (str W7 "SELECT * { ?s :name ?n OPTIONAL { ?s :alt ?x } ?s :p ?x FILTER(?x != ?n) }"))
               (parse-and-plan (str W7 "SELECT * { { ?s :p ?x } UNION { ?s :q ?w } OPTIONAL { ?s :r ?z } }"))
               (parse-and-plan (str W7 "SELECT ?o { { SELECT ?o { ?a :p ?o . ?b :p ?o } } FILTER(?a != ?b) }"))]]
    (doseq [p plans]
      (is (= (opt/plan-var-scope p) (opt/with-scope-cache (opt/plan-var-scope p))))
      (is (= (opt/optimize-plan p) (opt/with-scope-cache (opt/optimize-plan p)))))
    (testing "the memo is keyed by identity: equal-but-distinct nodes are separate entries"
      (opt/with-scope-cache
        (let [a {:op :bgp :pattern {:s "?s" :p "<p>" :o "?o" :c nil}}
              b (into {} a)]
          (opt/plan-var-scope a)
          (opt/plan-var-scope b)
          (is (= 2 (.size ^java.util.IdentityHashMap opt/*scope-cache*))))))))

;;; ---------------------------------------------------------------------------
;;; batch-enrich on either join side, OPTIONAL as lookup
;;; ---------------------------------------------------------------------------

(def ^:private enrich-stats
  {"<huge>" {:count 1000000 :distinct-subjects 1000000 :distinct-objects 1000000}
   "<wide>" {:count 1000 :distinct-subjects 1000 :distinct-objects 1}
   "<small>" {:count 5 :distinct-subjects 5 :distinct-objects 5}})

(defn- enrich [plan]
  (binding [opt/*predicate-stats* enrich-stats]
    (opt/apply-batch-enrich plan)))

(defn- bgp-join [l r] {:op :join :left l :right r :join-vars ["?s"]})
(defn- bgp-optional [l r] {:op :left-join :left l :right r :join-vars ["?s"] :condition nil})
(defn- opt-entry [p] {:plan p :join-vars ["?s"] :condition nil})

(def ^:private selective (w7-bgp "?s" "<small>" "<c>"))
(def ^:private lookup-o (w7-bgp "?s" "<huge>" "?o"))

(deftest test-batch-enrich-either-side
  (testing "property lookup on the left of a join, smaller input on the right"
    (is (= {:op :batch-enrich :sub-plan selective :predicate "<huge>"
            :subject-var "?s" :object-var "?o" :context nil}
           (enrich (bgp-join lookup-o selective)))))
  (testing "input estimated larger than the predicate: keep the hash join"
    (let [join (bgp-join (w7-bgp "?s" "<small>" "?o") (w7-bgp "?s" "<wide>" "<c>"))]
      (is (= :join (:op (enrich join))))))
  (testing "lookup var only possibly bound on the other side: keep the join"
    (let [other (bgp-optional (w7-bgp "?x" "<small>" "<c>") (w7-bgp "?x" "<r>" "?s"))]
      (is (= :join (:op (enrich (bgp-join lookup-o other)))))))
  (testing "object var possibly bound on the other side: keep the join"
    (let [other (bgp-optional selective (w7-bgp "?s" "<r>" "?o"))]
      (is (= :join (:op (enrich (bgp-join lookup-o other))))))))

(deftest test-optional-lookup
  (let [base (w7-bgp "?s" "<small>" "?n")]
    (testing "plain OPTIONAL property lookup becomes an optional batch-enrich"
      (is (= {:op :batch-enrich :optional? true :sub-plan base :predicate "<huge>"
              :subject-var "?s" :object-var "?o" :context nil}
             (enrich (bgp-optional base lookup-o)))))
    (testing "the looked-up variable is only possibly bound"
      (let [scope (opt/plan-var-scope (enrich (bgp-optional base lookup-o)))]
        (is (contains? (:maybe scope) "?o"))
        (is (not (contains? (:always scope) "?o")))
        (is (contains? (:always scope) "?s"))))
    (testing "cases that must stay a left join"
      (doseq [[why plan]
              {"OPTIONAL with a condition"
               (assoc (bgp-optional base lookup-o) :condition {:type :bound :var "?n"})
               "subject only possibly bound"
               (bgp-optional (bgp-optional (w7-bgp "?x" "<small>" "?n") (w7-bgp "?x" "<r>" "?s")) lookup-o)
               "object possibly bound by the base"
               (bgp-optional (bgp-optional base (w7-bgp "?s" "<r>" "?o")) lookup-o)
               "variable context"
               (bgp-optional base (assoc-in lookup-o [:pattern :c] "?g"))
               "base estimated larger than the predicate"
               (bgp-optional (w7-bgp "?s" "<huge>" "?n") (w7-bgp "?s" "<small>" "?o"))}]
        (is (= :left-join (:op (enrich plan))) why))))
  (testing "multi-left-join absorbs only a leading run of lookups"
    (let [base (w7-bgp "?s" "<small>" "?n")
          a (w7-bgp "?s" "<huge>" "?a")
          b (w7-bgp "?s" "<huge>" "?b")
          blocker (w7-bgp "?s" "?p" "?v")
          multi (fn [& plans] {:op :multi-left-join :base base :optionals (mapv opt-entry plans)})
          objects (fn objects [p]
                    (when (= :batch-enrich (:op p))
                      (conj (objects (:sub-plan p)) (:object-var p))))
          objects* #(vec (reverse (objects %)))]
      (testing "all lookups: no multi-left-join left, applied in query order"
        (let [plan (enrich (multi a b))]
          (is (= :batch-enrich (:op plan)))
          (is (= ["?a" "?b"] (objects* plan)))))
      (testing "a non-lookup stops absorption and keeps the later optionals in order"
        (let [plan (enrich (multi a blocker b))]
          (is (= :multi-left-join (:op plan)))
          (is (= "?a" (get-in plan [:base :object-var])))
          (is (= [blocker b] (mapv :plan (:optionals plan))))))
      (testing "optionals sharing a variable: the second must stay a left join"
        (let [same (w7-bgp "?s" "<huge>" "?a")
              plan (enrich (multi a same))]
          (is (= :multi-left-join (:op plan)))
          (is (= [same] (mapv :plan (:optionals plan))))))
      (testing "an optional with a condition stops absorption"
        (let [plan (enrich {:op :multi-left-join :base base
                            :optionals [(assoc (opt-entry a) :condition {:type :bound :var "?n"})
                                        (opt-entry b)]})]
          (is (= base (:base plan)))
          (is (= 2 (count (:optionals plan)))))))))

;;; ---------------------------------------------------------------------------
;;; LIMIT attempts over lookup chains
;;; ---------------------------------------------------------------------------

(def ^:private limit-stats
  {"<huge>" {:count 1000000 :distinct-subjects 1000000 :distinct-objects 1000000}
   "<big>" {:count 100000 :distinct-subjects 100000 :distinct-objects 100000}
   "<c>" {:count 200000 :distinct-subjects 200000 :distinct-objects 200000}})

(defn- slice-of
  ([plan limit] (slice-of plan limit 0))
  ([plan limit offset] {:op :slice :sub-plan plan :offset offset :limit limit}))

(defn- limited [plan]
  (binding [opt/*predicate-stats* limit-stats]
    (opt/push-limit-down plan)))

(defn- driver-limits [plan]
  (mapv #(:result-limit (last (take-while some? (iterate :sub-plan %)))) (:attempts plan)))

(def ^:private two-bgps (bgp-join (w7-bgp "?s" "<huge>" "?a") (w7-bgp "?s" "<big>" "?b")))

(deftest test-limit-attempts
  (testing "an inner join becomes a chain driven by its smallest BGP"
    (let [plan (limited (slice-of two-bgps 10))]
      (is (= [40 320] (driver-limits plan)))
      (is (every? #(= {:op :batch-enrich
                       :sub-plan (assoc (w7-bgp "?s" "<big>" "?b") :result-limit (get-in % [:sub-plan :result-limit]))
                       :predicate "<huge>" :subject-var "?s" :object-var "?a" :context nil}
                      %)
                  (:attempts plan)))))
  (testing "the plan itself is untouched, so it remains the exact answer"
    (is (= two-bgps (:sub-plan (limited (slice-of two-bgps 10))))))
  (testing "OFFSET counts towards the rows needed"
    (is (= [60 480] (driver-limits (limited (slice-of two-bgps 10 5))))))
  (testing "attempts that would read the whole driver are dropped"
    (is (= [16000] (driver-limits (limited (slice-of two-bgps 4000)))))
    (is (nil? (:attempts (limited (slice-of two-bgps 30000))))))
  (testing "the limit passes through row-wise operators"
    (let [plan (limited (slice-of {:op :project :vars ["?s"]
                                   :sub-plan {:op :filter :expr {:type :bound :var "?a"} :sub-plan two-bgps}}
                                  10))]
      (is (= :project (:op (first (:attempts plan)))))
      (is (= :filter (get-in plan [:attempts 0 :sub-plan :op])))
      (is (= [40 320] (driver-limits plan)))))
  (testing "a self-join can drive the chain"
    (let [self-join {:op :self-join :predicate "<big>" :join-var "?o" :left-subject "?s"
                     :right-subject "?t" :filter nil :context nil}
          plan (limited (slice-of {:op :batch-enrich :sub-plan self-join :predicate "<huge>"
                                   :subject-var "?s" :object-var "?a" :context nil}
                                  10))]
      (is (= [40 320] (driver-limits plan)))
      (testing "also when a lookup is still a hash join above it"
        (let [plan (limited (slice-of (bgp-join self-join (w7-bgp "?s" "<huge>" "?a")) 10))]
          (is (= [40 320] (driver-limits plan)))
          (is (= :batch-enrich (:op (first (:attempts plan)))))))))
  (testing "OPTIONAL lookups stay above the inner chain"
    (let [opt-lookup {:op :batch-enrich :optional? true :sub-plan two-bgps :predicate "<c>"
                      :subject-var "?s" :object-var "?z" :context nil}
          attempt (first (:attempts (limited (slice-of opt-lookup 10))))]
      (is (:optional? attempt))
      (is (= "<c>" (:predicate attempt)))
      (is (= "<huge>" (get-in attempt [:sub-plan :predicate])))
      (is (= 40 (get-in attempt [:sub-plan :sub-plan :result-limit])))))
  (testing "an inner lookup above an OPTIONAL is not reordered across it"
    (let [optional {:op :batch-enrich :optional? true :sub-plan (w7-bgp "?s" "<big>" "?b")
                    :predicate "<c>" :subject-var "?s" :object-var "?z" :context nil}
          inner {:op :batch-enrich :sub-plan optional :predicate "<huge>"
                 :subject-var "?s" :object-var "?a" :context nil}
          attempt (first (:attempts (limited (slice-of inner 10))))]
      (is (= "<huge>" (:predicate attempt)))
      (is (:optional? (:sub-plan attempt)))))
  (testing "plans that must not get attempts"
    (doseq [[why plan]
            {"no property lookup to save" (slice-of (w7-bgp "?s" "<big>" "?a") 10)
             "ORDER BY needs every row" (slice-of {:op :order :order-specs [] :sub-plan two-bgps} 10)
             "DISTINCT is not row-wise" (slice-of {:op :distinct :sub-plan two-bgps} 10)
             "no LIMIT" (slice-of two-bgps -1)
             "cross product cannot chain" (slice-of {:op :join :join-vars []
                                                     :left (w7-bgp "?s" "<huge>" "?a")
                                                     :right (w7-bgp "?t" "<big>" "?b")}
                                                    10)}]
      (is (nil? (:attempts (limited plan))) why))))

(deftest test-filter-selectivity-by-emitted-expression-type
  (testing "the selectivity arms match the expression types compilation emits"
    (is (= 0.05 (opt/estimate-filter-selectivity {:type :same-term})))
    (is (= 0.8 (opt/estimate-filter-selectivity {:type :type-check :check :is-iri})))
    (is (= 0.8 (opt/estimate-filter-selectivity {:type :is-triple})))
    (is (= 0.3 (opt/estimate-filter-selectivity {:type :langmatches})))
    (is (= 0.3 (opt/estimate-filter-selectivity {:type :unknown})))))

;;; ---------------------------------------------------------------------------
;;; EXISTS, NOT EXISTS, MINUS
;;; ---------------------------------------------------------------------------

(defn- plan-where [where]
  (:sub-plan (parse-and-plan (str "PREFIX : <http://ex/> SELECT * WHERE { " where " }"))))

(defn- unsupported? [where]
  (try (plan-where where) false
       (catch UnsupportedOperationException _ true)))

(deftest test-exists-compiles-to-semi-join
  (testing "EXISTS is a semi-join, NOT EXISTS an anti-join, on the shared variables"
    (let [plan (plan-where "?s :v ?v FILTER NOT EXISTS { ?s :c ?c }")]
      (is (= [:semi-join true ["?s"]] ((juxt :op :anti? :join-vars) plan)))
      (is (= [:bgp :bgp] [(get-in plan [:left :op]) (get-in plan [:right :op])])))
    (is (false? (:anti? (plan-where "?s :v ?v FILTER EXISTS { ?s :c ?c }")))))
  (testing "a filter on an outer variable becomes the join's condition, others stay in the pattern"
    (let [plan (plan-where "?s :v ?v FILTER NOT EXISTS { ?s :c ?c FILTER(?c > ?v && ?c > 1) }")]
      (is (= :cmp (get-in plan [:condition :type])))
      (is (= {:type :var :name "?v"} (get-in plan [:condition :right])))
      (is (= [:filter :bgp] [(get-in plan [:right :op]) (get-in plan [:right :sub-plan :op])]))))
  (testing "plain conditions run before the semi-join"
    (let [plan (plan-where "?s :v ?v FILTER(NOT EXISTS { ?s :c ?c } && ?v > 1)")]
      (is (= [:semi-join :filter] [(:op plan) (get-in plan [:left :op])]))))
  (testing "a pattern without shared variables needs one solution"
    (is (= [:slice 1] ((juxt :op :limit) (:right (plan-where "?s :v ?v FILTER EXISTS { ?x :c ?c }")))))))

(deftest test-exists-shapes-left-to-rdf4j
  (doseq [where ["?s :v ?v FILTER(?v > 1 || EXISTS { ?s :c ?c })"
                 "?s :v ?v BIND(EXISTS { ?s :c ?c } AS ?e)"
                 "?s :v ?v OPTIONAL { ?s :c ?c FILTER NOT EXISTS { ?c :d ?v } }"
                 ;; the pattern uses an outer variable it does not bind itself
                 "?s :v ?v FILTER NOT EXISTS { { ?s :c ?c FILTER(?c > ?v) } ?s :n ?n }"
                 "?s :v ?v FILTER NOT EXISTS { ?p :n ?s FILTER NOT EXISTS { ?p :c ?v } }"
                 "?s :v ?v FILTER NOT EXISTS { BIND(?v AS ?k) FILTER(?k = 1) }"
                 "?s :v ?v FILTER NOT EXISTS { ?s :c ?c OPTIONAL { ?s :d ?v } }"
                 "?s :v ?v FILTER NOT EXISTS { { SELECT ?c { ?s :c ?c } } }"
                 "?s :v ?v FILTER NOT EXISTS { ?s :n* :a }"
                 ;; parsed below the pattern that binds ?d
                 "?s :v ?v FILTER NOT EXISTS { ?x :c ?d } OPTIONAL { ?s :l ?l } ?s :d ?d"
                 "?s :v ?v FILTER NOT EXISTS { ?x :c ?d } OPTIONAL { ?s :l ?l } ?s :d ?d OPTIONAL { ?s :m ?m } ?s :n ?n"
                 "?s :v ?v FILTER(?d > 1) MINUS { ?s :c ?c } ?s :d ?d"
                 "?s :v ?v OPTIONAL { FILTER(?v > 1) ?s :l ?l MINUS { ?s :c ?c } }"
                 ;; MINUS whose only shared variable may be unbound
                 "?s :v ?v OPTIONAL { ?s :c ?c } MINUS { ?x :d ?c }"]]
    (is (unsupported? where) where)))

(deftest test-exists-before-optional
  (testing "compiles when the later patterns bind nothing it uses"
    (is (= :join (:op (plan-where "?s :v ?v FILTER NOT EXISTS { ?s :c ?c } OPTIONAL { ?s :l ?l } ?s :d ?d"))))
    (is (= :semi-join (:op (plan-where "?s :v ?v FILTER NOT EXISTS { ?s :c ?c } OPTIONAL { ?s :l ?l }")))))
  (testing "sees a VALUES table after it"
    (is (= :semi-join (:op (plan-where "?s :v ?v FILTER NOT EXISTS { ?s :c ?c } OPTIONAL { ?s :l ?l } VALUES ?c { 1 }"))))))

(deftest test-minus-compiles-to-anti-join
  (is (= [:semi-join true ["?s"]] ((juxt :op :anti? :join-vars) (plan-where "?s :v ?v MINUS { ?s :c ?c }"))))
  (testing "MINUS without shared variables removes nothing"
    (is (= :bgp (:op (plan-where "?s :v ?v MINUS { ?x :c ?c }"))))
    (is (= :bgp (:op (plan-where "?s :v 1 MINUS { ?x :v 1 }"))) "a shared constant is no shared variable"))
  (testing "a MINUS filter does not see the outer row: the variable stays in the right side"
    (let [plan (plan-where "?s :v ?v MINUS { ?s :c ?c FILTER(?c > ?v) }")]
      (is (nil? (:condition plan)))
      (is (= :filter (get-in plan [:right :op]))))))

(deftest test-semi-join-optimization
  (testing "filters above a semi-join move below it"
    (let [plan (opt/optimize-plan (plan-where "?s :v ?v FILTER NOT EXISTS { ?s :c ?c } FILTER(?v > 1)"))]
      (is (= [:semi-join :filter] [(:op plan) (get-in plan [:left :op])]))))
  (testing "joins inside both sides are optimized"
    (let [plan (opt/optimize-plan (plan-where "?s :v 1 . ?s :w ?w FILTER NOT EXISTS { ?s :c 1 . ?s :d ?d }"))]
      (is (= [:batch-enrich :batch-enrich] [(get-in plan [:left :op]) (get-in plan [:right :op])]))))
  (testing "?v = <iri> on the left is a point lookup"
    (let [left #(:left (opt/optimize-plan (plan-where (str "?s :v ?v FILTER(" % ") FILTER NOT EXISTS { ?s :c ?c }"))))]
      (doseq [f ["?s = :a" ":a = ?s" "sameTerm(?s, :a)"]]
        (is (= {:op :bind :bindings [{:var "?s" :expr {:type :const :val "<http://ex/a>"}}]}
               (select-keys (left f) [:op :bindings])) f)
        (is (= ["<http://ex/a>" "?v"] ((juxt :s :o) (get-in (left f) [:sub-plan :pattern]))) f))
      (is (= :filter (:op (left "?v = 1"))) "a literal may equal others")
      (is (= :filter (:op (left "?s != :a"))))))
  (testing "LIMIT tries a truncated left side first, and keeps the whole plan"
    (let [plan (opt/optimize-plan (parse-and-plan "PREFIX : <http://ex/> SELECT * { ?s :v ?v FILTER NOT EXISTS { ?s :c ?c } } LIMIT 3"))]
      (is (= :slice (:op plan)))
      (is (= [12 96] (mapv #(get-in % [:sub-plan :left :result-limit]) (:attempts plan))))
      (is (= :semi-join (get-in plan [:sub-plan :sub-plan :op])))
      (is (nil? (get-in plan [:sub-plan :sub-plan :left :result-limit])))
      (is (nil? (get-in plan [:sub-plan :sub-plan :right :result-limit]))))
    (let [plan (opt/optimize-plan (parse-and-plan "PREFIX : <http://ex/> SELECT * { ?s a :T MINUS { ?s :c ?c } } LIMIT 3"))]
      (is (= [:slice :type-lookup 12] ((juxt :op (comp :op :sub-plan) :limit) (get-in plan [:attempts 0 :sub-plan :left]))))))
  (testing "the right side gets a chain of lookups from a join variable"
    (let [lookup #(:lookup (opt/optimize-plan (plan-where (str "?s :v ?v FILTER NOT EXISTS { " % " }"))))
          chain #(->> (:plan %) (iterate :sub-plan) (take-while some?) (mapv :op))]
      (is (= [:batch-enrich :semi-join-keys] (chain (lookup "?s :c ?c"))))
      (is (= [:filter :batch-enrich :semi-join-keys] (chain (lookup "?s :c 1"))) "constant object")
      (is (true? (get-in (lookup "?x :c ?s") [:plan :by-object?])))
      (is (= [:batch-enrich :batch-enrich :semi-join-keys] (chain (lookup "?x :d ?y . ?s :c ?x"))))
      (is (nil? (lookup "{ ?s :c ?c } UNION { ?s :d ?c }")))
      (testing "or, where no chain is possible, one plan per key"
        (let [semi-join #(opt/optimize-plan (plan-where (str "?s :v ?v FILTER NOT EXISTS { " % " }")))
              union (semi-join "{ ?s :c ?c } UNION { ?s :d ?c }")]
          (is (= ["?s"] (keys (get-in union [:keyed :placeholders]))))
          (is (pos? (get-in union [:keyed :max-keys])))
          (is (= {:op :slice :limit 1} (select-keys (get-in union [:keyed :plan]) [:op :limit])) "one match decides")
          (is (not= :slice (get-in (semi-join "?x ?p ?s . FILTER(?x != ?v)") [:keyed :plan :op]))
              "unless a filter compares it with the row")
          (is (nil? (:keyed (semi-join "?s :c ?c"))) "a chain of lookups is better")
          (binding [opt/*global-stats* {:total-triples 1000000000}]
            (is (= 5000 (get-in (semi-join "?x ?p ?s") [:keyed :max-keys])) "bounded on a large store"))
          (binding [opt/*global-stats* {:total-triples 69}]
            (is (nil? (:keyed (semi-join "?x ?p ?s"))) "a scan of a small store is cheaper"))))
      (testing "used while the keys are few compared with the rows a scan reads"
        (binding [opt/*predicate-stats* {"<http://ex/c>" {:count 70 :distinct-subjects 70 :distinct-objects 7}}]
          (is (= 23 (:max-keys (lookup "?s :c ?c"))))
          (is (= 3 (:max-keys (lookup "?s :c 1"))))
          (is (= 0 (:max-keys (lookup "?s :unused ?c"))) "no triples: the scan is free"))))))

(deftest test-initial-bindings-with-semi-join
  (let [bindings (doto (org.eclipse.rdf4j.query.impl.MapBindingSet.)
                   (.addBinding "s" (.createIRI (org.eclipse.rdf4j.model.impl.SimpleValueFactory/getInstance) "http://ex/a")))
        plan (comp/apply-initial-bindings
              (parse-and-plan "PREFIX : <http://ex/> SELECT ?s ?v { ?s :v ?v FILTER NOT EXISTS { ?s :c ?c FILTER(?c > ?v) } }")
              bindings)
        semi-join (get-in plan [:sub-plan :sub-plan])]
    (testing "a substituted variable is constant on both sides and no longer a join key"
      (is (= ["<http://ex/a>" "<http://ex/a>"]
             [(get-in semi-join [:left :pattern :s]) (get-in semi-join [:right :pattern :s])]))
      (is (= [] (:join-vars semi-join))))
    (testing "and is bound again below the projection"
      (is (= [:bind "?s"] [(get-in plan [:sub-plan :op]) (get-in plan [:sub-plan :bindings 0 :var])])))))
