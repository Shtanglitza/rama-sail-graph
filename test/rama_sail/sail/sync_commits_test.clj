(ns rama-sail.sail.sync-commits-test
  "Read-your-own-writes with :sync-commits :applied, the commit barrier that
   also works on a real cluster (rama/microbatch-depot-info instead of the
   in-process test API). Every check reads right after the commit returns,
   with no wait helper, from a separate repository whose SAIL never waits."
  (:require [clojure.test :refer [deftest is testing use-fixtures]]
            [com.rpl.rama :as rama]
            [com.rpl.rama.test :as rtest]
            [rama-sail.core :as core :refer [RdfStorageModule]]
            [rama-sail.module.indexer :as idx]
            [rama-sail.sail.adapter :as sail])
  (:import (org.eclipse.rdf4j.query BindingSet TupleQueryResult)
           (org.eclipse.rdf4j.repository RepositoryConnection)
           (org.eclipse.rdf4j.repository.sail SailRepository)))

(def ^:private module-name (rama/get-module-name RdfStorageModule))

(def ^:dynamic *ipc* nil)
(def ^:dynamic *writer* nil) ; :sync-commits :applied
(def ^:dynamic *reader* nil) ; :sync-commits false

(defn- repo ^SailRepository [ipc opts]
  (doto (SailRepository. (sail/create-rama-sail ipc module-name opts)) (.init)))

(defn- fixture [f]
  (with-open [ipc (rtest/create-ipc)]
    (rtest/launch-module! ipc RdfStorageModule {:tasks 4 :threads 2})
    (let [writer (repo ipc {:sync-commits :applied :commit-chunk-size 100})
          reader (repo ipc {:sync-commits false})]
      (try
        (binding [*ipc* ipc *writer* writer *reader* reader]
          (f))
        (finally
          (.shutDown writer)
          (.shutDown reader))))))

(use-fixtures :once fixture)

(defn- unique-graph [] (str "http://ex.org/g-" (System/nanoTime)))

(defn- update! [^SailRepository r ^String sparql]
  (with-open [^RepositoryConnection c (.getConnection r)]
    (.execute (.prepareUpdate c sparql))))

(defn- count-in [^SailRepository r graph]
  (with-open [^RepositoryConnection c (.getConnection r)
              ^TupleQueryResult res (.evaluate (.prepareTupleQuery
                                                c (str "SELECT (COUNT(*) AS ?n) WHERE { GRAPH <" graph "> { ?s ?p ?o } }")))]
    (-> ^BindingSet (.next res) (.getValue "n") .stringValue parse-long)))

(defn- insert-sparql [graph n]
  (str "INSERT DATA { GRAPH <" graph "> { "
       (apply str (for [i (range n)] (str "<http://ex.org/s" i "> <http://ex.org/p> \"" i "\" . ")))
       "} }"))

(defn- depot [] (rama/foreign-depot *ipc* module-name "*triple-depot"))

(deftest test-update-visible-on-return
  (let [g (unique-graph)]
    (update! *writer* (insert-sparql g 3))
    (is (= 3 (count-in *reader* g)) "an INSERT is visible as soon as the update returns")
    (update! *writer* (str "DELETE DATA { GRAPH <" g "> { <http://ex.org/s0> <http://ex.org/p> \"0\" } }"))
    (is (= 2 (count-in *reader* g)) "so is a DELETE")))

(deftest test-commit-over-several-records-and-microbatches
  (testing "a commit split into 3 records (chunk size 100), applied over 5 microbatches"
    (let [g (unique-graph)]
      (core/set-indexer-option! (depot) :commit-ops-per-microbatch 50)
      (try
        (update! *writer* (insert-sparql g 250))
        (is (= 250 (count-in *reader* g)))
        (finally
          (core/set-indexer-option! (depot) :commit-ops-per-microbatch idx/commit-ops-per-microbatch))))))

(deftest test-clear-visible-on-return
  (testing "a CLEAR GRAPH applied in several slices"
    (let [g (unique-graph)]
      (update! *writer* (insert-sparql g 40))
      (is (= 40 (count-in *reader* g)) "otherwise 0 after the clear proves nothing")
      (core/set-indexer-option! (depot) :clear-quads-per-microbatch 4)
      (try
        (update! *writer* (str "CLEAR GRAPH <" g ">"))
        (is (zero? (count-in *reader* g)))
        (finally
          (core/set-indexer-option! (depot) :clear-quads-per-microbatch idx/clear-quads-per-microbatch))))))

(deftest test-namespaces-visible-on-return
  (let [prefix (str "p" (System/nanoTime))]
    (with-open [^RepositoryConnection c (.getConnection ^SailRepository *writer*)]
      (.setNamespace c prefix "http://ex.org/ns#"))
    (with-open [^RepositoryConnection c (.getConnection ^SailRepository *reader*)]
      (is (= "http://ex.org/ns#" (.getNamespace c prefix))))
    (with-open [^RepositoryConnection c (.getConnection ^SailRepository *writer*)]
      (.removeNamespace c prefix))
    (with-open [^RepositoryConnection c (.getConnection ^SailRepository *reader*)]
      (is (nil? (.getNamespace c prefix))))))

(deftest test-commit-visible-flag
  (testing "commit-visible? reads the last commit's barrier result through a RepositoryConnection"
    (with-open [^RepositoryConnection w (.getConnection *writer*)
                ^RepositoryConnection r (.getConnection *reader*)]
      (is (nil? (sail/commit-visible? w)) "no commit yet")
      (.execute (.prepareUpdate w (insert-sparql (unique-graph) 1)))
      (is (true? (sail/commit-visible? w)))
      (.execute (.prepareUpdate r (insert-sparql (unique-graph) 1)))
      (is (nil? (sail/commit-visible? r)) "no barrier without :sync-commits")
      (with-redefs-fn {#'sail/await-processed! (constantly false)}
        #(.execute (.prepareUpdate w (insert-sparql (unique-graph) 1))))
      (is (false? (sail/commit-visible? w)) "barrier timed out"))))

(deftest test-options
  (testing "true picks the in-process barrier on an IPC; bad values are rejected"
    (is (thrown? AssertionError (sail/create-rama-sail *ipc* module-name {:sync-commits :sometimes})))
    (is (thrown? AssertionError (sail/create-rama-sail *ipc* module-name {:sync-timeout-ms 0})))
    (is (some? (sail/create-rama-sail *ipc* module-name {:sync-commits true})))))
