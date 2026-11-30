(ns rama-sail.server.formats-test
  "Unit tests (no IPC) for the SPARQL server's RDF formats: content negotiation,
   JSON-LD results and Graph Store GET, and the JSON-LD body limit. Reads run
   on an RDF4J MemoryStore; Graph Store writes need a cluster and are tested in
   rama-sail.server.sparql-test."
  (:require [clojure.data.json :as json]
            [clojure.string :as str]
            [clojure.test :refer [deftest is testing use-fixtures]]
            [rama-sail.server.sparql :as sparql])
  (:import (java.io ByteArrayInputStream)
           (org.eclipse.rdf4j.model.impl SimpleValueFactory)
           (org.eclipse.rdf4j.model Resource)
           (org.eclipse.rdf4j.repository.sail SailRepository)
           (org.eclipse.rdf4j.sail.memory MemoryStore)))

(def ^:private vf (SimpleValueFactory/getInstance))
(def ^:private ex-s (.createIRI vf "http://ex/s"))
(def ^:private ex-p (.createIRI vf "http://ex/p"))
(def ^:private ex-g (.createIRI vf "http://ex/g"))
(def ^:private ex-tt-g (.createIRI vf "http://ex/tt-g"))

(def ^:dynamic *app* nil)

(use-fixtures :once
  (fn [f]
    (let [repo (doto (SailRepository. (MemoryStore.)) .init)]
      (try
        (with-open [rc (.getConnection repo)]
          (.add rc ex-s ex-p (.createLiteral vf "v") ^"[Lorg.eclipse.rdf4j.model.Resource;" (into-array Resource [ex-g]))
          (.add rc ex-s ex-p (.createTripleTerm vf ex-s ex-p (.createLiteral vf "v"))
                ^"[Lorg.eclipse.rdf4j.model.Resource;" (into-array Resource [ex-tt-g])))
        (binding [*app* (sparql/build-app repo)]
          (f))
        (finally (.shutDown repo))))))

(defn- body-str [resp] (some-> ^bytes (:body resp) (String. "UTF-8")))

(defn- construct [graph accept]
  (*app* {:request-method :get :uri "/sparql"
          :query-string (str "query=" (java.net.URLEncoder/encode
                                       (str "CONSTRUCT { ?s ?p ?o } WHERE { GRAPH <" graph "> { ?s ?p ?o } }")
                                       "UTF-8"))
          :headers {"accept" accept}}))

(defn- graph-get [graph accept]
  (*app* {:request-method :get :uri "/data"
          :query-string (str "graph=" (java.net.URLEncoder/encode ^String graph "UTF-8"))
          :headers {"accept" accept}}))

(defn- content-type [resp] (first (str/split (get-in resp [:headers "Content-Type"]) #";")))

(deftest test-rdf-negotiation
  (testing "JSON-LD only when asked for; wildcards still get what they got before"
    (doseq [[accept expected] [["*/*" "text/turtle"]
                               ["application/*" "application/rdf+xml"]
                               ["application/ld+json" "application/ld+json"]
                               ["application/ld+json;q=0.5, text/turtle" "text/turtle"]
                               ["text/html, application/ld+json" "application/ld+json"]]]
      (is (= expected (content-type (construct "http://ex/g" accept))) accept)
      (is (= expected (content-type (graph-get "http://ex/g" accept))) accept))))

(deftest test-json-ld-results
  (let [expected [{"@id" "http://ex/s" "http://ex/p" [{"@value" "v"}]}]]
    (testing "CONSTRUCT as JSON-LD"
      (let [resp (construct "http://ex/g" "application/ld+json")]
        (is (= 200 (:status resp)))
        (is (= expected (json/read-str (body-str resp))))))
    (testing "Graph Store GET of a named graph returns its triples, not the graph wrapped in @graph"
      (let [resp (graph-get "http://ex/g" "application/ld+json")]
        (is (= 200 (:status resp)))
        (is (= expected (json/read-str (body-str resp))))))))

(deftest test-json-ld-has-no-triple-terms
  (testing "A triple term cannot be written as JSON-LD: 406, other formats still work"
    (doseq [resp [(construct "http://ex/tt-g" "application/ld+json")
                  (graph-get "http://ex/tt-g" "application/ld+json")]]
      (is (= 406 (:status resp)))
      (is (str/includes? (:body resp) "triple term")))
    (doseq [resp [(construct "http://ex/tt-g" "text/turtle")
                  (graph-get "http://ex/tt-g" "application/n-triples")]]
      (is (= 200 (:status resp)))
      (is (str/includes? (body-str resp) "<<(")))))

(deftest test-json-ld-body-limit
  (let [echo (fn [req] {:status 200 :body (slurp (:body req))})
        app (sparql/wrap-max-body echo 10)
        req (fn [uri ct b] {:uri uri :headers {"content-type" ct}
                            :body (ByteArrayInputStream. (.getBytes ^String b "UTF-8"))})
        big (apply str (repeat 100 "x"))]
    (testing "the JSON-LD parser reads a body whole, so a JSON-LD Graph Store body is limited"
      (is (= 413 (:status (app (req "/data" "application/ld+json" big)))))
      (is (= 413 (:status (app (req "/rdf-graphs/service" "Application/LD+JSON; charset=utf-8" big)))))
      (is (= {:status 200 :body "[]"} (app (req "/data" "application/ld+json" "[]")))))
    (testing "other Graph Store bodies stream and are not"
      (is (= 200 (:status (app (req "/data" "text/turtle" big))))))))
