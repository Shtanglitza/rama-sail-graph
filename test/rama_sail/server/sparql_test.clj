(ns rama-sail.server.sparql-test
  "Integration tests for the SPARQL Protocol HTTP endpoint.

   Uses a shared IPC fixture. Tests HTTP handler directly (no Jetty needed)
   and optionally starts a real server for full HTTP round-trip tests."
  (:require [clojure.test :refer [deftest is testing use-fixtures]]
            [clojure.data.json :as json]
            [clojure.string :as str]
            [com.rpl.rama :as rama]
            [com.rpl.rama.test :as rtest]
            [rama-sail.bulk :as bulk]
            [rama-sail.core :as core :refer [RdfStorageModule]]
            [rama-sail.module.indexer :as idx]
            [rama-sail.sail.adapter :as rsail]
            [rama-sail.server.sparql :as sparql])
  (:import [org.eclipse.rdf4j.repository.sail SailRepository]
           [java.io ByteArrayInputStream]))

(def module-name (rama/get-module-name RdfStorageModule))

;; ---------------------------------------------------------------------------
;; Shared IPC Fixture
;; ---------------------------------------------------------------------------

(def ^:dynamic *repo* nil)
(def ^:dynamic *ipc* nil)
(def ^:dynamic *depot* nil)
(def ^:dynamic *handler* nil)

(defn sparql-fixture [f]
  (with-open [ipc (rtest/create-ipc)]
    (rtest/launch-module! ipc RdfStorageModule {:tasks 4 :threads 2})
    (let [depot (rama/foreign-depot ipc module-name "*triple-depot")
          sail  (rsail/create-rama-sail ipc module-name)
          repo  (SailRepository. sail)]
      (.init repo)
      (try
        (binding [*repo*    repo
                  *ipc*     ipc
                  *depot*   depot
                  *handler* (sparql/build-app repo)]
          (f))
        (finally (.shutDown repo))))))

(use-fixtures :once sparql-fixture)

(defn wait-mb!
  "Barrier: wait until the indexer has processed every depot record appended so
   far, deriving the exact target from the depot partitions' end-offsets. Robust
   to out-of-band appends (e.g. via SPARQL UPDATE) that a manually incremented
   counter would miss — see CLAUDE.md."
  []
  (let [num-partitions (:num-partitions (rama/foreign-object-info *depot*))
        total (reduce + (for [part (range num-partitions)]
                          (:end-offset (rama/foreign-depot-partition-info *depot* part))))]
    (rtest/wait-for-microbatch-processed-count *ipc* module-name "indexer" total)))

(defn load-triples!
  "Load triples into the store via depot append."
  [triples]
  (let [now (System/currentTimeMillis)]
    (doseq [[s p o] triples]
      (rama/foreign-append! *depot* [:add [s p o "<http://default>"] now]))
    (wait-mb!)))

;; ---------------------------------------------------------------------------
;; Helper: simulate Ring request
;; ---------------------------------------------------------------------------

(defn- get-request
  "Simulate a GET request to /sparql with query parameter."
  [query-str & {:keys [accept] :or {accept "application/sparql-results+json"}}]
  (*handler* {:request-method :get
              :uri "/sparql"
              :query-string (str "query=" (java.net.URLEncoder/encode query-str "UTF-8"))
              :headers {"accept" accept}}))

(defn- post-request-query
  "Simulate a POST request with application/sparql-query body."
  [query-str & {:keys [accept] :or {accept "application/sparql-results+json"}}]
  (*handler* {:request-method :post
              :uri "/sparql"
              :headers {"content-type" "application/sparql-query"
                        "accept" accept}
              :body (ByteArrayInputStream. (.getBytes query-str "UTF-8"))}))

(defn- post-request-form
  "Simulate a POST request with form-encoded query parameter."
  [query-str & {:keys [accept] :or {accept "application/sparql-results+json"}}]
  (*handler* {:request-method :post
              :uri "/sparql"
              :headers {"content-type" "application/x-www-form-urlencoded"
                        "accept" accept}
              :body (ByteArrayInputStream.
                     (.getBytes (str "query=" (java.net.URLEncoder/encode query-str "UTF-8"))
                                "UTF-8"))}))

(defn- parse-json-body
  "Parse response body bytes as JSON."
  [response]
  (json/read-str (String. ^bytes (:body response) "UTF-8")))

;; ---------------------------------------------------------------------------
;; Tests
;; ---------------------------------------------------------------------------

(deftest test-missing-query
  (testing "GET /sparql without query returns 400"
    (let [resp (*handler* {:request-method :get
                           :uri "/sparql"
                           :headers {"accept" "*/*"}})]
      (is (= 400 (:status resp))))))

(defn- body-str
  "Extract response body as string, handling both String and byte[] bodies."
  [response]
  (let [b (:body response)]
    (if (string? b) b (String. ^bytes b "UTF-8"))))

(deftest test-malformed-query
  (testing "Malformed SPARQL returns 400"
    (let [resp (get-request "NOT VALID SPARQL")]
      (is (= 400 (:status resp)))
      (is (str/includes? (body-str resp) "Malformed query")))))

(deftest test-select-json
  (testing "SELECT query returns SPARQL Results JSON"
    (load-triples! [["<http://ex.org/alice>" "<http://ex.org/name>" "\"Alice\""]])
    (let [resp (get-request "SELECT ?s ?o WHERE { ?s <http://ex.org/name> ?o }")
          body (parse-json-body resp)]
      (is (= 200 (:status resp)))
      (is (str/includes? (get-in resp [:headers "Content-Type"])
                         "application/sparql-results+json"))
      ;; SPARQL JSON structure
      (is (contains? body "head"))
      (is (contains? body "results"))
      (is (= ["s" "o"] (get-in body ["head" "vars"])))
      (let [bindings (get-in body ["results" "bindings"])]
        (is (pos? (count bindings)))
        (is (= "http://ex.org/alice"
               (get-in (first bindings) ["s" "value"])))))))

(deftest test-select-xml
  (testing "SELECT with Accept: application/sparql-results+xml returns XML"
    (load-triples! [["<http://ex.org/bob>" "<http://ex.org/age>" "\"30\"^^<http://www.w3.org/2001/XMLSchema#integer>"]])
    (let [resp (get-request "SELECT ?s WHERE { ?s <http://ex.org/age> ?o }"
                            :accept "application/sparql-results+xml")]
      (is (= 200 (:status resp)))
      (is (str/includes? (get-in resp [:headers "Content-Type"])
                         "application/sparql-results+xml"))
      (let [body-str (String. ^bytes (:body resp) "UTF-8")]
        (is (str/includes? body-str "sparql"))))))

(deftest test-ask-query
  (testing "ASK query returns boolean result"
    (load-triples! [["<http://ex.org/carol>" "<http://ex.org/type>" "<http://ex.org/Person>"]])
    (let [resp (get-request "ASK { <http://ex.org/carol> <http://ex.org/type> <http://ex.org/Person> }")
          body (parse-json-body resp)]
      (is (= 200 (:status resp)))
      (is (contains? body "boolean"))
      (is (true? (get body "boolean"))))))

(deftest test-construct-query
  (testing "CONSTRUCT query returns RDF"
    (load-triples! [["<http://ex.org/dan>" "<http://ex.org/knows>" "<http://ex.org/eve>"]])
    (let [resp (get-request
                "CONSTRUCT { ?s <http://ex.org/knows> ?o } WHERE { ?s <http://ex.org/knows> ?o }"
                :accept "text/turtle")]
      (is (= 200 (:status resp)))
      (is (str/includes? (get-in resp [:headers "Content-Type"]) "text/turtle"))
      (let [body-str (String. ^bytes (:body resp) "UTF-8")]
        (is (str/includes? body-str "ex.org/dan"))))))

(deftest test-post-sparql-query-content-type
  (testing "POST with application/sparql-query body works"
    (let [resp (post-request-query "SELECT ?s WHERE { ?s ?p ?o } LIMIT 1")]
      (is (= 200 (:status resp))))))

(deftest test-post-form-encoded
  (testing "POST with form-encoded query parameter works"
    (let [resp (post-request-form "SELECT ?s WHERE { ?s ?p ?o } LIMIT 1")]
      (is (= 200 (:status resp))))))

(deftest test-cors-headers
  (testing "Response includes CORS headers"
    (let [resp (get-request "SELECT ?s WHERE { ?s ?p ?o } LIMIT 1")]
      (is (= "*" (get-in resp [:headers "Access-Control-Allow-Origin"])))))

  (testing "OPTIONS preflight returns 204"
    (let [resp (*handler* {:request-method :options
                           :uri "/sparql"
                           :headers {}})]
      (is (= 204 (:status resp)))
      (is (= "*" (get-in resp [:headers "Access-Control-Allow-Origin"]))))))

(deftest test-cors-origin-configurable
  (testing "A configured CORS origin is reflected instead of the wildcard (C4)"
    (let [app (sparql/build-app *repo* {:cors-origin "https://app.example"})
          resp (app {:request-method :get :uri "/sparql"
                     :query-string "query=SELECT%20*%20WHERE%20%7B%20%3Fs%20%3Fp%20%3Fo%20%7D%20LIMIT%201"
                     :headers {"accept" "application/sparql-results+json"}})]
      (is (= "https://app.example"
             (get-in resp [:headers "Access-Control-Allow-Origin"]))))))

;; ---------------------------------------------------------------------------
;; Security: SPARQL Update gating (finding C4)
;; ---------------------------------------------------------------------------

(defn- post-update
  "POST a SPARQL Update. Defaults to application/sparql-update body; pass
   :form? true to use the form-encoded `update=` CSRF simple-request vector."
  [handler update-str & {:keys [auth form?]}]
  (let [headers (cond-> {"accept" "*/*"}
                  (not form?) (assoc "content-type" "application/sparql-update")
                  form?       (assoc "content-type" "application/x-www-form-urlencoded")
                  auth        (assoc "authorization" auth))
        body (if form?
               (str "update=" (java.net.URLEncoder/encode update-str "UTF-8"))
               update-str)]
    (handler {:request-method :post :uri "/sparql"
              :headers headers
              :body (ByteArrayInputStream. (.getBytes ^String body "UTF-8"))})))

(deftest test-update-rejected-in-read-only-mode
  (testing "Default (read-only) handler rejects a SPARQL Update body with 403"
    (let [resp (post-update *handler* "DELETE WHERE { ?s ?p ?o }")]
      (is (= 403 (:status resp)))
      (is (str/includes? (body-str resp) "read-only"))))

  (testing "The form-encoded CSRF vector is also rejected with 403"
    ;; A form POST is a CORS 'simple request'; this is the exact drive-by hole.
    (let [resp (post-update *handler* "DROP ALL" :form? true)]
      (is (= 403 (:status resp))))))

(deftest test-update-requires-valid-token
  (let [app (sparql/build-app *repo* {:allow-updates true :auth-token "s3cret"})]
    (testing "Enabled updates without a token are 401"
      (let [resp (post-update app "INSERT DATA { <http://ex/a> <http://ex/b> <http://ex/c> }")]
        (is (= 401 (:status resp)))
        (is (= "Bearer" (get-in resp [:headers "WWW-Authenticate"])))))

    (testing "A wrong token is 401"
      (let [resp (post-update app "INSERT DATA { <http://ex/a> <http://ex/b> <http://ex/c> }"
                              :auth "Bearer nope")]
        (is (= 401 (:status resp)))))))

(deftest test-update-authorized-round-trips
  (testing "An authorized INSERT DATA writes data that a later SELECT sees"
    (let [s (str "<http://ex.org/upd-" (System/nanoTime) ">")
          app (sparql/build-app *repo* {:allow-updates true :auth-token "s3cret"})
          upd (post-update app (str "INSERT DATA { " s " <http://ex.org/p> \"v\" }")
                           :auth "Bearer s3cret")]
      (is (= 200 (:status upd)))
      (wait-mb!) ; ensure the out-of-band UPDATE write is indexed before reading
      (let [resp (get-request (str "SELECT ?o WHERE { " s " <http://ex.org/p> ?o }"))
            bindings (get-in (parse-json-body resp) ["results" "bindings"])]
        (is (= 200 (:status resp)))
        (is (= "v" (get-in (first bindings) ["o" "value"])))))))

(defn- with-sync-repo
  "Call (f repo) with a repository whose SAIL waits for commits to apply."
  [f]
  (let [repo (doto (SailRepository. (rsail/create-rama-sail *ipc* module-name {:sync-commits :applied}))
               (.init))]
    (try (f repo) (finally (.shutDown repo)))))

(deftest test-update-visibility-header
  (let [insert #(str "INSERT DATA { <http://ex.org/vis-" % "> <http://ex.org/p> \"v\" }")
        seen? (fn [id] (= "v" (-> (get-request (str "SELECT ?o WHERE { <http://ex.org/vis-" id "> <http://ex.org/p> ?o }"))
                                  parse-json-body (get-in ["results" "bindings"]) first (get-in ["o" "value"]))))]
    (testing "without --sync-commits no barrier runs, so there is no X-Rama-Visible"
      (let [resp (post-update (sparql/build-app *repo* {:allow-updates true}) (insert (System/nanoTime)))]
        (is (= 200 (:status resp)))
        (is (not (contains? (:headers resp) "X-Rama-Visible")))))
    (testing "with the commit barrier, X-Rama-Visible: true and a query sees the write at once"
      (with-sync-repo
        (fn [repo]
          (let [id (System/nanoTime)
                resp (post-update (sparql/build-app repo {:allow-updates true}) (insert id))]
            (is (= 200 (:status resp)))
            (is (= "true" (get-in resp [:headers "X-Rama-Visible"])))
            (is (seen? id))))))
    (testing "when the barrier times out the update still succeeds, with X-Rama-Visible: false"
      (with-sync-repo
        (fn [repo]
          (let [id (System/nanoTime)
                resp (with-redefs-fn {#'rsail/await-processed! (constantly false)}
                       #(post-update (sparql/build-app repo {:allow-updates true}) (insert id)))]
            (is (= 200 (:status resp)))
            (is (= "false" (get-in resp [:headers "X-Rama-Visible"])))
            (wait-mb!)
            (is (seen? id) "the write is durable and applies")))))))

(deftest test-root-endpoint
  (testing "GET / returns welcome message"
    (let [resp (*handler* {:request-method :get
                           :uri "/"
                           :headers {}})]
      (is (= 200 (:status resp))))))

(deftest test-404
  (testing "Unknown path returns 404"
    (let [resp (*handler* {:request-method :get
                           :uri "/unknown"
                           :headers {}})]
      (is (= 404 (:status resp))))))

;; ---------------------------------------------------------------------------
;; SPARQL Graph Store HTTP Protocol (/data)
;; ---------------------------------------------------------------------------

(def ^:private gsp-token "gsp-s3cret")

(defn- gsp-app
  "A writable server with Graph Store writes configured (Bearer token required)."
  []
  (sparql/build-app *repo* {:allow-updates true :auth-token gsp-token
                            :cluster *ipc* :module-name module-name}))

(defn- gsp
  "A Graph Store request to `app`. `target` is a query string such as
   (graph-param iri) or \"default\". Returns the response with a string body."
  [app method target & {:keys [body content-type accept auth uri]
                        :or {auth (str "Bearer " gsp-token) uri "/data"}}]
  (let [resp (app (cond-> {:request-method method :uri uri :query-string target
                           :headers (cond-> {}
                                      content-type (assoc "content-type" content-type)
                                      accept       (assoc "accept" accept)
                                      auth         (assoc "authorization" auth))}
                    body (assoc :body (ByteArrayInputStream. (.getBytes ^String body "UTF-8")))))]
    (cond-> resp (bytes? (:body resp)) (update :body #(String. ^bytes % "UTF-8")))))

(defn- unique-graph [] (str "http://ex.org/gsp-graph-" (System/nanoTime)))

(defn- graph-param [iri] (str "graph=" (java.net.URLEncoder/encode ^String iri "UTF-8")))

(defn- graph-lines
  "The graph's N-Triples lines, as a set (nil when GET is not 200)."
  [app target]
  (let [resp (gsp app :get target :accept "application/n-triples")]
    (when (= 200 (:status resp))
      (->> (str/split-lines (:body resp)) (remove str/blank?) set))))

(defn- select-count
  "COUNT(*) of `pattern` inside GRAPH <g>, through /sparql."
  [g pattern]
  (let [resp (get-request (str "SELECT (COUNT(*) AS ?n) WHERE { GRAPH <" g "> { " pattern " } }"))]
    (-> (parse-json-body resp) (get-in ["results" "bindings"]) first (get-in ["n" "value"]) parse-long)))

(deftest test-gsp-put-replaces
  (testing "PUT over an existing graph replaces it (204), also when the clear takes several slices"
    (let [app (gsp-app) g (unique-graph)]
      (is (= 201 (:status (gsp app :put (graph-param g) :content-type "application/n-triples"
                               :body (str/join "\n" (for [i (range 12)]
                                                      (str "<http://ex.org/s" i "> <http://ex.org/p> \"" i "\" .")))))))
      ;; Six quads per task per microbatch: the clear of the 12 runs over two
      ;; microbatches while the second body's quads (half of them already
      ;; present) are added. Every quad of the second body must survive it.
      (core/set-indexer-option! *depot* :clear-quads-per-microbatch 6)
      (try
        (is (= 204 (:status (gsp app :put (graph-param g) :content-type "application/n-triples"
                                 :body (str/join "\n" (for [i (range 6 18)]
                                                        (str "<http://ex.org/s" i "> <http://ex.org/p> \"" i "\" .")))))))
        (finally
          (core/set-indexer-option! *depot* :clear-quads-per-microbatch idx/clear-quads-per-microbatch)))
      (is (= (set (for [i (range 6 18)] (str "<http://ex.org/s" i "> <http://ex.org/p> \"" i "\" .")))
             (graph-lines app (graph-param g))))

      (testing "; a PUT body that does not parse is 400 and leaves the graph as it was"
        (let [resp (gsp app :put (graph-param g) :content-type "text/turtle"
                        :body "<http://ex.org/new> <http://ex.org/p> 1 . this is not turtle")]
          (is (= 400 (:status resp)))
          (is (str/includes? (:body resp) "Could not parse")))
        (is (= 12 (count (graph-lines app (graph-param g)))))))))

(deftest test-gsp-post-merges
  (testing "POST adds to a graph: 201 when it creates it, 204 after"
    (let [app (gsp-app) g (unique-graph)]
      ;; <item> is relative: it resolves against the graph IRI
      (is (= 201 (:status (gsp app :post (graph-param g) :content-type "text/turtle"
                               :body "<item> <http://ex.org/p> 1 . _:x <http://ex.org/q> \"bn\" ."))))
      (is (= 204 (:status (gsp app :post (graph-param g) :content-type "application/rdf+xml"
                               :body (str "<rdf:RDF xmlns:rdf=\"http://www.w3.org/1999/02/22-rdf-syntax-ns#\""
                                          " xmlns:ex=\"http://ex.org/\">"
                                          "<rdf:Description rdf:about=\"http://ex.org/b\"><ex:p>two</ex:p></rdf:Description>"
                                          "<rdf:Description rdf:nodeID=\"x\"><ex:q>bn</ex:q></rdf:Description>"
                                          "</rdf:RDF>")))))
      (is (= 2 (select-count g "?s <http://ex.org/p> ?o")))
      (testing "; relative IRIs resolve against the graph IRI"
        (is (= 1 (select-count g (str "<" (str/replace g #"[^/]*$" "") "item> <http://ex.org/p> ?o")))))
      (testing "; the same blank node label in two POSTs is two blank nodes"
        (is (= 2 (select-count g "?s <http://ex.org/q> \"bn\"")))))))

(deftest test-gsp-post-malformed-reports-partial
  (testing "A malformed POST body is 400; the response says how many triples were already added"
    (let [app (gsp-app) g (unique-graph)
          good (str/join "\n" (for [i (range (+ 5000 10))]
                                (str "<http://ex.org/s" i "> <http://ex.org/p> \"" i "\" .")))
          resp (gsp app :post (graph-param g) :content-type "application/n-triples"
                    :body (str good "\nnot a triple"))]
      (is (= 400 (:status resp)))
      ;; One 5,000-quad chunk was appended before the error; the rest was dropped
      (is (str/includes? (:body resp) "5000 triples from before the error were added"))
      (is (= 5000 (select-count g "?s <http://ex.org/p> ?o"))))))

(deftest test-gsp-default-graph-and-delete
  (let [app (gsp-app) g (unique-graph)
        s (str "<http://ex.org/default-" (System/nanoTime) ">")]
    (gsp app :put (graph-param g) :content-type "text/turtle" :body "<http://ex.org/a> <http://ex.org/p> 1 .")
    (testing "?default names the default graph, which always exists"
      (is (= 204 (:status (gsp app :put "default" :content-type "text/turtle"
                               :body (str s " <http://ex.org/p> 1 .")))))
      (is (= #{(str s " <http://ex.org/p> \"1\"^^<http://www.w3.org/2001/XMLSchema#integer> .")}
             (graph-lines app "default")))
      (let [resp (get-request (str "SELECT ?o WHERE { " s " <http://ex.org/p> ?o }"))]
        (is (= 1 (count (get-in (parse-json-body resp) ["results" "bindings"]))))))
    (testing "PUT and DELETE of ?default leave named graphs alone"
      (is (= 204 (:status (gsp app :delete "default"))))
      (is (= 200 (:status (gsp app :get "default"))) "the default graph exists when empty")
      (is (empty? (graph-lines app "default")))
      (is (= 1 (count (graph-lines app (graph-param g))))))
    (testing "DELETE drops a named graph (204); GET and DELETE of it are then 404"
      (is (= 204 (:status (gsp app :delete (graph-param g)))))
      (is (zero? (select-count g "?s ?p ?o")))
      (is (= 404 (:status (gsp app :get (graph-param g)))))
      (is (= 404 (:status (gsp app :delete (graph-param g))))))))

(deftest test-gsp-get-and-head
  (let [app (gsp-app) g (unique-graph)
        resp (gsp app :put (graph-param g) :content-type "text/turtle"
                  :body (str "@prefix ex: <http://ex.org/> . ex:a ex:p 1 . ex:b ex:p 2 . "
                             "ex:r <http://www.w3.org/1999/02/22-rdf-syntax-ns#reifies> <<( ex:a ex:p 1 )>> ."))]
    (testing "PUT returns once the data is applied: a query right after sees it"
      (is (= 201 (:status resp)) "a new graph is 201 Created")
      (is (= 2 (select-count g "?s <http://ex.org/p> ?o"))))
    (testing "GET returns the graph, a triple term included"
      (let [lines (graph-lines app (graph-param g))]
        (is (contains? lines "<http://ex.org/a> <http://ex.org/p> \"1\"^^<http://www.w3.org/2001/XMLSchema#integer> ."))
        (is (contains? lines "<http://ex.org/b> <http://ex.org/p> \"2\"^^<http://www.w3.org/2001/XMLSchema#integer> ."))
        (is (some #(str/includes? % "<<( <http://ex.org/a> <http://ex.org/p>") lines))))
    (testing "JSON-LD has no triple terms: 406"
      (is (= 406 (:status (gsp app :get (graph-param g) :accept "application/ld+json")))))
    (testing "GET negotiates the format; Turtle by default"
      (is (str/starts-with? (get-in (gsp app :get (graph-param g)) [:headers "Content-Type"]) "text/turtle"))
      (is (str/starts-with? (get-in (gsp app :get (graph-param g) :accept "application/rdf+xml")
                                    [:headers "Content-Type"])
                            "application/rdf+xml")))
    (testing "HEAD is GET without a body"
      (let [resp (gsp app :head (graph-param g))]
        (is (= 200 (:status resp)))
        (is (nil? (:body resp)))))
    (testing "GET of a graph with no triples is 404"
      (is (= 404 (:status (gsp app :get (graph-param (unique-graph)))))))
    (testing "GET works on a read-only server, and at /rdf-graphs/service"
      (is (= 200 (:status (gsp *handler* :get (graph-param g) :auth nil))))
      (is (= 200 (:status (gsp app :get (graph-param g) :uri "/rdf-graphs/service")))))))

(deftest test-gsp-bad-requests
  (let [app (gsp-app) g (unique-graph)]
    (testing "Neither or both of ?graph and ?default is 400"
      (is (= 400 (:status (gsp app :get nil))))
      (is (= 400 (:status (gsp app :get (str (graph-param g) "&default"))))))
    (testing "A relative ?graph IRI is 400"
      (is (= 400 (:status (gsp app :get (graph-param "relative/graph"))))))
    (testing "A ?graph IRI with characters that are not allowed in an IRI is 400"
      (doseq [bad ["http://ex.org/g> <http://ex.org/x" "http://ex.org/<g" "http://ex.org/g\"x"
                   "http://ex.org/g x" "http://ex.org/g\nx"]]
        (is (= 400 (:status (gsp app :get (graph-param bad)))) (pr-str bad))))
    (testing "A body that is not Turtle, N-Triples or RDF/XML is 415, text/plain included"
      (doseq [ct [nil "text/plain" "application/x-www-form-urlencoded" "application/n-quads" "application/trig"]]
        (is (= 415 (:status (gsp app :put (graph-param g) :content-type ct
                                 :body "<http://ex.org/a> <http://ex.org/p> 1 ."))) (str ct))))
    (testing "PATCH is 405"
      (is (= 405 (:status (gsp app :patch (graph-param g))))))))

(deftest test-gsp-writes-are-gated
  (let [g (unique-graph)
        body "<http://ex.org/a> <http://ex.org/p> 1 ."]
    (testing "A read-only server rejects every write with 403"
      (doseq [m [:put :post :delete]]
        (is (= 403 (:status (gsp *handler* m (graph-param g) :content-type "text/turtle" :body body))) (str m))))
    (testing "A missing or wrong Bearer token is 401"
      (let [app (gsp-app)]
        (doseq [m [:put :post :delete] auth [nil "Bearer nope"]]
          (is (= 401 (:status (gsp app m (graph-param g) :content-type "text/turtle" :body body :auth auth)))
              (str m " " auth)))))
    (testing "Without a cluster handle, writes are 501"
      (let [app (sparql/build-app *repo* {:allow-updates true})]
        (is (= 501 (:status (gsp app :put (graph-param g) :content-type "text/turtle" :body body :auth nil))))))
    (is (= 404 (:status (gsp (gsp-app) :get (graph-param g)))) "nothing was written")))

(deftest test-gsp-visibility-header
  (let [app (gsp-app)
        body "<http://ex.org/a> <http://ex.org/p> \"1\" ."
        put! #(gsp app :put (graph-param %) :content-type "application/n-triples" :body body)]
    (testing "a write that applied in time says X-Rama-Visible: true"
      (let [g (unique-graph) resp (put! g)]
        (is (= 201 (:status resp)))
        (is (= "true" (get-in resp [:headers "X-Rama-Visible"])))
        (is (= "true" (get-in (gsp app :delete (graph-param g)) [:headers "X-Rama-Visible"])))))
    (testing "a write whose wait timed out still succeeds, with X-Rama-Visible: false"
      (let [g (unique-graph)
            resp (with-redefs [bulk/await-applied! (fn [& _] (throw (ex-info "timed out" {:rama-sail.bulk/timeout true})))]
                   (put! g))]
        (is (= 201 (:status resp)))
        (is (= "false" (get-in resp [:headers "X-Rama-Visible"])))
        (bulk/await-applied! *ipc* module-name)
        (is (= #{body} (graph-lines app (graph-param g))))))
    (testing "any other failure while waiting is still a 500"
      (let [resp (with-redefs [bulk/await-applied! (fn [& _] (throw (ex-info "boom" {})))]
                   (put! (unique-graph)))]
        (is (= 500 (:status resp)))))))

(deftest test-gsp-json-ld
  (let [app (gsp-app) g (unique-graph) base (str/replace g #"[^/]*$" "")
        put-ld (fn [target body] (gsp app :put target :content-type "application/ld+json" :body body))]
    (testing "PUT a JSON-LD body: inline @context, relative IRIs resolve against the graph IRI"
      (is (= 201 (:status (put-ld (graph-param g)
                                  (str "{\"@context\": {\"ex\": \"http://ex.org/\", \"name\": \"ex:name\"},"
                                       " \"@id\": \"item\", \"name\": [\"one\", {\"@value\": \"hi\", \"@language\": \"en-GB\"}],"
                                       " \"ex:n\": 1}")))))
      (is (= #{(str "<" base "item> <http://ex.org/name> \"one\" .")
               ;; JSON-LD lowercases language tags (README)
               (str "<" base "item> <http://ex.org/name> \"hi\"@en-gb .")
               (str "<" base "item> <http://ex.org/n> \"1\"^^<http://www.w3.org/2001/XMLSchema#integer> .")}
             (graph-lines app (graph-param g)))))
    (testing "GET as JSON-LD, PUT it into another graph: the same triples"
      (let [resp (gsp app :get (graph-param g) :accept "application/ld+json")
            g2 (unique-graph)]
        (is (= 200 (:status resp)))
        (is (str/starts-with? (get-in resp [:headers "Content-Type"]) "application/ld+json"))
        (is (= 201 (:status (put-ld (graph-param g2) (:body resp)))))
        (is (= (graph-lines app (graph-param g)) (graph-lines app (graph-param g2))))))
    (testing "the same blank node in two POSTs is two blank nodes"
      (let [g3 (unique-graph)
            body "{\"http://ex.org/q\": {\"http://ex.org/r\": \"bn\"}}"]
        (is (= 201 (:status (gsp app :post (graph-param g3) :content-type "application/ld+json" :body body))))
        (is (= 204 (:status (gsp app :post (graph-param g3) :content-type "application/ld+json" :body body))))
        (is (= 2 (select-count g3 "?s <http://ex.org/q> ?b . ?b <http://ex.org/r> \"bn\"")))))
    (testing "a body that is 400 leaves the graph as it was"
      (doseq [[body says] [;; the request names the graph; the body may not name another
                           ["{\"@id\": \"http://ex.org/other\", \"@graph\": [{\"@id\": \"http://ex.org/a\", \"http://ex.org/p\": \"x\"}]}"
                            "named graph http://ex.org/other"]
                           ;; valid JSON, not JSON-LD: the reason comes from the parser's cause
                           ["{\"@context\": 42, \"@id\": \"http://ex.org/a\"}" "INVALID_LOCAL_CONTEXT"]
                           ["not json" "LOADING_DOCUMENT_FAILED"]
                           ;; a remote @context not on RDF4J's list is refused without fetching it
                           ["{\"@context\": \"http://127.0.0.1:1/ctx\", \"@id\": \"http://ex.org/a\"}" "not whitelisted"]]]
        (let [resp (put-ld (graph-param g) body)]
          (is (= 400 (:status resp)) says)
          (is (str/includes? (:body resp) says) (:body resp))))
      (is (= 3 (count (graph-lines app (graph-param g))))))
    (testing "POST of a body with a named graph is 400 too"
      (is (= 400 (:status (gsp app :post (graph-param g) :content-type "application/ld+json"
                               :body "{\"@id\": \"http://ex.org/other\", \"@graph\": [{\"@id\": \"http://ex.org/a\", \"http://ex.org/p\": \"x\"}]}"))))
      (is (= 3 (count (graph-lines app (graph-param g))))))))
