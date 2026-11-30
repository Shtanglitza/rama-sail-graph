(ns rama-sail.server.sparql
  "W3C SPARQL Protocol HTTP endpoint for Rama Sail.

   Exposes a SPARQL query endpoint compatible with gdotv and other
   SPARQL clients connecting as 'Eclipse RDF4J' data sources.

   Usage:
     ;; IPC mode (dev/test)
     lein run -m rama-sail.server.sparql -- --port 7200 --mode ipc

     ;; Cluster mode (production)
     lein run -m rama-sail.server.sparql -- --port 7200 --mode cluster --host localhost --rama-port 1973

   The server listens on 127.0.0.1 unless `--bind` names another address."
  (:require [clojure.java.io :as io]
            [clojure.string :as str]
            [clojure.tools.logging :as log]
            [rama-sail.bulk :as bulk]
            [rama-sail.metrics :as metrics]
            [rama-sail.sail.adapter :as rsail]
            [rama-sail.sail.serialization :as ser]
            [rama-sail.server.connection :as conn]
            [ring.adapter.jetty :as jetty]
            [ring.middleware.params :refer [wrap-params]])
  (:import [java.io ByteArrayInputStream ByteArrayOutputStream File InputStream]
           [java.nio.charset StandardCharsets]
           [java.security MessageDigest]
           [java.util.concurrent ConcurrentHashMap Semaphore TimeUnit]
           [java.util.function Function]
           [org.eclipse.rdf4j.common.net ParsedIRI]
           [org.eclipse.rdf4j.model IRI Resource Statement TripleTerm Value]
           [org.eclipse.rdf4j.query QueryLanguage
            TupleQuery GraphQuery BooleanQuery Update]
           [org.eclipse.rdf4j.query.resultio QueryResultIO
            TupleQueryResultFormat BooleanQueryResultFormat]
           [org.eclipse.rdf4j.repository RepositoryConnection]
           [org.eclipse.rdf4j.rio RDFFormat RDFHandler RDFParseException Rio]
           [org.eclipse.rdf4j.rio.helpers AbstractRDFHandler]
           [org.eclipse.rdf4j.repository.sail SailRepository])
  (:gen-class))

;; ---------------------------------------------------------------------------
;; Content Negotiation
;; ---------------------------------------------------------------------------

(def ^:private tuple-formats
  "Supported formats for SELECT/ASK tuple results, ordered by preference."
  [{:media-type "application/sparql-results+json" :format TupleQueryResultFormat/JSON}
   {:media-type "application/sparql-results+xml"  :format TupleQueryResultFormat/SPARQL}
   {:media-type "text/csv"                        :format TupleQueryResultFormat/CSV}
   {:media-type "text/tab-separated-values"       :format TupleQueryResultFormat/TSV}])

(def ^:private boolean-formats
  "Supported formats for ASK boolean results."
  [{:media-type "application/sparql-results+json" :format BooleanQueryResultFormat/JSON}
   {:media-type "application/sparql-results+xml"  :format BooleanQueryResultFormat/SPARQL}])

(def ^:private rdf-formats
  "Supported formats for CONSTRUCT/DESCRIBE results and Graph Store GET. JSON-LD
   comes last, so a wildcard Accept still gets Turtle."
  [{:media-type "text/turtle"         :format RDFFormat/TURTLE}
   {:media-type "application/rdf+xml"  :format RDFFormat/RDFXML}
   {:media-type "application/n-triples" :format RDFFormat/NTRIPLES}
   {:media-type "application/ld+json"  :format RDFFormat/JSONLD}])

(defn- parse-accept
  "Parse Accept header into ordered list of media types, most preferred first.
   Stable sort: entries with equal q-values preserve their original order."
  [accept-header]
  (if (str/blank? accept-header)
    ["*/*"]
    (->> (str/split accept-header #",")
         (map str/trim)
         (map-indexed (fn [idx entry]
                        (let [[media-type & params] (str/split entry #";")
                              q (or (some->> params
                                             (some #(when (str/starts-with? (str/trim %) "q=")
                                                      (str/trim %)))
                                             (re-find #"q=([\d.]+)")
                                             second
                                             parse-double)
                                    1.0)]
                          {:media-type (str/trim media-type) :q q :idx idx})))
         ;; Stable sort: by q descending, then by original order ascending
         (sort-by (juxt (comp - :q) :idx))
         (map :media-type))))

(defn- media-range-matches?
  "Check if a media range matches a specific media type.
   Supports exact match, type/* ranges, and */* wildcard."
  [range-str media-type-str]
  (cond
    (= range-str "*/*") true
    (str/ends-with? range-str "/*")
    (let [range-type (subs range-str 0 (str/index-of range-str "/"))]
      (str/starts-with? media-type-str (str range-type "/")))
    :else (= range-str media-type-str)))

(defn- negotiate-tuple-format
  "Select best tuple result format based on Accept header.
   Supports exact media types, type/* ranges, and */* wildcard."
  [accept-header]
  (let [accepted (parse-accept accept-header)]
    (or (some (fn [media]
                (some (fn [{:keys [media-type format]}]
                        (when (media-range-matches? media media-type) format))
                      tuple-formats))
              accepted)
        TupleQueryResultFormat/JSON)))

(defn- negotiate-boolean-format
  "Select best boolean result format based on Accept header.
   Supports exact media types, type/* ranges, and */* wildcard."
  [accept-header]
  (let [accepted (parse-accept accept-header)]
    (or (some (fn [media]
                (some (fn [{:keys [media-type format]}]
                        (when (media-range-matches? media media-type) format))
                      boolean-formats))
              accepted)
        BooleanQueryResultFormat/JSON)))

(defn- negotiate-rdf-format
  "Select best RDF format based on Accept header.
   Supports exact media types, type/* ranges, and */* wildcard."
  [accept-header]
  (let [accepted (parse-accept accept-header)]
    (or (some (fn [media]
                (some (fn [{:keys [media-type format]}]
                        (when (media-range-matches? media media-type) format))
                      rdf-formats))
              accepted)
        RDFFormat/TURTLE)))

(defn- format->content-type
  "Get the primary MIME type string for an RDF4J format object."
  [fmt]
  (cond
    (instance? TupleQueryResultFormat fmt)
    (-> ^TupleQueryResultFormat fmt .getDefaultMIMEType)

    (instance? BooleanQueryResultFormat fmt)
    (-> ^BooleanQueryResultFormat fmt .getDefaultMIMEType)

    (instance? RDFFormat fmt)
    (-> ^RDFFormat fmt .getDefaultMIMEType)

    :else "application/octet-stream"))

(defn- no-json-ld? [^Throwable e]
  (some #(::no-json-ld (ex-data %)) (take-while some? (iterate ex-cause e))))

(defn- rdf-writer-handler
  "An RDFHandler that writes to `writer`. With `drop-context?` each statement
   loses its graph: a Graph Store GET returns the triples of one graph, which
   the JSON-LD writer would otherwise wrap in a named graph. For JSON-LD a
   triple term throws: JSON-LD has no syntax for one, and RDF4J would write it
   as an opaque urn:rdf4j:tripleTerm: IRI that reads back as a plain IRI."
  ^RDFHandler [^RDFHandler writer ^RDFFormat fmt drop-context?]
  (let [json-ld? (= RDFFormat/JSONLD fmt)]
    (reify RDFHandler
      (startRDF [_] (.startRDF writer))
      (endRDF [_] (.endRDF writer))
      (handleNamespace [_ prefix uri] (.handleNamespace writer prefix uri))
      (handleComment [_ comment] (.handleComment writer comment))
      (handleStatement [_ st]
        (let [^Statement st st]
          (when (and json-ld? (instance? TripleTerm (.getObject st)))
            (throw (ex-info "JSON-LD cannot represent a triple term" {::no-json-ld true})))
          (.handleStatement writer (if (and drop-context? (.getContext st))
                                     (.createStatement ser/VF (.getSubject st) (.getPredicate st) (.getObject st))
                                     st)))))))

(defn- rdf-response
  "A 200 response with the statements `emit!` sends to the RDFHandler it is
   given, serialized as `fmt`; 406 when JSON-LD was asked for and the
   statements hold a triple term."
  [^RDFFormat fmt drop-context? emit!]
  (let [baos (ByteArrayOutputStream.)]
    (try
      (emit! (rdf-writer-handler (Rio/createWriter fmt baos) fmt drop-context?))
      {:status 200
       :headers {"Content-Type" (str (format->content-type fmt) ";charset=utf-8")}
       :body (.toByteArray baos)}
      (catch Exception e
        (if (no-json-ld? e)
          {:status 406
           :headers {"Content-Type" "text/plain;charset=utf-8"}
           :body (str "The result holds an RDF 1.2 triple term, which JSON-LD cannot represent. "
                      "Ask for text/turtle or application/n-triples.")}
          (throw e))))))

;; ---------------------------------------------------------------------------
;; Query Extraction
;; ---------------------------------------------------------------------------

(defn- extract-query
  "Extract SPARQL query string from a Ring request.
   Supports:
     - GET with ?query= parameter
     - POST with application/x-www-form-urlencoded (query parameter)
     - POST with application/sparql-query body
     - POST with application/sparql-update body"
  [request]
  (let [method (:request-method request)
        content-type (get-in request [:headers "content-type"] "")
        params (:params request)]
    (cond
      ;; GET with query parameter
      (= method :get)
      (or (get params "query")
          (get params :query))

      ;; POST with URL-encoded form (query or update parameter)
      (and (= method :post)
           (str/starts-with? content-type "application/x-www-form-urlencoded"))
      (or (get params "query")
          (get params "update"))

      ;; POST with SPARQL query body
      (and (= method :post)
           (str/starts-with? content-type "application/sparql-query"))
      (slurp (:body request))

      ;; POST with SPARQL update body
      (and (= method :post)
           (str/starts-with? content-type "application/sparql-update"))
      (slurp (:body request))

      ;; POST with no content type — try params then body
      (= method :post)
      (or (get params "query")
          (get params "update")
          (when (:body request) (slurp (:body request)))))))

(defn- update-request?
  "Check if the request is a SPARQL Update (not query)."
  [request]
  (let [content-type (get-in request [:headers "content-type"] "")
        params (:params request)]
    (or (str/starts-with? content-type "application/sparql-update")
        (and (get params "update")
             (not (get params "query"))))))

;; ---------------------------------------------------------------------------
;; Query Execution & Serialization
;; ---------------------------------------------------------------------------

(defn- execute-tuple-query
  "Execute a SELECT query and serialize results."
  [^TupleQuery query accept-header]
  (let [fmt (negotiate-tuple-format accept-header)
        baos (ByteArrayOutputStream.)
        writer (QueryResultIO/createWriter fmt baos)]
    ;; evaluate(handler) streams results through the writer
    (.evaluate query writer)
    {:status 200
     :headers {"Content-Type" (str (format->content-type fmt) ";charset=utf-8")}
     :body (.toByteArray baos)}))

(defn- execute-graph-query
  "Execute a CONSTRUCT/DESCRIBE query and serialize results."
  [^GraphQuery query accept-header]
  ;; evaluate(handler) streams statements through the RDF writer
  (rdf-response (negotiate-rdf-format accept-header) false
                (fn [^RDFHandler h] (.evaluate query h))))

(defn- execute-boolean-query
  "Execute an ASK query and serialize results."
  [^BooleanQuery query accept-header]
  (let [fmt (negotiate-boolean-format accept-header)
        result (.evaluate query)
        baos (ByteArrayOutputStream.)
        writer (QueryResultIO/createBooleanWriter fmt baos)]
    (.handleBoolean writer result)
    {:status 200
     :headers {"Content-Type" (str (format->content-type fmt) ";charset=utf-8")}
     :body (.toByteArray baos)}))

(defn- with-visible-header
  "Add `X-Rama-Visible: true|false` (was the write confirmed visible to queries
   when the response was sent) when `visible?` is a boolean, i.e. the server
   waited for the write to apply."
  [response visible?]
  (cond-> response
    (boolean? visible?) (assoc-in [:headers "X-Rama-Visible"] (str visible?))))

(defn- execute-update
  "Execute a SPARQL Update operation (an autocommit on `conn`). With
   `--sync-commits`, the response carries X-Rama-Visible: false when the commit
   barrier timed out: the update is durable and will be applied, but a query
   sent now may not see it yet."
  [conn ^Update update]
  (.execute update)
  (with-visible-header {:status 200
                        :headers {"Content-Type" "text/plain;charset=utf-8"}
                        :body "Update successful"}
    (rsail/commit-visible? conn)))

;; ---------------------------------------------------------------------------
;; Ring Handlers
;; ---------------------------------------------------------------------------

(def default-server-options
  "Default security posture for the SPARQL endpoint.
   Read-only unless updates are explicitly enabled — a form-encoded POST is a
   CORS 'simple request', so any web page could otherwise fire a destructive
   `DELETE WHERE { ?s ?p ?o }` at a reachable server (finding C4)."
  {:allow-updates false   ; SPARQL Update and Graph Store writes rejected with 403 unless true
   :auth-token    nil     ; when set, updates require `Authorization: Bearer <token>`
   :cors-origin   "*"     ; Access-Control-Allow-Origin value
   :bind          "127.0.0.1" ; address the HTTP server listens on (start-sparql-server!)
   :max-body      (* 10 1024 1024) ; largest /sparql or JSON-LD request body in bytes (413 above); nil or 0: no limit
   :max-concurrent 32     ; /sparql and /data requests running at once (503 above); nil or 0: no limit
   ;; Graph Store writes (PUT/POST) load through rama-sail.bulk, which needs the
   ;; cluster (IPC or cluster manager) and module name; without them they are 501.
   :cluster       nil
   :module-name   nil})

(defn- sha-256 ^bytes [^String s]
  (.digest (MessageDigest/getInstance "SHA-256") (.getBytes s StandardCharsets/UTF_8)))

(defn- bearer-matches?
  "Whether the Authorization header is `Bearer <token>`, in constant time: it
   compares SHA-256 digests with MessageDigest/isEqual, so the time taken tells
   nothing about how much of the token, or of its length, a guess got right."
  [authorization token]
  (boolean (and authorization
                (MessageDigest/isEqual (sha-256 authorization)
                                       (sha-256 (str "Bearer " token))))))

(defn- authorized-update?
  "An update is authorized only when updates are enabled and, if an auth token
   is configured, the request carries a matching Bearer token. A configured
   token is a non-simple request header, so a cross-site simple POST cannot
   supply it — closing the CSRF hole even when updates are enabled."
  [request {:keys [allow-updates auth-token]}]
  (and allow-updates
       (or (nil? auth-token)
           (bearer-matches? (get-in request [:headers "authorization"]) auth-token))))

(defn make-sparql-handler
  "Create the SPARQL Protocol Ring handler.
   Takes a SailRepository that must already be initialized and a server-options
   map (see `default-server-options`)."
  ([^SailRepository repo] (make-sparql-handler repo default-server-options))
  ([^SailRepository repo options]
   (let [{:keys [allow-updates] :as opts} (merge default-server-options options)]
     (fn [request]
       (let [query-str (extract-query request)
             accept (get-in request [:headers "accept"] "*/*")]
         (cond
           (str/blank? query-str)
           {:status 400
            :headers {"Content-Type" "text/plain;charset=utf-8"}
            :body "Missing query parameter. Use ?query= or POST with application/sparql-query body."}

           ;; SPARQL Update requested but updates are disabled (read-only default)
           (and (update-request? request) (not allow-updates))
           {:status 403
            :headers {"Content-Type" "text/plain;charset=utf-8"}
            :body "SPARQL Update is disabled. Server is read-only; start with --allow-updates to enable."}

           ;; Updates enabled but this request is not authorized (missing/wrong token)
           (and (update-request? request) (not (authorized-update? request opts)))
           {:status 401
            :headers {"Content-Type" "text/plain;charset=utf-8"
                      "WWW-Authenticate" "Bearer"}
            :body "Unauthorized. SPARQL Update requires a valid Bearer token."}

           :else
           (let [conn (.getConnection repo)]
             (try
               (if (update-request? request)
                 ;; SPARQL Update (authorized above)
                 (let [update (.prepareUpdate conn QueryLanguage/SPARQL query-str)]
                   (execute-update conn update))
                 ;; SPARQL Query — detect type by preparing it
                 (let [query (.prepareQuery conn QueryLanguage/SPARQL query-str)]
                   (cond
                     (instance? TupleQuery query)
                     (execute-tuple-query query accept)

                     (instance? GraphQuery query)
                     (execute-graph-query query accept)

                     (instance? BooleanQuery query)
                     (execute-boolean-query query accept)

                     :else
                     {:status 400
                      :headers {"Content-Type" "text/plain;charset=utf-8"}
                      :body "Unsupported query type."})))
               (catch org.eclipse.rdf4j.query.MalformedQueryException e
                 (log/warn "Malformed SPARQL query:" (.getMessage e))
                 {:status 400
                  :headers {"Content-Type" "text/plain;charset=utf-8"}
                  :body (str "Malformed query: " (.getMessage e))})
               (catch org.eclipse.rdf4j.query.QueryInterruptedException e
                 (log/warn "Query timeout:" (.getMessage e))
                 ;; 503, not 408: the client's request was not itself slow to
                 ;; arrive; the server gave up evaluating it (server-side condition).
                 {:status 503
                  :headers {"Content-Type" "text/plain;charset=utf-8"}
                  :body "Query execution timed out."})
               (catch Exception e
                 (log/error e "SPARQL query execution error")
                 {:status 500
                  :headers {"Content-Type" "text/plain;charset=utf-8"}
                  :body (str "Internal error: " (.getMessage e))})
               (finally
                 (.close conn))))))))))

;; ---------------------------------------------------------------------------
;; SPARQL Graph Store HTTP Protocol (indirect graph identification)
;; ---------------------------------------------------------------------------

(def ^:private graph-store-upload-formats
  "Media types a PUT/POST body may have. The request names the graph, and the
   protocol does not define a quad payload, so N-Quads and TriG are left out;
   a JSON-LD body that puts triples in a named graph is a 400 (see
   `graph-body-handler`). Listed rather than looked up with Rio, which also
   maps text/plain to N-Triples: text/plain is a CORS simple-request type, so a
   cross-site page could send it without a preflight."
  {"text/turtle"           RDFFormat/TURTLE
   "application/x-turtle"  RDFFormat/TURTLE
   "application/n-triples" RDFFormat/NTRIPLES
   "application/rdf+xml"   RDFFormat/RDFXML
   "application/ld+json"   RDFFormat/JSONLD})

(defn- text-response [status body]
  {:status status
   :headers {"Content-Type" "text/plain;charset=utf-8"}
   :body body})

(defn- graph-store-target
  "The graph a Graph Store request names, from `?graph=<IRI>` or `?default`:
   {:ctx Resource (nil for the default graph) :ctx-str canonical string
    :iri string (nil for the default graph)}, or {:error response}."
  [request]
  (let [params (:query-params request)
        graph (get params "graph")
        default? (contains? params "default")]
    (cond
      (and graph default?)
      {:error (text-response 400 "Give either ?graph=<IRI> or ?default, not both.")}

      (and (nil? graph) (not default?))
      {:error (text-response 400 (str "Name the graph with ?graph=<IRI> or ?default. "
                                      "POST to the store itself (a new graph with a "
                                      "server-chosen IRI) is not supported."))}

      default?
      {:ctx nil :ctx-str ser/DEFAULT-CONTEXT-VAL :iri nil}

      :else
      (let [absolute? (try (.isAbsolute (ParsedIRI. ^String graph))
                           (catch java.net.URISyntaxException _ false))]
        (if absolute?
          (let [iri (.createIRI ser/VF ^String graph)]
            {:ctx iri :ctx-str (ser/val->str iri) :iri graph})
          {:error (text-response 400 (str "?graph must be an absolute IRI, got: " graph))})))))

(defn- contexts-array
  ^"[Lorg.eclipse.rdf4j.model.Resource;" [ctx]
  (into-array Resource [ctx]))

(defn- graph-exists?
  "Whether the graph has a statement. A quad store has no empty graphs, so an
   empty named graph does not exist. The default graph always exists."
  [^RepositoryConnection rc {:keys [ctx]}]
  (or (nil? ctx)
      (let [^Resource s nil ^IRI p nil ^Value o nil]
        (.hasStatement rc s p o false (contexts-array ctx)))))

(defn- body-media-type
  "The request's Content-Type without parameters, lowercased, or nil."
  [request]
  (some-> (get-in request [:headers "content-type"])
          (str/split #";") first str/trim str/lower-case))

(defn- upload-format
  "The RDFFormat of the request body from its Content-Type, or nil."
  ^RDFFormat [request]
  (graph-store-upload-formats (body-media-type request)))

(defn- request-base-iri
  "Base IRI for relative IRIs in a body: the graph IRI, or for the default graph
   the request URL without its query."
  [request {:keys [iri]}]
  (or iri
      (str (name (or (:scheme request) :http)) "://"
           (or (get-in request [:headers "host"])
               (str (or (:server-name request) "localhost")
                    (when-let [port (:server-port request)] (str ":" port))))
           (:uri request))))

(defn- graph-body-handler
  "An RDFHandler that calls `f` with each triple of a Graph Store body. The
   request names the graph, so a statement the body puts in a named graph
   (JSON-LD can) throws RDFParseException rather than being moved into it."
  [f]
  (proxy [AbstractRDFHandler] []
    (handleStatement [^Statement st]
      (when-let [g (.getContext st)]
        (throw (RDFParseException.
                (str "the body puts triples in the named graph " g
                     "; a Graph Store body holds the triples of the one graph the request names"))))
      (f st))))

(defn- load-into-graph!
  "Parse `in` as `fmt` and append every triple to graph `ctx-str` through the
   bulk loader `ldr`. Throws RDFParseException on a malformed body; the chunks
   appended before the error stay (@(:count ldr) says how many quads)."
  [ldr ^InputStream in ^RDFFormat fmt ^String base ctx-str]
  (let [parser (bulk/create-parser fmt)]
    (.setRDFHandler parser
                    (graph-body-handler
                     (fn [^Statement st]
                       (bulk/add-quad! ldr [(ser/val->str (.getSubject st))
                                            (ser/val->str (.getPredicate st))
                                            (ser/val->str (.getObject st))
                                            ctx-str]))))
    (.parse parser in base)))

(defn- validate-body!
  "Parse `file` as `fmt` without storing anything. Throws RDFParseException."
  [^File file ^RDFFormat fmt ^String base]
  (let [parser (bulk/create-parser fmt)]
    (.setRDFHandler parser (graph-body-handler (fn [_])))
    (with-open [in (io/input-stream file)]
      (.parse parser in base))))

(defn- parse-error-message
  "The parse error's message, and its cause's: the JSON-LD parser says only
   \"Could not parse JSONLD\" and puts the reason in the cause."
  [^Throwable e]
  (let [msg (.getMessage e)
        cause (some-> (ex-cause e) .getMessage)]
    (if (and cause (not (str/includes? (str msg) cause)))
      (str msg ": " cause)
      msg)))

(defn- parse-error-response [^RDFFormat fmt ^Exception e appended]
  (text-response 400 (str "Could not parse the request body as " (.getName fmt) ": "
                          (parse-error-message e)
                          (when (pos? appended)
                            (str "\n" appended " triples from before the error were added.")))))

(defn- graph-store-get [^SailRepository repo request target]
  (with-open [rc (.getConnection repo)]
    (if-not (graph-exists? rc target)
      (text-response 404 (str "No graph " (:iri target) "."))
      (rdf-response (negotiate-rdf-format (get-in request [:headers "accept"] "*/*")) true
                    (fn [^RDFHandler h] (.export rc h (contexts-array (:ctx target))))))))

(defn- await-visible!
  "Wait until the indexer has applied the write: true, or false when the wait
   timed out (the write is durable and will be applied; the response says so
   with X-Rama-Visible: false). Any other failure is thrown."
  [cluster module-name]
  (try
    (bulk/await-applied! cluster module-name)
    true
    (catch clojure.lang.ExceptionInfo e
      (if (::bulk/timeout (ex-data e))
        (do (log/warn "Graph Store write appended, but not yet applied:" (.getMessage e))
            false)
        (throw e)))))

(defn- graph-store-delete [^SailRepository repo {:keys [cluster module-name]} target]
  (with-open [rc (.getConnection repo)]
    (if-not (graph-exists? rc target)
      (text-response 404 (str "No graph " (:iri target) "."))
      (do
        ;; A clear outside a transaction is its own commit (one :commit record).
        (.clear rc (contexts-array (:ctx target)))
        (with-visible-header {:status 204 :headers {}}
          (await-visible! cluster module-name))))))

(defn- graph-store-post
  "Add the body's triples to the graph, streaming: the body is never held in
   memory (except JSON-LD, which the parser reads whole; wrap-max-body limits
   it). A malformed body is a 400, and the chunks appended before the parse
   error stay; the response says how many triples that was."
  [^SailRepository repo {:keys [cluster module-name]} request target ^RDFFormat fmt]
  (let [existed? (with-open [rc (.getConnection repo)] (graph-exists? rc target))
        ldr (bulk/loader cluster module-name)]
    (try
      (with-open [^InputStream in (or (:body request) (java.io.ByteArrayInputStream. (byte-array 0)))]
        (load-into-graph! ldr in fmt (request-base-iri request target) (:ctx-str target)))
      (let [{:keys [count]} (bulk/finish! ldr)
            visible? (await-visible! cluster module-name)]
        (log/info "Graph Store POST" (or (:iri target) "default graph") ":" count "triples")
        (with-visible-header {:status (if (and (not existed?) (pos? count)) 201 204) :headers {}}
          visible?))
      (catch RDFParseException e
        (let [appended @(:count ldr)]
          (with-visible-header (parse-error-response fmt e appended)
            (when (pos? appended) (await-visible! cluster module-name))))))))

(defn- graph-store-put
  "Replace the graph with the body's triples. The body is spooled to a temp file
   and parsed once before the graph is touched, so a malformed body is a 400
   that changes nothing. Then the graph is cleared and the file loaded; the
   clear is a commit record ahead of the load's, and the indexer applies them in
   order, so readers see the old graph, then an empty one filling up."
  [^SailRepository repo {:keys [cluster module-name]} request target ^RDFFormat fmt]
  (let [tmp (File/createTempFile "rama-sail-graph-put-" ".rdf")
        base (request-base-iri request target)]
    (try
      (with-open [^InputStream in (or (:body request) (java.io.ByteArrayInputStream. (byte-array 0)))]
        (io/copy in tmp))
      (if-let [parse-error (try (validate-body! tmp fmt base) nil
                                (catch RDFParseException e e))]
        (parse-error-response fmt parse-error 0)
        (let [existed? (with-open [rc (.getConnection repo)]
                         (let [e? (graph-exists? rc target)]
                           (when e? (.clear rc (contexts-array (:ctx target))))
                           e?))
              ldr (bulk/loader cluster module-name)
              _ (with-open [in (io/input-stream tmp)]
                  (load-into-graph! ldr in fmt base (:ctx-str target)))
              {:keys [count]} (bulk/finish! ldr)
              visible? (await-visible! cluster module-name)]
          (log/info "Graph Store PUT" (or (:iri target) "default graph") ":" count "triples")
          (with-visible-header {:status (if (and (not existed?) (pos? count)) 201 204) :headers {}}
            visible?)))
      (finally
        (.delete tmp)))))

(defn- write-denied-response
  "nil when a write is allowed, else the 403 (writes disabled) or 401 (missing
   or wrong Bearer token) response. `what` names the operation in the message."
  [request {:keys [allow-updates] :as opts} what]
  (cond
    (not allow-updates)
    (text-response 403 (str what " is disabled. Server is read-only; start with --allow-updates to enable."))

    (not (authorized-update? request opts))
    (assoc-in (text-response 401 (str "Unauthorized. " what " requires a valid Bearer token."))
              [:headers "WWW-Authenticate"] "Bearer")))

(defn make-graph-store-handler
  "Ring handler for the SPARQL 1.1 Graph Store HTTP Protocol, indirect
   identification: `?graph=<IRI>` or `?default` names the graph.

     GET / HEAD - the graph, in the format the Accept header asks for (Turtle by
                  default; JSON-LD is 406 for a graph with a triple term).
                  404 for a named graph with no triples.
     PUT        - replace the graph with the body (201 if it did not exist, else 204)
     POST       - add the body to the graph (201 if it did not exist, else 204)
     DELETE     - drop the graph (204; 404 for a named graph with no triples)

   A body is Turtle, N-Triples, RDF/XML or JSON-LD (415 otherwise); a JSON-LD
   body that names a graph of its own is a 400. Writes are gated like
   SPARQL Update (`:allow-updates`, `:auth-token`), go through rama-sail.bulk,
   and return once the indexer has applied them, so a query sent after the
   response sees the change; if that wait times out (after an hour) the write
   still succeeds, with X-Rama-Visible: false. Writes to one graph are
   serialized within this server; they are not ordered against other writers'
   commits to it."
  ([^SailRepository repo] (make-graph-store-handler repo default-server-options))
  ([^SailRepository repo options]
   (let [opts (merge default-server-options options)
         ;; One lock per graph: two PUTs to the same graph would otherwise
         ;; interleave their clear and load records.
         graph-locks (ConcurrentHashMap.)
         lock-for (fn [ctx-str]
                    (.computeIfAbsent graph-locks ctx-str
                                      (reify Function (apply [_ _] (Object.)))))]
     (fn [request]
       (let [method (:request-method request)
             {:keys [error] :as target} (graph-store-target request)
             write? (contains? #{:put :post :delete} method)
             denied (when write? (write-denied-response request opts "Graph Store write"))]
         (cond
           (not (contains? #{:get :head :put :post :delete} method))
           (assoc-in (text-response 405 "Method not allowed.")
                     [:headers "Allow"] "GET, HEAD, PUT, POST, DELETE, OPTIONS")

           error error

           denied denied

           (and write? (not (and (:cluster opts) (:module-name opts))))
           (text-response 501 "Graph Store writes are not configured on this server (no cluster handle).")

           (and (#{:put :post} method) (nil? (upload-format request)))
           (text-response 415 (str "Unsupported Content-Type "
                                   (pr-str (get-in request [:headers "content-type"]))
                                   ". Send text/turtle, application/n-triples, application/rdf+xml or application/ld+json."))

           :else
           (try
             (case method
               :get    (graph-store-get repo request target)
               :head   (dissoc (graph-store-get repo request target) :body)
               :delete (locking (lock-for (:ctx-str target))
                         (graph-store-delete repo opts target))
               :post   (locking (lock-for (:ctx-str target))
                         (graph-store-post repo opts request target (upload-format request)))
               :put    (locking (lock-for (:ctx-str target))
                         (graph-store-put repo opts request target (upload-format request))))
             (catch org.eclipse.rdf4j.query.QueryInterruptedException e
               (log/warn "Graph Store request timed out:" (.getMessage e))
               (text-response 503 "Request timed out."))
             (catch Exception e
               (log/error e "Graph Store request error")
               (text-response 500 (str "Internal error: " (.getMessage e)))))))))))

;; ---------------------------------------------------------------------------
;; Middleware
;; ---------------------------------------------------------------------------

(defn wrap-cors
  "Add CORS headers to allow cross-origin requests from gdotv and browsers.
   `cors-origin` is the Access-Control-Allow-Origin value (default \"*\"). Set a
   specific origin when SPARQL Update is enabled so a wildcard does not expose
   the mutating endpoint to arbitrary web pages (finding C4)."
  ([handler] (wrap-cors handler "*"))
  ([handler cors-origin]
   (let [cors-headers {"Access-Control-Allow-Origin"  cors-origin
                       "Access-Control-Allow-Methods" "GET, HEAD, POST, PUT, DELETE, OPTIONS"
                       "Access-Control-Allow-Headers" "Content-Type, Accept, Authorization"
                       ;; let browser clients read the write-visibility and back-off headers
                       "Access-Control-Expose-Headers" "X-Rama-Visible, Retry-After"}]
     (fn [request]
       (if (= (:request-method request) :options)
         ;; Preflight
         {:status 204
          :headers (assoc cors-headers "Access-Control-Max-Age" "86400")}
         ;; Normal request
         (update (handler request) :headers merge cors-headers))))))

(defn wrap-max-body
  "Answer 413 when a /sparql request body, or a JSON-LD body anywhere, is larger
   than `max-bytes` (nil or 0: no limit): at once when Content-Length says so,
   else after reading max-bytes + 1 bytes. The body is read here and handed on
   in memory; /sparql and the JSON-LD parser read it whole anyway. Other Graph
   Store bodies stream and are not limited."
  [handler max-bytes]
  (if-not (and max-bytes (pos? max-bytes))
    handler
    (let [too-large (text-response 413 (str "Request body larger than " max-bytes
                                            " bytes (the server's --max-body)."))]
      (fn [request]
        (if-not (and (:body request)
                     (or (= "/sparql" (:uri request))
                         (= "application/ld+json" (body-media-type request))))
          (handler request)
          (let [declared (some-> (get-in request [:headers "content-length"]) str/trim parse-long)]
            (if (and declared (> declared max-bytes))
              too-large
              (let [buf (.readNBytes ^InputStream (:body request) (int (inc max-bytes)))]
                (if (> (alength buf) max-bytes)
                  too-large
                  (handler (assoc request :body (ByteArrayInputStream. buf))))))))))))

(def ^:private limited-uris #{"/sparql" "/data" "/rdf-graphs/service"})

(defn wrap-concurrency-limit
  "Run at most `max-concurrent` /sparql and Graph Store requests at once (nil or
   0: no limit). A request that finds no free slot within `wait-ms` (default
   1 s) gets 503 with Retry-After. /health, /metrics and / are never limited."
  ([handler max-concurrent] (wrap-concurrency-limit handler max-concurrent 1000))
  ([handler max-concurrent wait-ms]
   (if-not (and max-concurrent (pos? max-concurrent))
     handler
     (let [slots (Semaphore. (int max-concurrent) true)]
       (fn [request]
         (cond
           (not (limited-uris (:uri request)))
           (handler request)

           (.tryAcquire slots (long wait-ms) TimeUnit/MILLISECONDS)
           (try (handler request) (finally (.release slots)))

           :else
           (do (log/warn "Busy: more than" max-concurrent "requests running; answering 503")
               (assoc-in (text-response 503 (str "Server busy: " max-concurrent
                                                 " requests are already running. Retry shortly."))
                         [:headers "Retry-After"] "1"))))))))

(defn wrap-request-logging
  "Log incoming SPARQL requests."
  [handler]
  (fn [request]
    (let [start (System/currentTimeMillis)
          response (handler request)
          elapsed (- (System/currentTimeMillis) start)]
      (log/info (str (:request-method request) " " (:uri request)
                     " → " (:status response) " (" elapsed "ms)"))
      response)))

;; ---------------------------------------------------------------------------
;; Server Lifecycle
;; ---------------------------------------------------------------------------

(defn build-app
  "Build the full Ring application with middleware.
   `options` (see `default-server-options`) controls update authorization, the
   CORS origin, the /sparql body limit and the concurrency limit; defaults to a
   read-only, wildcard-CORS posture."
  ([^SailRepository repo] (build-app repo default-server-options))
  ([^SailRepository repo options]
   (let [opts (merge default-server-options options)
         sparql-handler (make-sparql-handler repo opts)
         graph-store-handler (make-graph-store-handler repo opts)]
     (-> (fn [request]
           (case (:uri request)
             "/sparql"  (sparql-handler request)
             ;; /rdf-graphs/service is where RDF4J's server and clients look for it
             ("/data" "/rdf-graphs/service") (graph-store-handler request)
             "/health"  {:status 200
                         :headers {"Content-Type" "text/plain;charset=utf-8"}
                         :body "OK"}
             "/metrics" (try
                          {:status 200
                           :headers {"Content-Type" "text/plain; version=0.0.4; charset=utf-8"}
                           :body (metrics/metrics-text)}
                          (catch Exception e
                            (log/error e "Error serving metrics")
                            {:status 500
                             :headers {"Content-Type" "text/plain;charset=utf-8"}
                             :body "Internal error"}))
             "/"        {:status 200
                         :headers {"Content-Type" "text/plain;charset=utf-8"}
                         :body "Rama Sail SPARQL Endpoint. Query at /sparql\n\nEndpoints:\n  /sparql  - SPARQL Protocol\n  /data    - SPARQL Graph Store Protocol (?graph=<IRI> or ?default)\n  /health  - Health check\n  /metrics - Prometheus metrics"}
             {:status 404
              :headers {"Content-Type" "text/plain;charset=utf-8"}
              :body "Not found. SPARQL endpoint is at /sparql"}))
         wrap-params
         (wrap-max-body (:max-body opts))
         ;; outside the body limit: at most max-concurrent bodies are buffered
         (wrap-concurrency-limit (:max-concurrent opts))
         (wrap-cors (:cors-origin opts))
         wrap-request-logging))))

(defn start-sparql-server!
  "Start the SPARQL Protocol HTTP server.
   Takes a SailRepository, port number, and optional server-options map
   (see `default-server-options`). Listens on `:bind` (default 127.0.0.1, this
   machine only; \"0.0.0.0\" for every interface).
   Returns the Jetty server instance."
  ([^SailRepository repo port] (start-sparql-server! repo port default-server-options))
  ([^SailRepository repo port options]
   (let [opts (merge default-server-options options)
         app (build-app repo opts)]
     (log/info (str "Starting SPARQL endpoint on " (:bind opts) ":" port "..."))
     (jetty/run-jetty app {:host (:bind opts) :port port :join? false}))))

(defn stop-sparql-server!
  "Stop the Jetty server."
  [^org.eclipse.jetty.server.Server server]
  (when server
    (.stop server)
    (log/info "SPARQL endpoint stopped.")))

;; ---------------------------------------------------------------------------
;; CLI Entry Point
;; ---------------------------------------------------------------------------

(defn- parse-long-arg
  "parse-long but fail fast with a clear message instead of NPE/nil on bad input."
  [flag val]
  (or (and val (parse-long val))
      (throw (ex-info (str "Flag " flag " requires an integer value, got: " (pr-str val)) {}))))

(defn- parse-args
  "Parse CLI arguments into a config map.
   Value flags consume the next arg; `--allow-updates` and `--sync-commits`
   are boolean flags. `--host` is the Rama conductor (cluster mode); `--bind` is
   the address the HTTP server listens on."
  [args]
  (loop [args (seq args)
         config {:mode "ipc" :port 7200 :rama-port 1973
                 :allow-updates false :sync-commits false
                 :auth-token nil :cors-origin "*"
                 :bind (:bind default-server-options)
                 :max-body (:max-body default-server-options)
                 :max-concurrent (:max-concurrent default-server-options)}]
    (if-not args
      config
      (let [[flag val & more] args]
        (case flag
          "--port"          (recur more (assoc config :port (parse-long-arg flag val)))
          "--mode"          (recur more (assoc config :mode val))
          "--host"          (recur more (assoc config :host val))
          "--rama-port"     (recur more (assoc config :rama-port (parse-long-arg flag val)))
          "--allow-updates" (recur (next args) (assoc config :allow-updates true))
          "--sync-commits"  (recur (next args) (assoc config :sync-commits true))
          "--auth-token"    (recur more (assoc config :auth-token val))
          "--cors-origin"   (recur more (assoc config :cors-origin val))
          "--bind"          (recur more (assoc config :bind val))
          "--max-body"      (recur more (assoc config :max-body (parse-long-arg flag val)))
          "--max-concurrent" (recur more (assoc config :max-concurrent (parse-long-arg flag val)))
          ;; skip unknown flags (advance by one)
          (recur (next args) config))))))

(defn -main [& args]
  (let [config (parse-args args)
        _ (println "Rama Sail SPARQL Endpoint")
        _ (println (str "Mode: " (:mode config) ", Port: " (:port config)))
        conn-state (case (:mode config)
                     "ipc" (do
                             (println "Starting IPC cluster...")
                             (conn/start-ipc! {:sync-commits (:sync-commits config)}))
                     "cluster" (do
                                 (println (str "Connecting to cluster at "
                                               (or (:host config) "localhost") ":"
                                               (:rama-port config) "..."))
                                 (conn/start-cluster!
                                  {:host (or (:host config) "localhost")
                                   :port (:rama-port config)
                                   :sync-commits (:sync-commits config)})))
        repo (:repo conn-state)
        server-options {:allow-updates (:allow-updates config)
                        :auth-token    (:auth-token config)
                        :cors-origin   (:cors-origin config)
                        :bind          (:bind config)
                        :max-body      (:max-body config)
                        :max-concurrent (:max-concurrent config)
                        :cluster       (or (:ipc conn-state) (:manager conn-state))
                        :module-name   conn/module-name}
        server (start-sparql-server! repo (:port config) server-options)]

    ;; Surface the security posture and warn on the risky combination:
    ;; writable + wildcard CORS + no token = any web page can mutate the store.
    (println (str "Updates: " (if (:allow-updates config) "ENABLED" "disabled (read-only)")))
    (println (str "SPARQL UPDATE: " (if (:sync-commits config)
                                      "returns once the change is visible (--sync-commits)"
                                      "returns before the change is visible (add --sync-commits to wait)")))
    (when (:allow-updates config)
      (if (:auth-token config)
        (println "Update auth: Bearer token required")
        (println "Update auth: NONE — anyone who can reach this port can modify data"))
      (when (and (= "*" (:cors-origin config)) (not (:auth-token config)))
        (println "WARNING: updates enabled with wildcard CORS and no --auth-token; any web")
        (println "         page can issue mutating requests. Set --auth-token and/or --cors-origin.")))
    (println (str "Listening on " (:bind config) ":" (:port config)
                  (when (#{"127.0.0.1" "localhost" "::1"} (:bind config))
                    " (this machine only; --bind 0.0.0.0 for every interface)")))
    (println (str "Limits: /sparql body " (if (pos? (or (:max-body config) 0)) (str (:max-body config) " bytes") "unlimited")
                  ", " (if (pos? (or (:max-concurrent config) 0)) (:max-concurrent config) "unlimited")
                  " concurrent requests"))
    (println (str "SPARQL endpoint ready at http://localhost:" (:port config) "/sparql"))
    (println (str "Graph Store at http://localhost:" (:port config) "/data?graph=<IRI> or ?default"))
    (println (str "Health check at http://localhost:" (:port config) "/health"))
    (println (str "Prometheus metrics at http://localhost:" (:port config) "/metrics"))
    (println "Connect gdotv as 'Eclipse RDF4J' → localhost:" (:port config))

    ;; Shutdown hook
    (.addShutdownHook
     (Runtime/getRuntime)
     (Thread. ^Runnable
      (fn []
        (println "Shutting down...")
        (stop-sparql-server! server)
        (conn/stop! conn-state))))

    ;; Block main thread
    (.join ^org.eclipse.jetty.server.Server server)))
