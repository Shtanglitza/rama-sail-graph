(ns rama-sail.server.limits-test
  "Unit tests (no IPC) for the SPARQL server's hardening: Bearer token check,
   /sparql body limit, concurrency limit, CLI flags and the listen address."
  (:require [clojure.test :refer [deftest is testing]]
            [rama-sail.server.sparql :as sparql]
            [ring.middleware.params :refer [wrap-params]])
  (:import (java.io ByteArrayInputStream InputStream)
           (java.util.concurrent CountDownLatch TimeUnit)))

(defn- body [^String s] (ByteArrayInputStream. (.getBytes s "UTF-8")))

(def ^:private unreadable
  "A body that fails the test if anything reads it."
  (proxy [InputStream] []
    (read
      ([] (throw (AssertionError. "body was read")))
      ([_] (throw (AssertionError. "body was read")))
      ([_ _ _] (throw (AssertionError. "body was read"))))
    (readNBytes
      ([_] (throw (AssertionError. "body was read")))
      ([_ _ _] (throw (AssertionError. "body was read"))))))

(deftest test-bearer-token-check
  (let [matches? #'sparql/bearer-matches?]
    (is (true? (matches? "Bearer s3cret" "s3cret")))
    (doseq [header [nil "" "Bearer" "Bearer s3cre" "Bearer s3cret " "Bearer s3crett" "bearer s3cret" "s3cret"]]
      (is (false? (matches? header "s3cret")) (pr-str header)))))

(deftest test-max-body
  (let [echo (fn [req] {:status 200 :body (slurp (:body req))})
        app (sparql/wrap-max-body echo 10)]
    (testing "a body up to the limit is handed on whole"
      (is (= {:status 200 :body "0123456789"}
             (app {:uri "/sparql" :headers {} :body (body "0123456789")}))))
    (testing "a Content-Length over the limit is 413 without reading the body"
      (is (= 413 (:status (app {:uri "/sparql" :headers {"content-length" "11"} :body unreadable})))))
    (testing "a body over the limit without Content-Length is 413"
      (is (= 413 (:status (app {:uri "/sparql" :headers {} :body (body "0123456789A")})))))
    (testing "a Content-Length that understates the body is caught too"
      (is (= 413 (:status (app {:uri "/sparql" :headers {"content-length" "3"} :body (body "0123456789A")})))))
    (testing "/data streams its bodies and is not limited"
      (is (= 200 (:status (app {:uri "/data" :headers {} :body (body (apply str (repeat 100 "x")))})))))
    (testing "0 or nil means no limit"
      (doseq [limit [0 nil]]
        (is (= 200 (:status ((sparql/wrap-max-body echo limit)
                             {:uri "/sparql" :headers {} :body (body (apply str (repeat 100 "x")))})))))))
  (testing "a form-encoded body still reaches the params (wrap-params reads the buffered copy)"
    (let [app (-> (fn [req] {:status 200 :body (get-in req [:params "query"])})
                  wrap-params
                  (sparql/wrap-max-body 100))
          req (fn [b] {:request-method :post :uri "/sparql"
                       :headers {"content-type" "application/x-www-form-urlencoded"}
                       :body (body b)})]
      (is (= "ASK {}" (:body (app (req "query=ASK%20%7B%7D")))))
      (is (= 413 (:status (app (req (str "query=" (apply str (repeat 100 "x")))))))))))

(deftest test-concurrency-limit
  (let [started (CountDownLatch. 2)
        release (CountDownLatch. 1)
        handler (fn [req]
                  (when (= "/sparql" (:uri req))
                    (.countDown started)
                    (.await release 10 TimeUnit/SECONDS))
                  {:status 200})
        app (sparql/wrap-concurrency-limit handler 2 50)
        running [(future (app {:uri "/sparql"})) (future (app {:uri "/sparql"}))]]
    (try
      (is (.await started 5 TimeUnit/SECONDS) "both slots taken")
      (testing "a request beyond the limit waits, then gets 503 with Retry-After"
        (let [resp (app {:uri "/data"})]
          (is (= 503 (:status resp)))
          (is (= "1" (get-in resp [:headers "Retry-After"])))))
      (testing "/health and /metrics are never limited"
        (is (= 200 (:status (app {:uri "/health"}))))
        (is (= 200 (:status (app {:uri "/metrics"})))))
      (finally (.countDown release)))
    (is (= [200 200] (map #(:status (deref % 5000 nil)) running)))
    (testing "a freed slot is available again"
      (is (= 200 (:status (app {:uri "/sparql"}))))))
  (testing "0 or nil means no limit"
    (let [h (fn [_] {:status 200})]
      (is (identical? h (sparql/wrap-concurrency-limit h 0)))
      (is (identical? h (sparql/wrap-concurrency-limit h nil))))))

(deftest test-cors-exposes-headers
  (let [resp ((sparql/wrap-cors (fn [_] {:status 200 :headers {}})) {:request-method :get})]
    (is (= "X-Rama-Visible, Retry-After" (get-in resp [:headers "Access-Control-Expose-Headers"])))))

(deftest test-cli-flags
  (let [parse #'sparql/parse-args]
    (testing "defaults: this machine only, 10 MB bodies, 32 requests at once"
      (is (= {:bind "127.0.0.1" :max-body (* 10 1024 1024) :max-concurrent 32}
             (select-keys (parse []) [:bind :max-body :max-concurrent]))))
    (testing "--bind is the listen address; --host stays the Rama conductor"
      (is (= {:bind "0.0.0.0" :host "conductor" :max-body 0 :max-concurrent 8}
             (select-keys (parse ["--mode" "cluster" "--host" "conductor" "--bind" "0.0.0.0"
                                  "--max-body" "0" "--max-concurrent" "8"])
                          [:bind :host :max-body :max-concurrent]))))
    (testing "a non-integer limit fails fast"
      (is (thrown? clojure.lang.ExceptionInfo (parse ["--max-body" "10MB"]))))))

(deftest test-listens-on-loopback-by-default
  (doseq [[opts host] [[{} "127.0.0.1"] [{:bind "0.0.0.0"} "0.0.0.0"]]]
    (let [server (sparql/start-sparql-server! nil 0 opts)]
      (try
        (is (= host (.getHost ^org.eclipse.jetty.server.ServerConnector
                     (first (.getConnectors ^org.eclipse.jetty.server.Server server)))))
        (finally (sparql/stop-sparql-server! server))))))
