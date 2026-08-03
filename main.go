package main

import (
	"context"
	"log"
	"net/http"
	"os/signal"
	"strconv"
	"syscall"
	"time"
)

func main() {
	port := env("PORT", "8103")
	bind := env("BIND", "0.0.0.0")
	dbURL := env("DB_URL", "postgres://db:db@127.0.0.1:5439/chat?sslmode=disable")
	encKey := env("ENCRYPTION_KEY", "AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA=")
	kafkaBootstrap := env("KAFKA_BOOTSTRAP", "localhost:9092")
	kafkaGroup := env("KAFKA_GROUP", "byz-compact")
	turnsTopic := env("KAFKA_TOPIC_TURNS", "byz.chat.turn")
	contextTopic := env("KAFKA_TOPIC_CONTEXT", "byz.chat.context")
	kafkaProduce := envBool("KAFKA_ENABLED", true)

	enc, err := NewCredentialEncryption(encKey)
	if err != nil {
		log.Fatalf("encryption: %v", err)
	}

	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	store, err := OpenStore(ctx, dbURL, enc)
	if err != nil {
		log.Fatalf("db: %v", err)
	}
	defer store.Close()

	pub, err := NewKafkaPublisher(splitCSV(kafkaBootstrap), kafkaProduce, contextTopic)
	if err != nil {
		log.Fatalf("kafka producer: %v", err)
	}
	defer pub.Close()
	publisher = pub

	compactor := &Compactor{
		store: store,
		thresholds: CompactThresholds{
			TokenThreshold: envInt("COMPACT_TOKEN_THRESHOLD", 2500),
			MinTurns:       envInt("COMPACT_MIN_TURNS", 16),
			TailTurns:      envInt("COMPACT_TAIL_TURNS", 10),
		},
		envAPIKey:  env("XAI_API_KEY", ""),
		envBaseURL: env("GROK_API_BASE", "https://api.x.ai/v1"),
		envModel:   env("GROK_MODEL", "grok-4.5"),
	}

	logs := NewLogBuffer()
	teeStdLog(logs, "byz-compact")

	mux := http.NewServeMux()
	mux.HandleFunc("/healthz", withCORS(func(w http.ResponseWriter, r *http.Request) {
		writeJSON(w, http.StatusOK, map[string]string{"status": "UP"})
	}))
	mux.HandleFunc("/actuator/health", withCORS(func(w http.ResponseWriter, r *http.Request) {
		status := http.StatusOK
		body := map[string]any{
			"status":           "UP",
			"tokenThreshold":   compactor.thresholds.TokenThreshold,
			"minUncoveredTurns": compactor.thresholds.MinTurns,
			"tailTurns":        compactor.thresholds.TailTurns,
		}
		if err := store.Ping(r.Context()); err != nil {
			status = http.StatusServiceUnavailable
			body["status"] = "DOWN"
			body["detail"] = "database unreachable"
		}
		writeJSON(w, status, body)
	}))
	mux.HandleFunc("/api/v1/admin/logs", withCORS(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodGet {
			w.WriteHeader(http.StatusMethodNotAllowed)
			return
		}
		lines := 200
		if v := r.URL.Query().Get("lines"); v != "" {
			if n, err := strconv.Atoi(v); err == nil {
				lines = n
			}
		}
		writeJSON(w, http.StatusOK, logs.Tail(lines, r.URL.Query().Get("level")))
	}))

	addr := bind + ":" + port
	srv := &http.Server{Addr: addr, Handler: mux, ReadHeaderTimeout: 10 * time.Second}
	go func() {
		log.Printf("byz-compact listening on http://%s group=%s turns=%s context=%s threshold=%d minTurns=%d tail=%d",
			addr, kafkaGroup, turnsTopic, contextTopic,
			compactor.thresholds.TokenThreshold, compactor.thresholds.MinTurns, compactor.thresholds.TailTurns)
		logs.Add("INFO", "byz-compact", "listening on "+addr, nil)
		if err := srv.ListenAndServe(); err != nil && err != http.ErrServerClosed {
			log.Fatalf("http: %v", err)
		}
	}()

	go func() {
		if err := runConsumer(ctx, splitCSV(kafkaBootstrap), kafkaGroup, turnsTopic, compactor); err != nil && ctx.Err() == nil {
			log.Printf("consumer stopped: %v", err)
		}
	}()

	<-ctx.Done()
	shutdown, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	_ = srv.Shutdown(shutdown)
	log.Printf("shutdown")
}
