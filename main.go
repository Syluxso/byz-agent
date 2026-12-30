package main

import (
	"github.com/Syluxso/byz-platform/iam"

	"context"
	"log"
	"net/http"
	"os/signal"
	"strconv"
	"strings"
	"syscall"
	"time"
)

func main() {
	port := env("PORT", "8103")
	bind := env("BIND", "0.0.0.0")
	dbURL := env("DB_URL", "postgres://db:db@127.0.0.1:5439/chat?sslmode=disable")
	encKey := env("ENCRYPTION_KEY", "AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA=")
	kafkaBootstrap := env("KAFKA_BOOTSTRAP", "localhost:9092")
	kafkaGroup := env("KAFKA_GROUP", "byz-agent")
	turnsTopic := env("KAFKA_TOPIC_TURNS", "byz.chat.turn")
	runsTopic := env("KAFKA_TOPIC_RUNS", "byz.chat.run")
	contextTopic := env("KAFKA_TOPIC_CONTEXT", "byz.chat.context")
	conversationsTopic := env("KAFKA_TOPIC_CONVERSATIONS", "byz.chat.conversation")
	toolsTopic := env("KAFKA_TOPIC_TOOLS", "byz.agent.tool")
	kafkaProduce := envBool("KAFKA_ENABLED", true)
	envAPIKey := env("XAI_API_KEY", "")
	envBaseURL := env("GROK_API_BASE", "https://api.x.ai/v1")
	envModel := env("GROK_MODEL", "grok-4.5")
	fetchURI := env("BYZ_FETCH_URI", "http://127.0.0.1:8104")
	searchURI := env("BYZ_SEARCH_URI", "http://127.0.0.1:8099")
	directoryURI := env("BYZ_DIRECTORY_URI", "http://127.0.0.1:8086")
	iamURL := env("IAM_URL", "http://127.0.0.1:8082")
	iamClientID := env("IAM_CLIENT_ID", "")
	iamClientSecret := env("IAM_CLIENT_SECRET", "")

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

	pub, err := NewKafkaPublisher(splitCSV(kafkaBootstrap), kafkaProduce, contextTopic, conversationsTopic, turnsTopic, runsTopic, toolsTopic)
	if err != nil {
		log.Fatalf("kafka producer: %v", err)
	}
	log.Printf("kafka tools topic=%s", toolsTopic)
	defer pub.Close()
	publisher = pub

	compactor := &Compactor{
		store: store,
		thresholds: CompactThresholds{
			TokenThreshold: envInt("COMPACT_TOKEN_THRESHOLD", 2500),
			MinTurns:       envInt("COMPACT_MIN_TURNS", 16),
			TailTurns:      envInt("COMPACT_TAIL_TURNS", 10),
		},
		envAPIKey:  envAPIKey,
		envBaseURL: envBaseURL,
		envModel:   envModel,
	}
	iamTokens := NewIAMTokenSource(iamURL, iamClientID, iamClientSecret)
	fetchClient := NewFetchClient(fetchURI, iamTokens)
	searchClient := NewSearchClient(searchURI, iamTokens)
	directoryClient := NewDirectoryClient(directoryURI, iamTokens)
	if fetchClient.Enabled() {
		log.Printf("fetch_url tool enabled via %s (IAM clientId=%s)", fetchURI, iamClientID)
	} else {
		log.Printf("fetch_url tool disabled (set BYZ_FETCH_URI + IAM_URL + IAM_CLIENT_ID + IAM_CLIENT_SECRET)")
	}
	if searchClient.Enabled() {
		log.Printf("search tool enabled via %s (IAM clientId=%s; scopes from chat run)", searchURI, iamClientID)
	} else {
		log.Printf("search tool disabled (set BYZ_SEARCH_URI + IAM_URL + IAM_CLIENT_ID + IAM_CLIENT_SECRET)")
	}
	if directoryClient.Enabled() {
		log.Printf("directory_me tool enabled via %s (IAM clientId=%s; scopes from chat run)", directoryURI, iamClientID)
	} else {
		log.Printf("directory_me tool disabled (set BYZ_DIRECTORY_URI + IAM credentials)")
	}
	executor := &RunExecutor{
		store:      store,
		envAPIKey:  envAPIKey,
		envBaseURL: envBaseURL,
		envModel:   envModel,
		fetch:      fetchClient,
		directory:  directoryClient,
		search:     searchClient,
	}

	logs := NewLogBuffer()
	teeStdLog(logs, "byz-agent")

	mux := http.NewServeMux()
	mux.HandleFunc("/healthz", withCORS(func(w http.ResponseWriter, r *http.Request) {
		writeJSON(w, http.StatusOK, map[string]string{"status": "UP"})
	}))
	mux.HandleFunc("/actuator/health", withCORS(func(w http.ResponseWriter, r *http.Request) {
		status := http.StatusOK
		body := map[string]any{
			"status":            "UP",
			"tokenThreshold":    compactor.thresholds.TokenThreshold,
			"minUncoveredTurns": compactor.thresholds.MinTurns,
			"tailTurns":         compactor.thresholds.TailTurns,
			"envFallback":       strings.TrimSpace(envAPIKey) != "",
			"fetchTool":         fetchClient.Enabled(),
			"fetchUri":          fetchURI,
			"searchTool":        searchClient.Enabled(),
			"searchUri":         searchURI,
			"directoryTool":     directoryClient.Enabled(),
			"directoryUri":      directoryURI,
			"iamUrl":            iamURL,
			"iamClientId":       iamClientID,
			"tools":             toolDefNames(enabledTools(fetchClient, searchClient, directoryClient)),
		}
		if err := store.Ping(r.Context()); err != nil {
			status = http.StatusServiceUnavailable
			body["status"] = "DOWN"
			body["detail"] = "database unreachable"
		}
		writeJSON(w, status, body)
	}))
	// The log tail is operators only (BYZ-73). If IAM's key set can't be loaded
	// at start, the route answers 503 instead of opening up.
	var logsVerifier tokenValidator
	if v, err := iam.NewVerifier(ctx, iam.Options{
		JWKSURL: env("IAM_JWKS_URL", "https://iam.byzantineapp.dev/.well-known/jwks.json"),
		Realm:   "byz-agent",
	}); err != nil {
		log.Printf("admin logs disabled: %v", err)
	} else {
		logsVerifier = v
	}
	mux.HandleFunc("/api/v1/admin/logs", withCORS(requireOperator(logsVerifier, func(w http.ResponseWriter, r *http.Request) {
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
	})))
	mux.HandleFunc("/api/v1/ping", withCORS(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost && r.Method != http.MethodGet {
			w.WriteHeader(http.StatusMethodNotAllowed)
			return
		}
		client := NewGrokClient(envAPIKey, envBaseURL, envModel)
		if !client.Configured() {
			// Try resolving is not possible without org; env only for unauthenticated ping.
			writeProblem(w, http.StatusServiceUnavailable, "Service Unavailable", "XAI_API_KEY not configured on agent")
			return
		}
		msgs := []ChatMessage{
			{Role: "system", Content: defaultSystem},
			{Role: "user", Content: "Reply with exactly: pong"},
		}
		callCtx, cancel := context.WithTimeout(r.Context(), 60*time.Second)
		defer cancel()
		out, err := client.Chat(callCtx, msgs)
		if err != nil {
			writeProblem(w, http.StatusBadGateway, "Bad Gateway", err.Error())
			return
		}
		writeJSON(w, http.StatusOK, map[string]any{
			"ok":      true,
			"model":   out.Model,
			"message": out.Message,
		})
	}))

	addr := bind + ":" + port
	srv := &http.Server{Addr: addr, Handler: mux, ReadHeaderTimeout: 10 * time.Second}
	go func() {
		log.Printf("byz-agent listening on http://%s group=%s turns=%s runs=%s context=%s",
			addr, kafkaGroup, turnsTopic, runsTopic, contextTopic)
		logs.Add("INFO", "byz-agent", "listening on "+addr, nil)
		if err := srv.ListenAndServe(); err != nil && err != http.ErrServerClosed {
			log.Fatalf("http: %v", err)
		}
	}()

	go func() {
		topics := []string{turnsTopic, runsTopic}
		if err := runConsumer(ctx, splitCSV(kafkaBootstrap), kafkaGroup, topics, compactor, executor); err != nil && ctx.Err() == nil {
			log.Printf("consumer stopped: %v", err)
		}
	}()

	<-ctx.Done()
	shutdown, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	_ = srv.Shutdown(shutdown)
	log.Printf("shutdown")
}
