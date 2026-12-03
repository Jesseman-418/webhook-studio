package main

import (
	"bytes"
	"crypto/hmac"
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"log"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"time"
)

type Attempt struct {
	At    time.Time `json:"at"`
	Code  int       `json:"code"`
	Error string    `json:"error,omitempty"`
}
type Event struct {
	ID          string          `json:"id"`
	Key         string          `json:"key"`
	Topic       string          `json:"topic"`
	Payload     json.RawMessage `json:"payload"`
	Failures    int             `json:"failures"`
	Status      string          `json:"status"`
	Next        time.Time       `json:"next"`
	Attempts    []Attempt       `json:"attempts"`
	ReplayStart int             `json:"replayStart,omitempty"`
}
type Receipt struct {
	At        time.Time       `json:"at"`
	EventID   string          `json:"eventId"`
	Signature string          `json:"signature"`
	Body      json.RawMessage `json:"body"`
	Code      int             `json:"code"`
}
type State struct {
	Events []*Event  `json:"events"`
	Inbox  []Receipt `json:"inbox"`
}
type App struct {
	mu                     sync.Mutex
	state                  State
	path, secret, receiver string
}

func (a *App) save() error {
	data, err := json.Marshal(a.state)
	if err != nil {
		return err
	}
	f, err := os.CreateTemp(filepath.Dir(a.path), ".webhooks-*")
	if err != nil {
		return err
	}
	defer os.Remove(f.Name())
	_, err = f.Write(data)
	if err == nil {
		err = f.Sync()
	}
	closeErr := f.Close()
	if err != nil {
		return err
	}
	if closeErr != nil {
		return closeErr
	}
	return os.Rename(f.Name(), a.path)
}
func signature(secret string, payload []byte) string {
	mac := hmac.New(sha256.New, []byte(secret))
	mac.Write(payload)
	return hex.EncodeToString(mac.Sum(nil))
}
func respond(w http.ResponseWriter, status int, data any) {
	w.Header().Set("Content-Type", "application/json")
	w.Header().Set("Cache-Control", "no-store")
	w.WriteHeader(status)
	json.NewEncoder(w).Encode(data)
}
func problem(w http.ResponseWriter, code int, message string) {
	respond(w, code, map[string]string{"error": message})
}
func (a *App) publish(w http.ResponseWriter, r *http.Request) {
	key := strings.TrimSpace(r.Header.Get("Idempotency-Key"))
	var input struct {
		Topic    string
		Payload  json.RawMessage
		Failures int
	}
	if err := json.NewDecoder(http.MaxBytesReader(w, r.Body, 65536)).Decode(&input); err != nil {
		problem(w, 400, "Invalid event JSON or body too large")
		return
	}
	input.Topic = strings.TrimSpace(input.Topic)
	if key == "" || len(key) > 128 || input.Topic == "" || len(input.Topic) > 80 || len(input.Payload) == 0 || input.Failures < 0 || input.Failures > 3 {
		problem(w, 400, "Provide a topic, JSON payload, idempotency key, and 0–3 simulated failures")
		return
	}
	a.mu.Lock()
	defer a.mu.Unlock()
	for _, event := range a.state.Events {
		if event.Key != key {
			continue
		}
		var compact bytes.Buffer
		json.Compact(&compact, input.Payload)
		if event.Topic != input.Topic || event.Failures != input.Failures || !bytes.Equal(event.Payload, compact.Bytes()) {
			problem(w, 409, "That key is already associated with another event")
			return
		}
		respond(w, 200, event)
		return
	}
	var compact bytes.Buffer
	json.Compact(&compact, input.Payload)
	event := &Event{ID: randomID(), Key: key, Topic: input.Topic, Payload: json.RawMessage(compact.Bytes()), Failures: input.Failures, Status: "queued", Next: time.Now(), Attempts: []Attempt{}}
	a.state.Events = append(a.state.Events, event)
	if err := a.save(); err != nil {
		a.state.Events = a.state.Events[:len(a.state.Events)-1]
		problem(w, 500, "Unable to store event")
		return
	}
	respond(w, 202, event)
}
func (a *App) replay(w http.ResponseWriter, r *http.Request) {
	a.mu.Lock()
	defer a.mu.Unlock()
	for _, event := range a.state.Events {
		if event.ID != r.PathValue("id") {
			continue
		}
		if event.Status != "failed" {
			problem(w, 409, "Only failed deliveries can be replayed")
			return
		}
		before := *event
		event.Status = "queued"
		event.Next = time.Now()
		event.ReplayStart = len(event.Attempts)
		if err := a.save(); err != nil {
			*event = before
			problem(w, 500, "Unable to queue replay")
			return
		}
		respond(w, 202, event)
		return
	}
	problem(w, 404, "Event not found")
}
func (a *App) receive(w http.ResponseWriter, r *http.Request) {
	body, err := io.ReadAll(http.MaxBytesReader(w, r.Body, 131072))
	sig := r.Header.Get("X-Webhook-Signature")
	if err != nil || !json.Valid(body) || !hmac.Equal([]byte(sig), []byte(signature(a.secret, body))) {
		problem(w, 401, "Invalid webhook signature or body")
		return
	}
	id := r.Header.Get("X-Webhook-ID")
	a.mu.Lock()
	defer a.mu.Unlock()
	count := 0
	for _, receipt := range a.state.Inbox {
		if receipt.EventID == id {
			count++
		}
	}
	code := http.StatusOK
	for _, event := range a.state.Events {
		if event.ID == id && count < event.Failures {
			code = 503
			break
		}
	}
	a.state.Inbox = append(a.state.Inbox, Receipt{time.Now(), id, sig, json.RawMessage(body), code})
	if err := a.save(); err != nil {
		a.state.Inbox = a.state.Inbox[:len(a.state.Inbox)-1]
		problem(w, 500, "Unable to record receipt")
		return
	}
	respond(w, code, map[string]bool{"accepted": code == 200})
}
func (a *App) deliver() {
	a.mu.Lock()
	var next *Event
	for _, event := range a.state.Events {
		if event.Status == "queued" && !event.Next.After(time.Now()) {
			next = event
			break
		}
	}
	if next == nil {
		a.mu.Unlock()
		return
	}
	copyEvent := *next
	a.mu.Unlock()

	body, _ := json.Marshal(map[string]any{"id": copyEvent.ID, "topic": copyEvent.Topic, "data": copyEvent.Payload})
	req, err := http.NewRequest(http.MethodPost, a.receiver, bytes.NewReader(body))
	if err != nil {
		log.Print(err)
		return
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("X-Webhook-ID", copyEvent.ID)
	req.Header.Set("X-Webhook-Signature", signature(a.secret, body))
	client := http.Client{Timeout: 3 * time.Second}
	resp, err := client.Do(req)
	attempt := Attempt{At: time.Now()}
	if err != nil {
		attempt.Error = err.Error()
	} else {
		attempt.Code = resp.StatusCode
		resp.Body.Close()
	}

	a.mu.Lock()
	defer a.mu.Unlock()
	before := *next
	next.Attempts = append(next.Attempts, attempt)
	switch {
	case attempt.Code >= 200 && attempt.Code < 300:
		next.Status = "delivered"
	case (attempt.Code == 0 || attempt.Code == 429 || attempt.Code >= 500) && len(next.Attempts)-next.ReplayStart < 3:
		next.Next = time.Now().Add(time.Duration(1<<(len(next.Attempts)-next.ReplayStart)) * time.Second)
	default:
		next.Status = "failed"
	}
	if err := a.save(); err != nil {
		*next = before
		log.Printf("Saving attempt: %v", err)
	}
}
func randomID() string {
	var b [16]byte
	if _, err := rand.Read(b[:]); err != nil {
		panic(err)
	}
	return hex.EncodeToString(b[:])
}
func main() {
	port := os.Getenv("PORT")
	if port == "" {
		port = "4310"
	}
	path := os.Getenv("WEBHOOK_STATE")
	if path == "" {
		path = "webhook-state.json"
	}
	a := &App{path: path, secret: randomID(), receiver: "http://127.0.0.1:" + port + "/inbox/receive", state: State{Events: []*Event{}, Inbox: []Receipt{}}}
	if data, err := os.ReadFile(path); err == nil {
		if err = json.Unmarshal(data, &a.state); err != nil {
			log.Fatal(err)
		}
	} else if !os.IsNotExist(err) {
		log.Fatal(err)
	}
	mux := http.NewServeMux()
	mux.HandleFunc("GET /api/state", func(w http.ResponseWriter, r *http.Request) {
		a.mu.Lock()
		defer a.mu.Unlock()
		respond(w, 200, a.state)
	})
	mux.HandleFunc("POST /api/events", a.publish)
	mux.HandleFunc("POST /api/events/{id}/replay", a.replay)
	mux.HandleFunc("POST /inbox/receive", a.receive)
	mux.Handle("GET /", http.FileServer(http.Dir("public")))
	listener := &http.Server{Addr: fmt.Sprintf("127.0.0.1:%s", port), Handler: http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Host != "127.0.0.1:"+port && r.Host != "localhost:"+port {
			problem(w, 403, "Use the loopback address")
			return
		}
		origin := r.Header.Get("Origin")
		allowed := os.Getenv("DASHBOARD_ORIGIN")
		if origin != "" && origin != ("http://"+r.Host) && origin != allowed {
			problem(w, 403, "Origin is not allowed")
			return
		}
		if origin != "" && origin == allowed {
			w.Header().Set("Access-Control-Allow-Origin", origin)
			w.Header().Set("Vary", "Origin")
			w.Header().Set("Access-Control-Allow-Methods", "GET, POST, OPTIONS")
			w.Header().Set("Access-Control-Allow-Headers", "Content-Type, Idempotency-Key")
			w.Header().Set("Access-Control-Allow-Private-Network", "true")
		}
		if r.Method == http.MethodOptions {
			w.WriteHeader(204)
			return
		}
		mux.ServeHTTP(w, r)
	}), ReadHeaderTimeout: 5 * time.Second}
	go func() {
		ticker := time.NewTicker(300 * time.Millisecond)
		defer ticker.Stop()
		for range ticker.C {
			a.deliver()
		}
	}()
	log.Printf("Webhook Studio at http://%s", listener.Addr)
	log.Fatal(listener.ListenAndServe())
}
