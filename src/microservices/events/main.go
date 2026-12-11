package main

import (
	"context"
	"encoding/json"
	"fmt"
	"log"
	"net/http"
	"os"
	"path"
	"time"

	"github.com/twmb/franz-go/pkg/kgo"
)

// Models
type Movie struct {
	ID          int      `json:"movie_id"`
	Title       string   `json:"title"`
	Action      string   `json:"action"`
	UserID      int      `json:"user_id"`
	Rating      float64  `json:"rating"`
	Genres      []string `json:"genres"`
	Description string   `json:"description"`
}

type User struct {
	ID        int    `json:"user_id"`
	Username  string `json:"username"`
	Email     string `json:"email"`
	Action    string `json:"action"`
	Timestamp string `json:"timestamp"`
}

type Payment struct {
	ID         int     `json:"payment_id"`
	UserID     int     `json:"user_id"`
	Amount     float64 `json:"amount"`
	Status     string  `json:"status"`
	Timestamp  string  `json:"timestamp"`
	MethodType string  `json:"method_type"`
}

type Event struct {
	ID        string `json:"id"`
	Type      string `json:"type"`
	Timestamp string `json:"timestamp"`
	Payload   any    `json:"payload"`
}

type EventResponse struct {
	Status    string `json:"status"`
	Partition int32  `json:"partition"`
	Offset    int64  `json:"offset"`
	Event     Event  `json:"event"`
}

var messageBroker *kgo.Client

func main() {
	// Set up message broker
	var err error
	mbURL := os.Getenv("KAFKA_BROKERS")
	messageBroker, err = kgo.NewClient(
		kgo.SeedBrokers(mbURL),
		kgo.ConsumeTopics("movie-events", "user-events", "payment-events"),
		kgo.AllowAutoTopicCreation(),
		kgo.WithLogger(kgo.BasicLogger(os.Stderr, kgo.LogLevelInfo, nil)),
	)
	if err != nil {
		log.Fatalf("Unable to connect to message broker: %v\n", err)
	}
	defer messageBroker.Close()

	// Run message consumer
	go consumeEvents()

	// Set up HTTP routes
	http.HandleFunc("/api/events/health", handleHealth)
	http.HandleFunc("/api/events/", handleEvent)

	// Start server
	port := os.Getenv("PORT")
	if port == "" {
		port = "8082"
	}
	log.Printf("Starting events microservice on port %s", port)
	log.Fatal(http.ListenAndServe(":"+port, nil))
}

func handleHealth(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(map[string]bool{"status": true})
}

func handleEvent(w http.ResponseWriter, r *http.Request) {
	switch r.Method {
	case "POST":
		eventType := path.Base(r.URL.Path)

		payload, err := readEventBodyFromRequest(eventType, r)
		if err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}

		event := Event{
			ID:      getEventID(eventType, payload),
			Type:    eventType,
			Payload: payload,
		}
		mbRecord := publishEvent(fmt.Sprintf("%s-events", eventType), event)

		response := buildEventResponse(mbRecord, event)

		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusCreated)
		json.NewEncoder(w).Encode(response)
	default:
		http.Error(w, "Method not allowed", http.StatusMethodNotAllowed)
	}
}

func readEventBodyFromRequest(eventType string, r *http.Request) (any, error) {
	decoder := json.NewDecoder(r.Body)
	switch eventType {
	case "movie":
		var movie Movie
		err := decoder.Decode(&movie)
		return movie, err
	case "user":
		var user User
		err := decoder.Decode(&user)
		return user, err
	case "payment":
		var payment Payment
		err := decoder.Decode(&payment)
		return payment, err
	}
	return nil, fmt.Errorf("invalid event type: %s", eventType)
}

func getEventID(eventType string, payload any) string {
	switch eventType {
	case "movie":
		return fmt.Sprintf("movie-%d-%s", payload.(Movie).ID, payload.(Movie).Action)
	case "user":
		return fmt.Sprintf("user-%d-%s", payload.(User).ID, payload.(User).Action)
	case "payment":
		return fmt.Sprintf("payment-%d-%s", payload.(Payment).ID, payload.(Payment).Status)
	}
	return ""
}

func publishEvent(topic string, event Event) *kgo.Record {
	payload, err := json.Marshal(event)
	if err != nil {
		log.Fatalf("failed to marshal event: %v", err)
		return nil
	}

	record := &kgo.Record{Topic: topic, Value: payload}
	record, err = messageBroker.ProduceSync(context.Background(), record).First()
	if err != nil {
		log.Printf("message hasn't been sent because of error: %v\n", err)
	} else {
		log.Printf("message has been successfully sent to topic %s partition %d at %v\n", record.Topic, record.Partition, record.Timestamp)
	}
	return record
}

func buildEventResponse(record *kgo.Record, event Event) EventResponse {
	event.Timestamp = record.Timestamp.Format(time.RFC3339)
	return EventResponse{
		Status:    "success",
		Partition: record.Partition,
		Offset:    record.Offset,
		Event:     event,
	}
}

func consumeEvents() {
	ctx := context.Background()
	for {
		fetches := messageBroker.PollFetches(ctx)
		if errs := fetches.Errors(); len(errs) > 0 {
			log.Println(errs)
			continue
		}

		iter := fetches.RecordIter()
		for !iter.Done() {
			record := iter.Next()
			log.Printf("received message from topic %s, body: %s\n", record.Topic, string(record.Value))
		}
	}
}
