package main

import (
	"log"
	"math/rand/v2"
	"net/http"
	"net/http/httputil"
	"net/url"
	"os"
	"strconv"
	"strings"
)

func main() {
	// Prepare props
	monolithTarget := getUrlEnv("MONOLITH_URL")
	moviesTarget := getUrlEnv("MOVIES_SERVICE_URL")
	eventsTarget := getUrlEnv("EVENTS_SERVICE_URL")
	gradualMigration := os.Getenv("GRADUAL_MIGRATION") == "true"
	moviesMigrationPercent := getIntEnv("MOVIES_MIGRATION_PERCENT")

	// Set up HTTP routes
	http.HandleFunc("/", func(w http.ResponseWriter, r *http.Request) {
		path := r.URL.Path
		var target *url.URL
		switch {
		case strings.HasPrefix(path, "/api/movies"):
			if gradualMigration && rand.IntN(100) <= moviesMigrationPercent {
				target = moviesTarget
			} else {
				target = monolithTarget
			}
		case strings.HasPrefix(path, "/api/events"):
			target = eventsTarget
		default:
			target = monolithTarget
		}

		forwardRequest(target, w, r)
	})

	// Start server
	port := os.Getenv("PORT")
	if port == "" {
		port = "8000"
	}
	log.Printf("Starting proxy microservice on port %s", port)
	log.Fatal(http.ListenAndServe(":"+port, nil))
}

func getUrlEnv(key string) *url.URL {
	value := os.Getenv(key)
	result, err := url.Parse(value)
	if err != nil {
		log.Fatalf("Unable to parse url: %v\n", err)
	}
	return result
}

func getIntEnv(key string) int {
	value := os.Getenv(key)
	result, err := strconv.Atoi(value)
	if err != nil {
		log.Fatalf("Unable to parse integer: %v\n", err)
	}
	return result
}

func forwardRequest(target *url.URL, w http.ResponseWriter, r *http.Request) {
	proxy := httputil.NewSingleHostReverseProxy(target)
	proxy.ServeHTTP(w, r)
}
