// Copyright 2023-2026 Wolveflake LLC
// SPDX-License-Identifier: Apache-2.0

// A dependency-free HTTP handler for WolveKafka.
package main

import (
	"encoding/json"
	"io"
	"log"
	"net/http"
	"unicode/utf8"
)

const (
	statusFailed  int32 = 1
	statusSuccess int32 = 2
)

type lambdaRequest struct {
	Messages []requestMessage `json:"messages"`
}

type requestMessage struct {
	Topic     string          `json:"topic"`
	Partition int32           `json:"partition"`
	Offset    string          `json:"offset"`
	Key       []byte          `json:"key"`
	Value     []byte          `json:"value"`
	Encoding  int32           `json:"encoding"`
	Headers   []requestHeader `json:"headers"`
}

type requestHeader struct {
	Key   string `json:"key"`
	Value []byte `json:"value"`
}

type lambdaResponse struct {
	Messages []responseMessage `json:"messages"`
}

type responseMessage struct {
	Status int32 `json:"status"`
}

func handler() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("/health", handleHealth)
	mux.HandleFunc("/", handleMessages)
	return mux
}

func handleHealth(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
		return
	}

	w.WriteHeader(http.StatusOK)
	_, _ = io.WriteString(w, "OK")
}

func handleMessages(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
		return
	}

	decoder := json.NewDecoder(r.Body)
	var request lambdaRequest
	if err := decoder.Decode(&request); err != nil {
		http.Error(w, "invalid request JSON", http.StatusBadRequest)
		return
	}
	var trailing any
	if err := decoder.Decode(&trailing); err != io.EOF {
		http.Error(w, "request body must contain one JSON value", http.StatusBadRequest)
		return
	}

	results := make([]responseMessage, 0, len(request.Messages))
	for _, message := range request.Messages {
		var order map[string]json.RawMessage
		status := statusSuccess
		if err := json.Unmarshal(message.Value, &order); err != nil || order == nil || !utf8.Valid(message.Value) {
			status = statusFailed
		}
		results = append(results, responseMessage{Status: status})
	}

	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(lambdaResponse{Messages: results})
}

func main() {
	log.Print("[go] handler listening on :8081")
	log.Fatal(http.ListenAndServe(":8081", handler()))
}
