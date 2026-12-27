// Copyright 2023-2026 Wolveflake LLC
// SPDX-License-Identifier: Apache-2.0

package main

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
)

func TestHandlerReturnsOneStatusPerMessageInOrder(t *testing.T) {
	body := `{"messages":[{"topic":"orders","partition":0,"offset":"0","key":"a2V5","value":"eyJvcmRlcl9pZCI6IjEyMyJ9"},{"topic":"orders","partition":0,"offset":"1","value":"bm90LWpzb24="}]}`
	recorder := httptest.NewRecorder()
	request := httptest.NewRequest(http.MethodPost, "/", strings.NewReader(body))

	handler().ServeHTTP(recorder, request)

	if recorder.Code != http.StatusOK {
		t.Fatalf("status = %d, want %d: %s", recorder.Code, http.StatusOK, recorder.Body.String())
	}
	if got := recorder.Header().Get("Content-Type"); got != "application/json" {
		t.Fatalf("Content-Type = %q, want application/json", got)
	}

	var response lambdaResponse
	if err := json.NewDecoder(recorder.Body).Decode(&response); err != nil {
		t.Fatalf("decode response: %v", err)
	}
	if len(response.Messages) != 2 {
		t.Fatalf("got %d results, want 2", len(response.Messages))
	}
	if response.Messages[0].Status != statusSuccess {
		t.Errorf("first status = %d, want %d", response.Messages[0].Status, statusSuccess)
	}
	if response.Messages[1].Status != statusFailed {
		t.Errorf("second status = %d, want %d", response.Messages[1].Status, statusFailed)
	}
}

func TestHandlerFailsInvalidUTF8MessageValue(t *testing.T) {
	messageValue := []byte(`{"order_id":"`)
	messageValue = append(messageValue, 0xff)
	messageValue = append(messageValue, '"', '}')

	body, err := json.Marshal(lambdaRequest{
		Messages: []requestMessage{{Value: messageValue}},
	})
	if err != nil {
		t.Fatalf("encode request: %v", err)
	}

	recorder := httptest.NewRecorder()
	request := httptest.NewRequest(http.MethodPost, "/", strings.NewReader(string(body)))
	handler().ServeHTTP(recorder, request)

	if recorder.Code != http.StatusOK {
		t.Fatalf("status = %d, want %d: %s", recorder.Code, http.StatusOK, recorder.Body.String())
	}

	var response lambdaResponse
	if err := json.NewDecoder(recorder.Body).Decode(&response); err != nil {
		t.Fatalf("decode response: %v", err)
	}
	if len(response.Messages) != 1 {
		t.Fatalf("got %d results, want 1", len(response.Messages))
	}
	if response.Messages[0].Status != statusFailed {
		t.Errorf("status = %d, want %d for invalid UTF-8", response.Messages[0].Status, statusFailed)
	}
}

func TestHandlerHealthEndpoint(t *testing.T) {
	recorder := httptest.NewRecorder()
	request := httptest.NewRequest(http.MethodGet, "/health", nil)

	handler().ServeHTTP(recorder, request)

	if recorder.Code != http.StatusOK {
		t.Fatalf("status = %d, want %d", recorder.Code, http.StatusOK)
	}
	if got := recorder.Body.String(); got != "OK" {
		t.Errorf("body = %q, want OK", got)
	}
}

func TestHandlerRejectsInvalidRequestJSON(t *testing.T) {
	recorder := httptest.NewRecorder()
	request := httptest.NewRequest(http.MethodPost, "/", strings.NewReader(`{"messages":`))

	handler().ServeHTTP(recorder, request)

	if recorder.Code != http.StatusBadRequest {
		t.Fatalf("status = %d, want %d", recorder.Code, http.StatusBadRequest)
	}
}
