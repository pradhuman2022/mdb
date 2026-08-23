package proto

import (
	"bytes"
	"testing"
)

func TestRequestRoundTrip(t *testing.T) {
	want := Request{Op: OpSet, Key: "x", Value: []byte("1")}

	var buf bytes.Buffer
	if err := WriteMessage(&buf, want); err != nil {
		t.Fatalf("WriteMessage: %v", err)
	}

	var got Request
	if err := ReadMessage(&buf, &got); err != nil {
		t.Fatalf("ReadMessage: %v", err)
	}

	if got.Op != want.Op || got.Key != want.Key || string(got.Value) != string(want.Value) {
		t.Fatalf("round-trip mismatch: got %+v, want %+v", got, want)
	}
}

func TestResponseRoundTrip(t *testing.T) {
	want := Response{Found: true, Value: []byte("hello")}

	var buf bytes.Buffer
	if err := WriteMessage(&buf, want); err != nil {
		t.Fatalf("WriteMessage: %v", err)
	}

	var got Response
	if err := ReadMessage(&buf, &got); err != nil {
		t.Fatalf("ReadMessage: %v", err)
	}

	if got.Found != want.Found || string(got.Value) != string(want.Value) {
		t.Fatalf("round-trip mismatch: got %+v, want %+v", got, want)
	}
}

func TestMultipleMessagesOnOneStream(t *testing.T) {
	var buf bytes.Buffer
	first := Request{Op: OpGet, Key: "a"}
	second := Request{Op: OpDelete, Key: "b"}

	if err := WriteMessage(&buf, first); err != nil {
		t.Fatalf("WriteMessage first: %v", err)
	}
	if err := WriteMessage(&buf, second); err != nil {
		t.Fatalf("WriteMessage second: %v", err)
	}

	var gotFirst, gotSecond Request
	if err := ReadMessage(&buf, &gotFirst); err != nil {
		t.Fatalf("ReadMessage first: %v", err)
	}
	if err := ReadMessage(&buf, &gotSecond); err != nil {
		t.Fatalf("ReadMessage second: %v", err)
	}

	if gotFirst.Key != "a" || gotSecond.Key != "b" {
		t.Fatalf("messages got mixed up: gotFirst=%+v gotSecond=%+v", gotFirst, gotSecond)
	}
}
