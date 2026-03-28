package database

import (
	"strings"
	"testing"
)

func TestNewReturnsPingErrorForUnreachableDatabase(t *testing.T) {
	_, err := New("postgres://poolbot:secret@127.0.0.1:1/poolbot?sslmode=disable&connect_timeout=1")
	if err == nil {
		t.Fatal("expected unreachable database error")
	}
	if !strings.Contains(err.Error(), "failed to ping database") {
		t.Fatalf("unexpected error: %v", err)
	}
}

func TestCloseHandlesNilDB(t *testing.T) {
	db := &Database{}
	if err := db.Close(); err != nil {
		t.Fatalf("expected nil database close to succeed, got %v", err)
	}
}
