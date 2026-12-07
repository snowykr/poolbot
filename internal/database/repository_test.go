package database

import (
	"database/sql"
	"testing"
	"time"
)

func stringPtr(value string) *string {
	return &value
}

func timePtr(value time.Time) *time.Time {
	return &value
}

func stringPtrsEqual(a, b *string) bool {
	if a == nil || b == nil {
		return a == nil && b == nil
	}

	return *a == *b
}

func timePtrsEqual(a, b *time.Time) bool {
	if a == nil || b == nil {
		return a == nil && b == nil
	}

	return a.Equal(*b)
}

func TestNullableStringPtrTreatsBlankStringsAsNil(t *testing.T) {
	t.Run("invalid stays nil", func(t *testing.T) {
		if got := nullableStringPtr(sql.NullString{}); got != nil {
			t.Fatalf("expected nil for invalid null string, got %q", *got)
		}
	})

	t.Run("whitespace trims to nil", func(t *testing.T) {
		if got := nullableStringPtr(sql.NullString{Valid: true, String: "  \t\n  "}); got != nil {
			t.Fatalf("expected whitespace-only string to normalize to nil, got %q", *got)
		}
	})

	t.Run("non-empty preserves trimmed value", func(t *testing.T) {
		got := nullableStringPtr(sql.NullString{Valid: true, String: "  role-1  "})
		if got == nil {
			t.Fatal("expected non-empty string to remain configured")
		}
		if *got != "role-1" {
			t.Fatalf("expected trimmed configured value, got %q", *got)
		}
	})
}

func assertTimeBetween(t *testing.T, got, lower, upper time.Time) {
	t.Helper()

	if got.Before(lower) || got.After(upper) {
		t.Fatalf("expected time %v to be between %v and %v", got, lower, upper)
	}
}

func queryDatabaseClock(t *testing.T, db *sql.DB) time.Time {
	t.Helper()

	var dbNow time.Time
	if err := db.QueryRow(`SELECT clock_timestamp()`).Scan(&dbNow); err != nil {
		t.Fatalf("failed to query database clock: %v", err)
	}

	return dbNow.UTC()
}
