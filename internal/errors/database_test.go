package errors

import (
	"errors"
	"testing"
)

func TestDatabaseError(t *testing.T) {
	t.Run("NewDatabaseConnectionError", func(t *testing.T) {
		cause := errors.New("connection refused")
		err := NewDatabaseConnectionError(cause, "postgres://poolbot@localhost:5432/poolbot")

		if err.Code != ErrDatabaseConnection {
			t.Errorf("Expected code %s, got %s", ErrDatabaseConnection, err.Code)
		}
		if err.Category != CategoryCritical {
			t.Errorf("Expected category Critical, got %v", err.Category)
		}
		if err.Unwrap() != cause {
			t.Errorf("Expected cause %v, got %v", cause, err.Unwrap())
		}
		if err.Context["db_path"] != "postgres://poolbot@localhost:5432/poolbot" {
			t.Errorf("Expected db_path context, got %v", err.Context["db_path"])
		}
	})

	t.Run("NewDatabaseTransactionError", func(t *testing.T) {
		cause := errors.New("transaction rollback")
		err := NewDatabaseTransactionError(cause, "insert_channel")

		if err.Code != ErrDatabaseTransaction {
			t.Errorf("Expected code %s, got %s", ErrDatabaseTransaction, err.Code)
		}
		if err.Category != CategoryTransient {
			t.Errorf("Expected category Transient, got %v", err.Category)
		}
		if err.Context["operation"] != "insert_channel" {
			t.Errorf("Expected operation context, got %v", err.Context["operation"])
		}
	})

	t.Run("NewDatabaseQueryError", func(t *testing.T) {
		cause := errors.New("syntax error")
		query := "SELECT * FROM channels WHERE id = ?"
		err := NewDatabaseQueryError(cause, query)

		if err.Code != ErrDatabaseQuery {
			t.Errorf("Expected code %s, got %s", ErrDatabaseQuery, err.Code)
		}
		if err.Query != query {
			t.Errorf("Expected query %s, got %s", query, err.Query)
		}
	})

	t.Run("NewDatabaseMigrationError", func(t *testing.T) {
		cause := errors.New("migration failed")
		err := NewDatabaseMigrationError(cause, 3)

		if err.Code != ErrDatabaseMigration {
			t.Errorf("Expected code %s, got %s", ErrDatabaseMigration, err.Code)
		}
		if err.Category != CategoryCritical {
			t.Errorf("Expected category Critical, got %v", err.Category)
		}
		if err.Context["migration_version"] != 3 {
			t.Errorf("Expected migration_version 3, got %v", err.Context["migration_version"])
		}
	})

	t.Run("NewDatabaseNotFoundError", func(t *testing.T) {
		err := NewDatabaseNotFoundError("channels", "channel-123")

		if err.Code != ErrDatabaseNotFound {
			t.Errorf("Expected code %s, got %s", ErrDatabaseNotFound, err.Code)
		}
		if err.Category != CategoryPermanent {
			t.Errorf("Expected category Permanent, got %v", err.Category)
		}
		if err.Table != "channels" {
			t.Errorf("Expected table channels, got %s", err.Table)
		}
		if err.Context["identifier"] != "channel-123" {
			t.Errorf("Expected identifier context, got %v", err.Context["identifier"])
		}
	})

	t.Run("NewDatabaseConstraintError", func(t *testing.T) {
		cause := errors.New("unique constraint violation")
		err := NewDatabaseConstraintError(cause, "unique_channel_id")

		if err.Code != ErrDatabaseConstraint {
			t.Errorf("Expected code %s, got %s", ErrDatabaseConstraint, err.Code)
		}
		if err.Category != CategoryPermanent {
			t.Errorf("Expected category Permanent, got %v", err.Category)
		}
		if err.Context["constraint"] != "unique_channel_id" {
			t.Errorf("Expected constraint context, got %v", err.Context["constraint"])
		}
	})
}
