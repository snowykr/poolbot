package errors

import (
	"encoding/json"
	"fmt"
	"time"
)

// DatabaseError represents errors that occur during database operations
type DatabaseError struct {
	Code      ErrorCode              `json:"code"`
	Message   string                 `json:"message"`
	Cause     error                  `json:"-"`
	Category  ErrorCategory          `json:"category"`
	Timestamp time.Time              `json:"timestamp"`
	Context   map[string]interface{} `json:"context,omitempty"`
	// Database-specific fields
	Query     string `json:"query,omitempty"`
	Table     string `json:"table,omitempty"`
}

// Error implements the error interface
func (e *DatabaseError) Error() string {
	if e.Cause != nil {
		return fmt.Sprintf("[%s] %s: %v", e.Code, e.Message, e.Cause)
	}
	return fmt.Sprintf("[%s] %s", e.Code, e.Message)
}

// Unwrap implements error unwrapping for Go 1.13+
func (e *DatabaseError) Unwrap() error {
	return e.Cause
}

// MarshalJSON implements JSON marshaling for structured logging
func (e *DatabaseError) MarshalJSON() ([]byte, error) {
	type Alias DatabaseError
	aux := &struct {
		*Alias
		CauseString string `json:"cause,omitempty"`
	}{
		Alias: (*Alias)(e),
	}
	if e.Cause != nil {
		aux.CauseString = e.Cause.Error()
	}
	return json.Marshal(aux)
}

// NewDatabaseConnectionError creates a new database connection error
func NewDatabaseConnectionError(cause error, dbPath string) *DatabaseError {
	return &DatabaseError{
		Code:      ErrDatabaseConnection,
		Message:   "Failed to connect to database",
		Cause:     cause,
		Category:  CategoryCritical,
		Timestamp: time.Now().UTC(),
		Context: map[string]interface{}{
			"db_path": dbPath,
		},
	}
}

// NewDatabaseTransactionError creates a new database transaction error
func NewDatabaseTransactionError(cause error, operation string) *DatabaseError {
	return &DatabaseError{
		Code:      ErrDatabaseTransaction,
		Message:   "Database transaction failed",
		Cause:     cause,
		Category:  CategoryTransient,
		Timestamp: time.Now().UTC(),
		Context: map[string]interface{}{
			"operation": operation,
		},
	}
}

// NewDatabaseQueryError creates a new database query error
func NewDatabaseQueryError(cause error, query string) *DatabaseError {
	return &DatabaseError{
		Code:      ErrDatabaseQuery,
		Message:   "Database query failed",
		Cause:     cause,
		Category:  CategoryTransient,
		Timestamp: time.Now().UTC(),
		Query:     query,
	}
}

// NewDatabaseMigrationError creates a new database migration error
func NewDatabaseMigrationError(cause error, version int) *DatabaseError {
	return &DatabaseError{
		Code:      ErrDatabaseMigration,
		Message:   "Database migration failed",
		Cause:     cause,
		Category:  CategoryCritical,
		Timestamp: time.Now().UTC(),
		Context: map[string]interface{}{
			"migration_version": version,
		},
	}
}

// NewDatabaseNotFoundError creates a new database record not found error
func NewDatabaseNotFoundError(table string, identifier interface{}) *DatabaseError {
	return &DatabaseError{
		Code:      ErrDatabaseNotFound,
		Message:   "Database record not found",
		Cause:     nil,
		Category:  CategoryPermanent,
		Timestamp: time.Now().UTC(),
		Table:     table,
		Context: map[string]interface{}{
			"identifier": identifier,
		},
	}
}

// NewDatabaseConstraintError creates a new database constraint violation error
func NewDatabaseConstraintError(cause error, constraint string) *DatabaseError {
	return &DatabaseError{
		Code:      ErrDatabaseConstraint,
		Message:   "Database constraint violation",
		Cause:     cause,
		Category:  CategoryPermanent,
		Timestamp: time.Now().UTC(),
		Context: map[string]interface{}{
			"constraint": constraint,
		},
	}
}
