package errors

import (
	"encoding/json"
	"fmt"
	"time"
)

// TaskError represents errors that occur during cleanup task operations
type TaskError struct {
	Code      ErrorCode              `json:"code"`
	Message   string                 `json:"message"`
	Cause     error                  `json:"-"`
	Category  ErrorCategory          `json:"category"`
	Timestamp time.Time              `json:"timestamp"`
	Context   map[string]interface{} `json:"context,omitempty"`
	// Task-specific fields
	TaskKey   string `json:"task_key,omitempty"`
	ChannelID string `json:"channel_id,omitempty"`
	GuildID   string `json:"guild_id,omitempty"`
	Interval  int    `json:"interval,omitempty"`
}

// Error implements the error interface
func (e *TaskError) Error() string {
	if e.Cause != nil {
		return fmt.Sprintf("[%s] %s: %v", e.Code, e.Message, e.Cause)
	}
	return fmt.Sprintf("[%s] %s", e.Code, e.Message)
}

// Unwrap implements error unwrapping for Go 1.13+
func (e *TaskError) Unwrap() error {
	return e.Cause
}

// MarshalJSON implements JSON marshaling for structured logging
func (e *TaskError) MarshalJSON() ([]byte, error) {
	type Alias TaskError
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

// NewTaskAlreadyRunningError creates a new task already running error
func NewTaskAlreadyRunningError(taskKey string) *TaskError {
	return &TaskError{
		Code:      ErrTaskAlreadyRunning,
		Message:   "Cleanup task is already running",
		Cause:     nil,
		Category:  CategoryPermanent,
		Timestamp: time.Now().UTC(),
		TaskKey:   taskKey,
	}
}

// NewTaskNotFoundError creates a new task not found error
func NewTaskNotFoundError(taskKey string) *TaskError {
	return &TaskError{
		Code:      ErrTaskNotFound,
		Message:   "Cleanup task not found",
		Cause:     nil,
		Category:  CategoryPermanent,
		Timestamp: time.Now().UTC(),
		TaskKey:   taskKey,
	}
}

// NewTaskCancelledError creates a new task cancelled error
func NewTaskCancelledError(taskKey string) *TaskError {
	return &TaskError{
		Code:      ErrTaskCancelled,
		Message:   "Cleanup task was cancelled",
		Cause:     nil,
		Category:  CategoryPermanent,
		Timestamp: time.Now().UTC(),
		TaskKey:   taskKey,
	}
}

// NewTaskFailedError creates a new task execution failed error
func NewTaskFailedError(cause error, taskKey string) *TaskError {
	return &TaskError{
		Code:      ErrTaskFailed,
		Message:   "Cleanup task execution failed",
		Cause:     cause,
		Category:  CategoryTransient,
		Timestamp: time.Now().UTC(),
		TaskKey:   taskKey,
	}
}

// NewTaskStartFailedError creates a new task start failed error
func NewTaskStartFailedError(cause error, channelID, guildID string, interval int) *TaskError {
	return &TaskError{
		Code:      ErrTaskStartFailed,
		Message:   "Failed to start cleanup task",
		Cause:     cause,
		Category:  CategoryTransient,
		Timestamp: time.Now().UTC(),
		ChannelID: channelID,
		GuildID:   guildID,
		Interval:  interval,
	}
}

// NewTaskStopFailedError creates a new task stop failed error
func NewTaskStopFailedError(cause error, taskKey string) *TaskError {
	return &TaskError{
		Code:      ErrTaskStopFailed,
		Message:   "Failed to stop cleanup task",
		Cause:     cause,
		Category:  CategoryTransient,
		Timestamp: time.Now().UTC(),
		TaskKey:   taskKey,
	}
}
