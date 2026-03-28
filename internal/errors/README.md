# Error Handling Package

A comprehensive, structured error handling system for the poolbot Discord bot.

## Overview

The `internal/errors` package provides custom error types with structured fields, error codes, and categorization to ensure consistency across all operations and improve debugging capabilities.

## Features

- **Custom Error Types**: Specialized error types for different domains (Database, Discord API, Config, Tasks, Validation)
- **Error Categories**: Classify errors as Transient, Permanent, or Critical
- **Error Codes**: Unique identifiers for each error scenario
- **Context Propagation**: Attach contextual information to errors for better debugging
- **JSON Serialization**: All errors can be serialized for logging/monitoring
- **Go 1.13+ Compatibility**: Full support for error wrapping and unwrapping

## Error Categories

### CategoryTransient
Temporary errors that may succeed on retry:
- Network timeouts
- Rate limits
- Temporary database locks

### CategoryPermanent
Errors that will not succeed on retry:
- Invalid input
- Missing permissions
- Resource not found

### CategoryCritical
Errors requiring immediate attention:
- Database connection failures
- Invalid configuration
- Authentication failures

## Error Types

### DatabaseError

Represents errors during database operations.

**Error Codes:**
- `ErrDatabaseConnection`: Database connection failed
- `ErrDatabaseTransaction`: Transaction failed
- `ErrDatabaseQuery`: Query execution failed
- `ErrDatabaseMigration`: Migration failed
- `ErrDatabaseNotFound`: Record not found
- `ErrDatabaseConstraint`: Constraint violation

**Example:**
```go
import "poolbot/internal/errors"

// Connection error
err := errors.NewDatabaseConnectionError(cause, "postgres://poolbot@localhost:5432/poolbot")
if errors.IsCritical(err) {
    log.Fatal(err)
}

// Query error
err := errors.NewDatabaseQueryError(cause, "SELECT * FROM channels")
if errors.IsTransient(err) {
    // Retry logic
}

// Not found error
err := errors.NewDatabaseNotFoundError("channels", channelID)
```

### DiscordAPIError

Represents errors during Discord API operations.

**Error Codes:**
- `ErrDiscordRateLimit`: API rate limit exceeded
- `ErrDiscordPermission`: Insufficient permissions
- `ErrDiscordNetwork`: Network communication error
- `ErrDiscordInvalidToken`: Invalid bot token
- `ErrDiscordChannelNotFound`: Channel not found
- `ErrDiscordMessageFetch`: Failed to fetch messages
- `ErrDiscordMessageDelete`: Failed to delete message
- `ErrDiscordSessionOpen`: Failed to open session

**Example:**
```go
import "poolbot/internal/errors"

// Rate limit error
err := errors.NewDiscordRateLimitError(30, "/api/channels/123/messages")
if err.RetryAfter > 0 {
    time.Sleep(time.Duration(err.RetryAfter) * time.Second)
}

// Permission error
err := errors.NewDiscordPermissionError("delete_messages", channelID)
if errors.IsCritical(err) {
    return err
}

// Network error
err := errors.NewDiscordNetworkError(cause, "/api/gateway")
if errors.IsTransient(err) {
    // Implement retry with backoff
}
```

### ConfigError

Represents errors during configuration operations.

**Error Codes:**
- `ErrConfigInvalid`: Invalid configuration value
- `ErrConfigMissing`: Required field missing
- `ErrConfigParse`: Failed to parse configuration
- `ErrConfigTimezone`: Invalid timezone

**Example:**
```go
import "poolbot/internal/errors"

// Missing configuration
if cfg.DiscordToken == "" {
    return errors.NewConfigMissingError("discord_token")
}

// Invalid configuration
if cfg.Interval < 1 {
    return errors.NewConfigInvalidError("interval", fmt.Sprint(cfg.Interval),
        fmt.Errorf("must be at least 1"))
}

// Parse error
err := errors.NewConfigParseError(cause, ".env")

// Timezone error
err := errors.NewConfigTimezoneError(cause, "Invalid/Timezone")
```

### TaskError

Represents errors during cleanup task operations.

**Error Codes:**
- `ErrTaskAlreadyRunning`: Task is already running
- `ErrTaskNotFound`: Task not found
- `ErrTaskCancelled`: Task was cancelled
- `ErrTaskFailed`: Task execution failed
- `ErrTaskStartFailed`: Failed to start task
- `ErrTaskStopFailed`: Failed to stop task

**Example:**
```go
import "poolbot/internal/errors"

// Task already running
taskKey := fmt.Sprintf("%s:%s", guildID, channelID)
if _, exists := tasks[taskKey]; exists {
    return errors.NewTaskAlreadyRunningError(taskKey)
}

// Task start failed
err := errors.NewTaskStartFailedError(cause, channelID, guildID, interval)

// Task execution failed
err := errors.NewTaskFailedError(cause, taskKey)
if errors.IsTransient(err) {
    // Retry task
}
```

### ValidationError

Represents errors during input validation.

**Error Codes:**
- `ErrInvalidInterval`: Invalid cleanup interval
- `ErrInvalidChannelID`: Invalid Discord channel ID
- `ErrInvalidGuildID`: Invalid Discord guild ID
- `ErrInvalidDuration`: Invalid duration format
- `ErrInvalidInput`: Generic invalid input

**Example:**
```go
import "poolbot/internal/errors"

// Invalid interval
if interval < 1 || interval > 1440 {
    return errors.NewInvalidIntervalError(interval, "must be between 1 and 1440 minutes")
}

// Invalid channel ID
if channelID == "" {
    return errors.NewInvalidChannelIDError(channelID)
}

// Invalid duration
err := errors.NewInvalidDurationError("5x", "e.g., 5m, 1h, 24h")

// Generic validation error
err := errors.NewInvalidInputError("username", 123, "must be a string")
```

## Helper Functions

### IsTransient(err error) bool

Checks if an error is transient (retryable).

```go
err := doSomething()
if errors.IsTransient(err) {
    // Implement retry logic with exponential backoff
    for i := 0; i < maxRetries; i++ {
        time.Sleep(backoff)
        err = doSomething()
        if err == nil {
            break
        }
    }
}
```

### IsCritical(err error) bool

Checks if an error is critical and requires immediate attention.

```go
err := initializeSystem()
if errors.IsCritical(err) {
    log.Fatal("Critical error during initialization:", err)
}
```

### WithContext(err error, key string, value interface{}) error

Adds contextual information to an error.

```go
err := db.Query("SELECT * FROM channels")
if err != nil {
    err = errors.WithContext(err, "guild_id", guildID)
    err = errors.WithContext(err, "channel_id", channelID)
    return err
}
```

## Error Unwrapping

All custom error types support Go 1.13+ error unwrapping:

```go
err := errors.NewDatabaseQueryError(sqlErr, "SELECT * FROM channels")

// Check if error is of a specific type
var dbErr *errors.DatabaseError
if errors.As(err, &dbErr) {
    log.Printf("Database error code: %s", dbErr.Code)
    log.Printf("Query: %s", dbErr.Query)
}

// Check if error matches a specific error
if errors.Is(err, sql.ErrNoRows) {
    // Handle no rows case
}

// Unwrap to get the underlying error
cause := errors.Unwrap(err)
```

## JSON Serialization

All error types can be serialized to JSON for structured logging:

```go
err := errors.NewDiscordRateLimitError(30, "/api/channels/123/messages")
data, _ := json.Marshal(err)
log.Printf("Error: %s", string(data))

// Output:
// {
//   "code": "DISCORD_RATE_LIMIT",
//   "message": "Discord API rate limit exceeded",
//   "category": 0,
//   "timestamp": "2024-01-15T10:30:00Z",
//   "endpoint": "/api/channels/123/messages",
//   "http_status": 429,
//   "retry_after": 30
// }
```

## Best Practices

### 1. Use Specific Error Types

Create errors using the appropriate constructor for the domain:

```go
// Good
err := errors.NewDatabaseConnectionError(sqlErr, dbPath)

// Avoid
err := fmt.Errorf("database connection failed: %w", sqlErr)
```

### 2. Add Context Early

Add contextual information as soon as it's available:

```go
err := startCleanupTask(channel, interval)
if err != nil {
    err = errors.WithContext(err, "channel_name", channel.Name)
    err = errors.WithContext(err, "guild_id", channel.GuildID)
    return err
}
```

### 3. Check Error Categories

Use helper functions to determine how to handle errors:

```go
err := executeOperation()
if err != nil {
    if errors.IsCritical(err) {
        log.Fatal(err)
    } else if errors.IsTransient(err) {
        return retry(executeOperation)
    } else {
        log.Error(err)
    }
}
```

### 4. Log Structured Errors

Serialize errors to JSON for structured logging:

```go
err := performDatabaseOperation()
if err != nil {
    if dbErr, ok := err.(*errors.DatabaseError); ok {
        jsonData, _ := json.Marshal(dbErr)
        logger.Error("Database operation failed: %s", string(jsonData))
    }
}
```

### 5. Preserve Error Chains

Always wrap errors to preserve the error chain:

```go
result, err := externalLibrary.DoSomething()
if err != nil {
    return errors.NewDatabaseQueryError(err, query)
}
```

## Migration Guide

To integrate these error types into existing code:

1. **Identify error creation points** in your codebase
2. **Replace generic errors** with specific error types
3. **Add context** to errors as they propagate
4. **Update error handling** to check categories
5. **Update logging** to leverage structured error data

Example migration:

```go
// Before
func getChannelConfig(id string) (*Config, error) {
    config, err := db.Query("SELECT * FROM channels WHERE id = ?", id)
    if err != nil {
        return nil, fmt.Errorf("failed to get channel config: %w", err)
    }
    return config, nil
}

// After
func getChannelConfig(id string) (*Config, error) {
    query := "SELECT * FROM channels WHERE id = ?"
    config, err := db.Query(query, id)
    if err != nil {
        if err == sql.ErrNoRows {
            return nil, errors.NewDatabaseNotFoundError("channels", id)
        }
        dbErr := errors.NewDatabaseQueryError(err, query)
        return nil, errors.WithContext(dbErr, "channel_id", id)
    }
    return config, nil
}
```

## Testing

The error package includes comprehensive tests. Run them with:

```bash
go test ./internal/errors/... -v
```

## Future Enhancements

Potential future additions (out of scope for initial implementation):
- Metrics/monitoring integration
- Error localization/internationalization
- Automatic error reporting to external services
- Error rate limiting and aggregation
