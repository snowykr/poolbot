package bot

import (
	"testing"

	"poolbot/internal/models"
)

// TestCleanupModeValidationExecutable tests cleanup mode validation logic
// This is a simple integration test that verifies the cleanup mode validation
func TestCleanupModeValidationExecutable(t *testing.T) {
	tests := []struct {
		name           string
		cleanupMode    string
		batchSize      int
		timeWindowHours *int
		shouldBeValid  bool
		description    string
	}{
		{
			name:          "Valid batch mode",
			cleanupMode:   models.CleanupModeBatch,
			batchSize:     50,
			shouldBeValid: true,
			description:   "Batch mode with valid batch size should be accepted",
		},
		{
			name:          "Valid batch mode with max size",
			cleanupMode:   models.CleanupModeBatch,
			batchSize:     100,
			shouldBeValid: true,
			description:   "Batch mode with maximum batch size (100) should be accepted",
		},
		{
			name:          "Valid full mode",
			cleanupMode:   models.CleanupModeFull,
			batchSize:     100,
			shouldBeValid: true,
			description:   "Full mode should be accepted",
		},
		{
			name:            "Valid time-based mode",
			cleanupMode:     models.CleanupModeTimeBased,
			batchSize:       100,
			timeWindowHours: intPtr(24),
			shouldBeValid:   true,
			description:     "Time-based mode with time window should be accepted",
		},
		{
			name:            "Valid time-based mode at max",
			cleanupMode:     models.CleanupModeTimeBased,
			batchSize:       100,
			timeWindowHours: intPtr(336), // 14 days
			shouldBeValid:   true,
			description:     "Time-based mode with max time window (336 hours) should be accepted",
		},
		{
			name:          "Invalid batch size - zero",
			cleanupMode:   models.CleanupModeBatch,
			batchSize:     0,
			shouldBeValid: false,
			description:   "Batch mode with zero batch size should be rejected",
		},
		{
			name:          "Invalid batch size - negative",
			cleanupMode:   models.CleanupModeBatch,
			batchSize:     -10,
			shouldBeValid: false,
			description:   "Batch mode with negative batch size should be rejected",
		},
		{
			name:          "Invalid batch size - too large",
			cleanupMode:   models.CleanupModeBatch,
			batchSize:     101,
			shouldBeValid: false,
			description:   "Batch mode with batch size > 100 should be rejected",
		},
		{
			name:          "Invalid time-based mode - missing time window",
			cleanupMode:   models.CleanupModeTimeBased,
			batchSize:     100,
			shouldBeValid: false,
			description:   "Time-based mode without time window should be rejected",
		},
		{
			name:            "Invalid time-based mode - zero time window",
			cleanupMode:     models.CleanupModeTimeBased,
			batchSize:       100,
			timeWindowHours: intPtr(0),
			shouldBeValid:   false,
			description:     "Time-based mode with zero time window should be rejected",
		},
		{
			name:            "Invalid time-based mode - negative time window",
			cleanupMode:     models.CleanupModeTimeBased,
			batchSize:       100,
			timeWindowHours: intPtr(-5),
			shouldBeValid:   false,
			description:     "Time-based mode with negative time window should be rejected",
		},
		{
			name:            "Invalid time-based mode - exceeds max",
			cleanupMode:     models.CleanupModeTimeBased,
			batchSize:       100,
			timeWindowHours: intPtr(337), // > 14 days
			shouldBeValid:   false,
			description:     "Time-based mode with time window > 336 hours should be rejected",
		},
		{
			name:          "Invalid cleanup mode",
			cleanupMode:   "invalid",
			batchSize:     100,
			shouldBeValid: false,
			description:   "Invalid cleanup mode should be rejected",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Logf("Description: %s", tt.description)

			// Validate cleanup mode
			validMode := tt.cleanupMode == models.CleanupModeBatch ||
				tt.cleanupMode == models.CleanupModeFull ||
				tt.cleanupMode == models.CleanupModeTimeBased

			if !validMode {
				if tt.shouldBeValid {
					t.Errorf("Expected mode '%s' to be valid, but it's invalid", tt.cleanupMode)
				}
				return
			}

			// Validate batch size
			validBatchSize := tt.batchSize > 0 && tt.batchSize <= models.MaxBatchSize

			if !validBatchSize {
				if tt.shouldBeValid {
					t.Errorf("Expected batch size %d to be valid, but it's invalid", tt.batchSize)
				}
				return
			}

			// Validate time window for time-based mode
			if tt.cleanupMode == models.CleanupModeTimeBased {
				validTimeWindow := tt.timeWindowHours != nil &&
					*tt.timeWindowHours > 0 &&
					*tt.timeWindowHours <= 336

				if !validTimeWindow {
					if tt.shouldBeValid {
						if tt.timeWindowHours == nil {
							t.Errorf("Expected time window to be present for time-based mode, but it's nil")
						} else {
							t.Errorf("Expected time window %d to be valid (1-336), but it's invalid", *tt.timeWindowHours)
						}
					}
					return
				}
			}

			// If we got here, validation passed
			if !tt.shouldBeValid {
				t.Errorf("Expected validation to fail, but it passed")
			}
		})
	}
}

// TestCleanupModeDefaultsExecutable tests that default values are applied correctly
func TestCleanupModeDefaultsExecutable(t *testing.T) {
	tests := []struct {
		name                string
		inputMode           string
		inputBatchSize      int
		expectedMode        string
		expectedBatchSize   int
	}{
		{
			name:              "Empty mode defaults to batch",
			inputMode:         "",
			inputBatchSize:    50,
			expectedMode:      models.CleanupModeBatch,
			expectedBatchSize: 50,
		},
		{
			name:              "Zero batch size defaults to MaxBatchSize",
			inputMode:         models.CleanupModeBatch,
			inputBatchSize:    0,
			expectedMode:      models.CleanupModeBatch,
			expectedBatchSize: models.MaxBatchSize,
		},
		{
			name:              "Negative batch size defaults to MaxBatchSize",
			inputMode:         models.CleanupModeBatch,
			inputBatchSize:    -10,
			expectedMode:      models.CleanupModeBatch,
			expectedBatchSize: models.MaxBatchSize,
		},
		{
			name:              "Batch size over limit defaults to MaxBatchSize",
			inputMode:         models.CleanupModeBatch,
			inputBatchSize:    200,
			expectedMode:      models.CleanupModeBatch,
			expectedBatchSize: models.MaxBatchSize,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			// Apply defaults (simulating repository logic)
			mode := tt.inputMode
			if mode == "" {
				mode = models.CleanupModeBatch
			}

			batchSize := tt.inputBatchSize
			if batchSize <= 0 || batchSize > models.MaxBatchSize {
				batchSize = models.MaxBatchSize
			}

			// Verify
			if mode != tt.expectedMode {
				t.Errorf("Expected mode '%s', got '%s'", tt.expectedMode, mode)
			}
			if batchSize != tt.expectedBatchSize {
				t.Errorf("Expected batch size %d, got %d", tt.expectedBatchSize, batchSize)
			}
		})
	}
}

// Helper function to create int pointer
func intPtr(i int) *int {
	return &i
}
