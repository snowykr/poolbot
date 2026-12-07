package disgovoice

// JoinCleanupLeaveError reports a failed join whose cleanup disconnected the
// bot from a voice channel that the attempt had already entered.
type JoinCleanupLeaveError struct {
	ChannelID string
	Err       error
}

func (e *JoinCleanupLeaveError) Error() string {
	return e.Err.Error()
}

func (e *JoinCleanupLeaveError) Unwrap() error {
	return e.Err
}
