package bot

import (
	"errors"
	"sync"
)

const (
	immediateCleanupBusyTitle      = "⏳ 삭제 진행 중"
	immediateCleanupBusyMessage    = "이 채널에서는 이미 즉시 삭제가 진행 중입니다. 완료된 후 다시 시도해 주세요."
	immediateCleanupFailureMessage = "메시지 삭제 중 오류가 발생했습니다. 잠시 후 다시 시도해 주세요."

	immediateCleanupInterruptedTitle   = "⚠️ 삭제 중단"
	immediateCleanupInterruptedMessage = "봇이 종료되어 삭제가 중단되었습니다. 지금까지 메시지 %d개가 삭제되었습니다."
	immediateCleanupShutdownMessage    = "봇이 종료 중이라 삭제를 시작하지 못했습니다. 잠시 후 다시 시도해 주세요."
)

var errImmediateCleanupInterrupted = errors.New("immediate cleanup interrupted by shutdown")

type immediateCleanupFlights struct {
	mu      sync.Mutex
	running map[string]struct{}
}

func (f *immediateCleanupFlights) reserve(channelID string) (func(), bool) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if _, exists := f.running[channelID]; exists {
		return nil, false
	}
	if f.running == nil {
		f.running = make(map[string]struct{})
	}
	f.running[channelID] = struct{}{}

	var once sync.Once
	return func() {
		once.Do(func() {
			f.mu.Lock()
			delete(f.running, channelID)
			f.mu.Unlock()
		})
	}, true
}
