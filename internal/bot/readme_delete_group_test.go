package bot

import (
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"testing"
)

func TestReadmeDocumentsDeleteGroupAndDisable(t *testing.T) {
	content, err := os.ReadFile(readmePath(t))
	if err != nil {
		t.Fatalf("read README: %v", err)
	}
	readme := string(content)

	for _, expected := range []string{
		"/풀봇 삭제 설정 채널:[채널 선택]",
		"/풀봇 삭제 상태 채널:[채널 선택]",
		"/풀봇 삭제 끄기 채널:[채널 선택]",
		"/풀봇 삭제 상태 채널:#general",
		"/풀봇 삭제 끄기 채널:#general",
	} {
		if !strings.Contains(readme, expected) {
			t.Fatalf("expected README to include %q", expected)
		}
	}
	for _, removed := range []string{
		"/풀봇 삭제 채널:#general 옵션:비활성시 삭제 시간:끄기",
		"`끄기` (자동 삭제 설정 제거",
		"/풀봇 삭제 설정 채널:#general 옵션:상태",
	} {
		if strings.Contains(readme, removed) {
			t.Fatalf("expected README to omit legacy disable copy %q", removed)
		}
	}
}

func readmePath(t *testing.T) string {
	t.Helper()

	_, file, _, ok := runtime.Caller(0)
	if !ok {
		t.Fatal("resolve test file path")
	}

	return filepath.Join(filepath.Dir(file), "..", "..", "README.md")
}
