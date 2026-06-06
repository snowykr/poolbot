package bot

const (
	musicCommandColor        = 0x57F287
	musicCommandErrorColor   = 0xED4245
	musicCommandEmptyMessage = "검색어를 입력해 주세요."
	musicCommandIdleMessage  = "현재 재생 중인 음악이 없습니다."
)

func (b *Bot) handleMusicCommandInvocationHandle(handle commandInteractionHandle, ctx poolBotInteractionContext, invocation poolBotCommandInvocation) {
	switch invocation.LeafName {
	case "재생":
		b.handleMusicPlayCommandHandle(handle, ctx, invocation.Options)
	case "정지", "건너뛰기", "대기열", "현재곡":
		b.respondWithEmbedHandle(handle, "🎵 음악", musicCommandIdleMessage, musicCommandColor, true)
	default:
		b.respondWithEmbedHandle(handle, "❌ 오류", "알 수 없는 음악 명령어입니다.", musicCommandErrorColor, true)
	}
}

func (b *Bot) handleMusicPlayCommandHandle(handle commandInteractionHandle, _ poolBotInteractionContext, options []*commandInteractionOption) {
	req, err := parseMusicPlayCommandRequest(options)
	if err != nil {
		b.respondWithEmbedHandle(handle, "❌ 오류", musicCommandEmptyMessage, musicCommandErrorColor, true)
		return
	}
	b.respondWithEmbedHandle(handle, "🎵 음악", "노래를 준비하고 있어요: "+req.Query, musicCommandColor, true)
}
