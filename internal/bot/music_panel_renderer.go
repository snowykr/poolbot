package bot

import (
	"fmt"
	"net/url"
	"strings"
	"time"
	"unicode/utf8"

	"poolbot/internal/music"
)

func renderMusicPanelMessageWithConfig(snapshot music.SessionSnapshot) discordMessageSpec {
	embed := discordEmbedSpec{Title: "🎵 음악", Description: "현재 재생 중인 음악이 없습니다.", Color: musicCommandColor}
	if snapshot.Current != nil {
		embed.Title = nonEmpty(sanitizeMusicPanelDisplayText(snapshot.Current.Title), "🎵 음악")
		embed.Description = "현재 재생 중"
		embed.Thumbnail = safeMusicPanelThumbnailURL(snapshot.Current.Thumbnail)
		if snapshot.Paused {
			embed.Description = "일시정지됨"
		}
		embed.Fields = []discordEmbedFieldSpec{
			{Name: "길이", Value: nonEmpty(sanitizeMusicPanelDisplayText(snapshot.Current.Duration), "알 수 없음"), Inline: true},
			{Name: "업로더", Value: nonEmpty(sanitizeMusicPanelDisplayText(snapshot.Current.Uploader), "알 수 없음"), Inline: true},
			{Name: "신청자", Value: requesterMention(snapshot.Current.RequestedByID, snapshot.Current.RequestedBy), Inline: true},
			{Name: "대기열", Value: fmt.Sprintf("%d곡", len(snapshot.Queue)), Inline: true},
			{Name: "시작 시간", Value: formatMusicPanelTime(snapshot.CurrentStartedAt), Inline: true},
			{Name: "예상 종료 시간", Value: formatMusicPanelEstimatedEndTime(snapshot), Inline: true},
		}
	}
	previousDisabled := snapshot.Current == nil
	playDisabled := snapshot.Current == nil
	stopDisabled := snapshot.Current == nil
	nextDisabled := snapshot.Current == nil && len(snapshot.Queue) == 0
	playLabel := "일시정지"
	if snapshot.Paused {
		playLabel = "재생"
	}
	components := []discordActionRowSpec{
		{Buttons: []discordButtonSpec{
			{CustomID: "music:ctrl:prev", Label: "이전 곡", Style: discordButtonStyleSecondary, Disabled: previousDisabled},
			{CustomID: "music:ctrl:toggle", Label: playLabel, Style: discordButtonStylePrimary, Disabled: playDisabled},
			{CustomID: "music:ctrl:stop", Label: "정지", Style: discordButtonStyleDanger, Disabled: stopDisabled},
			{CustomID: "music:ctrl:next", Label: "다음 곡", Style: discordButtonStyleSecondary, Disabled: nextDisabled},
		}},
	}
	selectSpec := discordStringSelectSpec{CustomID: fmt.Sprintf("music:queue:%d", snapshot.QueueGeneration), Placeholder: "대기열", MinValues: 1, MaxValues: 1, Disabled: len(snapshot.Queue) == 0}
	for i, track := range snapshot.Queue {
		if len(selectSpec.Options) >= 25 {
			break
		}
		value := fmt.Sprintf("%d:%s", snapshot.QueueGeneration, nonEmpty(track.QueueItemID, fmt.Sprintf("queue-%d", i+1)))
		label := fmt.Sprintf("%d. %s", i+1, nonEmpty(sanitizeMusicPanelDisplayText(track.Title), "대기열 항목"))
		selectSpec.Options = append(selectSpec.Options, discordStringSelectOptionSpec{Label: truncateDiscordText(label, 100), Value: truncateDiscordText(value, 100), Description: truncateDiscordText(queueOptionDescription(track), 100)})
	}
	if len(selectSpec.Options) == 0 {
		selectSpec.Options = append(selectSpec.Options, discordStringSelectOptionSpec{Label: "대기열 없음", Value: "empty"})
	}
	components = append(components, discordActionRowSpec{StringSelect: &selectSpec})
	components = append(components, discordActionRowSpec{Buttons: []discordButtonSpec{{CustomID: musicPanelAddCustomID, Label: "음악 추가", Style: discordButtonStyleSuccess}}})
	return discordMessageSpec{Embeds: []discordEmbedSpec{embed}, Components: components}
}

func formatMusicPanelEstimatedEndTime(snapshot music.SessionSnapshot) string {
	if snapshot.Paused || snapshot.CurrentEstimatedEndAt.IsZero() {
		return "--"
	}
	return formatMusicPanelTime(snapshot.CurrentEstimatedEndAt)
}

func formatMusicPanelTime(value time.Time) string {
	if value.IsZero() {
		return "--"
	}
	return fmt.Sprintf("<t:%d:t>", value.Unix())
}
func nonEmpty(value, fallback string) string {
	if strings.TrimSpace(value) == "" {
		return fallback
	}
	return strings.TrimSpace(value)
}
func requesterMention(id, fallback string) string {
	if strings.TrimSpace(id) != "" {
		return "<@" + strings.TrimSpace(id) + ">"
	}
	return nonEmpty(sanitizeMusicPanelDisplayText(fallback), "알 수 없음")
}
func queueOptionDescription(track music.Track) string {
	return sanitizeMusicPanelDisplayText(strings.TrimSpace(strings.Join([]string{track.Duration, track.Uploader, track.RequestedBy}, " ")))
}
func safeMusicPanelThumbnailURL(value string) string {
	trimmed := strings.TrimSpace(value)
	if trimmed == "" {
		return ""
	}
	parsed, err := url.Parse(trimmed)
	if err != nil || parsed.Host == "" || parsed.User != nil || parsed.Fragment != "" {
		return ""
	}
	if parsed.Scheme != "http" && parsed.Scheme != "https" {
		return ""
	}
	query, err := url.ParseQuery(parsed.RawQuery)
	if err != nil || hasSensitiveMusicPanelThumbnailQuery(query) {
		return ""
	}
	return trimmed
}
func hasSensitiveMusicPanelThumbnailQuery(query url.Values) bool {
	for key := range query {
		normalized := strings.ToLower(strings.ReplaceAll(key, "_", "-"))
		switch normalized {
		case "access-token", "api-key", "auth", "authorization", "cookie", "password", "proxy", "refresh-token", "secret", "sig", "signature", "token", "x-amz-credential", "x-amz-security-token", "x-amz-signature", "x-goog-signature":
			return true
		}
	}
	return false
}
func truncateDiscordText(value string, limit int) string {
	if limit <= 0 || utf8.RuneCountInString(value) <= limit {
		return value
	}
	r := []rune(value)
	return string(r[:limit-1]) + "…"
}
