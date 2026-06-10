package bot

import "poolbot/internal/tts"

var ttsVoiceChoices = []commandOptionChoiceSpec{
	{Name: "Edge TTS 여성", Value: tts.VoiceKeyEdgeFemale},
	{Name: "Edge TTS 남성", Value: tts.VoiceKeyEdgeMale},
	{Name: "gTTS 한국어(보조)", Value: tts.VoiceKeyGTTSKo},
}

var commandDefinitions = []commandSpec{
	{
		Name:        "풀봇",
		Description: "채널의 메시지를 관리하고 TTS 기능을 설정합니다.",
		Options: []commandOptionSpec{
			{
				Type:        commandOptionTypeSubCommandGroup,
				Name:        "삭제",
				Description: "채널의 메시지를 삭제합니다.",
				Options: []commandOptionSpec{
					{
						Type:        commandOptionTypeSubCommand,
						Name:        "설정",
						Description: "채널의 메시지 삭제 방식을 설정합니다.",
						Options: []commandOptionSpec{
							{
								Type:         commandOptionTypeChannel,
								Name:         "채널",
								Description:  "대상 채널을 지정하세요.",
								Required:     true,
								ChannelTypes: []commandChannelType{commandChannelTypeGuildText},
							},
							{
								Type:        commandOptionTypeString,
								Name:        "옵션",
								Description: "삭제 옵션을 선택하세요",
								Required:    true,
								Choices: []commandOptionChoiceSpec{
									{Name: "비활성시 삭제", Value: "비활성시 삭제"},
									{Name: "타이머 삭제", Value: "타이머 삭제"},
									{Name: "즉시 삭제", Value: "즉시 삭제"},
								},
							},
							{
								Type:        commandOptionTypeString,
								Name:        "시간",
								Description: "시간을 지정하세요. 예: 30초, 10분, 1시간, 1일",
							},
						},
					},
					{
						Type:        commandOptionTypeSubCommand,
						Name:        "끄기",
						Description: "채널의 자동 삭제를 비활성화합니다.",
						Options: []commandOptionSpec{
							{
								Type:         commandOptionTypeChannel,
								Name:         "채널",
								Description:  "대상 채널을 지정하세요.",
								Required:     true,
								ChannelTypes: []commandChannelType{commandChannelTypeGuildText},
							},
						},
					},
					{
						Type:        commandOptionTypeSubCommand,
						Name:        "상태",
						Description: "채널의 자동 삭제 상태를 확인합니다.",
						Options: []commandOptionSpec{
							{
								Type:         commandOptionTypeChannel,
								Name:         "채널",
								Description:  "대상 채널을 지정하세요. 생략하면 현재 채널을 확인합니다.",
								ChannelTypes: []commandChannelType{commandChannelTypeGuildText},
							},
						},
					},
				},
			},
			{
				Type:        commandOptionTypeSubCommandGroup,
				Name:        "tts",
				Description: "TTS 기능을 설정합니다.",
				Options: []commandOptionSpec{
					{
						Type:        commandOptionTypeSubCommand,
						Name:        "채널",
						Description: "TTS 메시지를 읽을 채널을 설정합니다.",
						Options: []commandOptionSpec{
							{
								Type:         commandOptionTypeChannel,
								Name:         "채널",
								Description:  "TTS 메시지를 읽을 텍스트 채널을 선택하세요.",
								Required:     true,
								ChannelTypes: []commandChannelType{commandChannelTypeGuildText},
							},
						},
					},
					{
						Type:        commandOptionTypeSubCommand,
						Name:        "목소리",
						Description: "TTS 목소리를 선택합니다.",
						Options: []commandOptionSpec{
							{
								Type:        commandOptionTypeString,
								Name:        "선택",
								Description: "사용할 목소리를 선택하세요.",
								Required:    true,
								Choices:     ttsVoiceChoices,
							},
						},
					},
					{
						Type:        commandOptionTypeSubCommand,
						Name:        "봇",
						Description: "TTS 재생을 담당할 봇 계정을 설정합니다.",
						Options: []commandOptionSpec{
							{
								Type:        commandOptionTypeUser,
								Name:        "봇",
								Description: "재생용 봇 계정을 선택하세요.",
								Required:    true,
							},
						},
					},
					{
						Type:        commandOptionTypeSubCommand,
						Name:        "채팅역할",
						Description: "TTS 채팅 역할을 설정합니다.",
						Options: []commandOptionSpec{
							{
								Type:        commandOptionTypeRole,
								Name:        "역할",
								Description: "사용할 채팅 역할을 선택하세요.",
								Required:    true,
							},
						},
					},
				},
			},
			musicCommandGroupDefinition(),
		},
	},
}

func musicCommandGroupDefinition() commandOptionSpec {
	return commandOptionSpec{
		Type:        commandOptionTypeSubCommandGroup,
		Name:        "음악",
		Description: "음악 채널과 패널을 설정합니다.",
		Options: []commandOptionSpec{
			{
				Type:        commandOptionTypeSubCommand,
				Name:        "채널",
				Description: "음악 재생용 텍스트 채널을 설정합니다.",
				Options: []commandOptionSpec{
					{
						Type:         commandOptionTypeChannel,
						Name:         "채널",
						Description:  "음악 재생용 텍스트 채널을 선택하세요.",
						Required:     true,
						ChannelTypes: []commandChannelType{commandChannelTypeGuildText},
					},
				},
			},
		},
	}
}
