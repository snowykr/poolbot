package disgoproof

import (
	"context"
	"net/http"
	"testing"

	"github.com/disgoorg/disgo"
	disgobot "github.com/disgoorg/disgo/bot"
	disgodiscord "github.com/disgoorg/disgo/discord"
	disgoevents "github.com/disgoorg/disgo/events"
	disgogateway "github.com/disgoorg/disgo/gateway"
	disgorest "github.com/disgoorg/disgo/rest"
	disgovoice "github.com/disgoorg/disgo/voice"
	"github.com/disgoorg/snowflake/v2"
)

func TestProofSpikeBuildsDisgoClientWithRequiredSurfaces(t *testing.T) {
	manager := disgovoice.NewManager(
		func(context.Context, snowflake.ID, *snowflake.ID, bool, bool) error { return nil },
		snowflake.ID(1),
	)

	client, err := disgo.New(
		"MQ.cHJvb2Y.c2ln",
		disgobot.WithGatewayConfigOpts(disgogateway.WithIntents(
			disgogateway.IntentGuilds,
			disgogateway.IntentGuildMessages,
			disgogateway.IntentGuildVoiceStates,
			disgogateway.IntentMessageContent,
		)),
		disgobot.WithEventListenerFunc(func(disgoevents.Ready) {}),
		disgobot.WithVoiceManager(manager),
	)
	if err != nil {
		t.Fatalf("disgo.New returned error for compile-only proof client: %v", err)
	}
	if client == nil {
		t.Fatal("disgo.New returned nil client")
	}
	if !client.HasGateway() {
		t.Fatal("expected proof client to expose a gateway")
	}
	if client.Rest == nil {
		t.Fatal("expected proof client to expose rest surface")
	}
	if client.VoiceManager == nil {
		t.Fatal("expected proof client to expose voice manager")
	}
}

func TestProofSpikeRestErrorClassificationSurface(t *testing.T) {
	err := &disgorest.Error{
		Response: &http.Response{StatusCode: http.StatusForbidden, Status: "403 Forbidden"},
		Code:     disgorest.JSONErrorCodeUnknownMessage,
		Message:  "unknown message",
	}
	if !disgorest.IsJSONErrorCode(err, disgorest.JSONErrorCodeUnknownMessage) {
		t.Fatal("expected rest.IsJSONErrorCode to classify disgo rest error")
	}
	if !disgorest.IsJSONErrorCode(err, disgorest.JSONErrorCodeUnknownMessage, disgorest.JSONErrorCodeUnknownChannel) {
		t.Fatal("expected rest.IsJSONErrorCode to classify one-of codes")
	}
}

func TestProofSpikeVoiceManagerCreatesConn(t *testing.T) {
	manager := disgovoice.NewManager(
		func(context.Context, snowflake.ID, *snowflake.ID, bool, bool) error { return nil },
		snowflake.ID(1),
	)
	conn := manager.CreateConn(snowflake.ID(2))
	if conn == nil {
		t.Fatal("expected disgo voice manager to create a conn")
	}
}

func TestProofSpikeCompileOnlySurfaceReferences(t *testing.T) {
	_ = _assertProofSpikeOpenCloseSurface
	_ = _assertProofSpikeCommandRegistrationSurface
	_ = _assertProofSpikeInteractionSurface
	_ = _assertProofSpikeLookupSurface
	_ = _assertProofSpikeVoiceManagerSurface
	if got := disgoddResponseTypeCreateMessage(); got != disgodiscord.InteractionResponseTypeCreateMessage {
		t.Fatalf("expected create-message interaction response type, got %v", got)
	}
	var _ disgovoice.OpusFrameReceiver = noopOpusReceiver{}
}

func _assertProofSpikeOpenCloseSurface(client *disgobot.Client) {
	var ctx context.Context
	_ = client.OpenGateway(ctx)
	client.Close(ctx)
}

func _assertProofSpikeCommandRegistrationSurface(apps disgorest.Applications, applicationID, guildID snowflake.ID) {
	commands := []disgodiscord.ApplicationCommandCreate{
		disgodiscord.SlashCommandCreate{
			Name:        "풀봇",
			Description: "proof",
		},
	}
	_, _ = apps.SetGlobalCommands(applicationID, commands)
	_, _ = apps.SetGuildCommands(applicationID, guildID, commands)
}

func _assertProofSpikeInteractionSurface(interactions disgorest.Interactions, applicationID, interactionID snowflake.ID, token string) {
	response := disgodiscord.InteractionResponse{
		Type: disgoddResponseTypeCreateMessage(),
		Data: disgodiscord.NewMessageCreate().WithContent("proof"),
	}
	_ = interactions.CreateInteractionResponse(interactionID, token, response)
	_, _ = interactions.CreateFollowupMessage(applicationID, token, disgodiscord.NewMessageCreate().WithContent("followup"))
}

func _assertProofSpikeLookupSurface(channels disgorest.Channels, members disgorest.Members, guilds disgorest.Guilds, channelID, guildID, userID snowflake.ID) {
	_, _ = channels.GetChannel(channelID)
	_, _ = members.GetMember(guildID, userID)
	_, _ = guilds.GetRoles(guildID)
}

func _assertProofSpikeVoiceManagerSurface(manager disgovoice.Manager, conn disgovoice.Conn, receiver disgovoice.OpusFrameReceiver, state disgogateway.EventVoiceStateUpdate, server disgogateway.EventVoiceServerUpdate) {
	manager.HandleVoiceStateUpdate(state)
	manager.HandleVoiceServerUpdate(server)
	conn.SetOpusFrameReceiver(receiver)
}

func disgoddResponseTypeCreateMessage() disgodiscord.InteractionResponseType {
	return disgodiscord.InteractionResponseTypeCreateMessage
}

type noopOpusReceiver struct{}

func (noopOpusReceiver) ReceiveOpusFrame(snowflake.ID, *disgovoice.Packet) error { return nil }
func (noopOpusReceiver) CleanupUser(snowflake.ID)                                {}
func (noopOpusReceiver) Close()                                                  {}
