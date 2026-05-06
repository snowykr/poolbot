package bot

import (
	"fmt"
	"strings"

	disgodiscord "github.com/disgoorg/disgo/discord"
	disgorest "github.com/disgoorg/disgo/rest"
	"github.com/disgoorg/snowflake/v2"
)

type registeredCommand struct {
	ID   string
	Name string
}

type commandRegistrar interface {
	RegisterGlobalCommands(applicationID string, commands []commandSpec) ([]registeredCommand, error)
}

type commandRegistrarFunc func(applicationID string, commands []commandSpec) ([]registeredCommand, error)

func (f commandRegistrarFunc) RegisterGlobalCommands(applicationID string, commands []commandSpec) ([]registeredCommand, error) {
	return f(applicationID, commands)
}

type disgoCommandRegistrar struct {
	applications disgorest.Applications
}

func newDisgoCommandRegistrar(applications disgorest.Applications) commandRegistrar {
	return &disgoCommandRegistrar{applications: applications}
}

func (r *disgoCommandRegistrar) RegisterGlobalCommands(applicationID string, commands []commandSpec) ([]registeredCommand, error) {
	if r == nil || r.applications == nil {
		return nil, fmt.Errorf("disgo applications client is unavailable")
	}

	parsedApplicationID, err := parseDisgoApplicationID(applicationID)
	if err != nil {
		return nil, err
	}

	registered, err := r.applications.SetGlobalCommands(parsedApplicationID, buildDisgoApplicationCommands(commands))
	if err != nil {
		return nil, err
	}
	return registeredDisgoCommands(registered), nil
}

func parseDisgoApplicationID(applicationID string) (snowflake.ID, error) {
	parsedID, err := snowflake.Parse(strings.TrimSpace(applicationID))
	if err != nil || parsedID == 0 {
		return 0, fmt.Errorf("invalid application id %q", strings.TrimSpace(applicationID))
	}
	return parsedID, nil
}

func registeredDisgoCommands(commands []disgodiscord.ApplicationCommand) []registeredCommand {
	registered := make([]registeredCommand, 0, len(commands))
	for _, command := range commands {
		if command == nil {
			continue
		}
		registered = append(registered, registeredCommand{
			ID:   command.ID().String(),
			Name: strings.TrimSpace(command.Name()),
		})
	}
	return registered
}
