package bot

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"slices"
	"strings"
	"testing"
	"time"

	disgobot "github.com/disgoorg/disgo/bot"
	disgocache "github.com/disgoorg/disgo/cache"
	disgodiscord "github.com/disgoorg/disgo/discord"
	disgorest "github.com/disgoorg/disgo/rest"
)

const (
	cleanupProofChannelPath = "/channels/200"
	cleanupProofGuildPath   = "/guilds/100"
	cleanupProofRolesPath   = "/guilds/100/roles"
	cleanupProofBotPath     = "/guilds/100/members/800"
	cleanupProofCallerPath  = "/guilds/100/members/900"
	cleanupProofRequired    = discordPermissionViewChannel | discordPermissionReadMessageHistory | discordPermissionManageMessages
)

type cleanupProofTransport func(*http.Request) (*http.Response, error)

func (f cleanupProofTransport) RoundTrip(req *http.Request) (*http.Response, error) {
	return f(req)
}

func cleanupProofTextChannel(overwrites string) string {
	return `{"id":"200","guild_id":"100","type":0,"permission_overwrites":` + overwrites + `}`
}

func cleanupProofResponses() map[string]string {
	return map[string]string{
		cleanupProofChannelPath: cleanupProofTextChannel(`[]`),
		cleanupProofGuildPath:   `{"id":"100","owner_id":"700"}`,
		cleanupProofRolesPath:   `[{"id":"100","name":"@everyone","permissions":"74752"},{"id":"301","name":"풀봇","permissions":"0"}]`,
		cleanupProofBotPath:     `{"user":{"id":"800","bot":true},"roles":[]}`,
		cleanupProofCallerPath:  `{"user":{"id":"900"},"roles":["301"]}`,
	}
}

// Exercise disgo's actual REST client, including request contexts, route IDs and
// JSON decoding, without sockets or the real Discord API.
func newCleanupProofBot(t *testing.T, responses map[string]string, intercept func(*http.Request) (int, string)) (*Bot, disgocache.Caches, *[]string) {
	t.Helper()
	var requested []string
	transport := cleanupProofTransport(func(req *http.Request) (*http.Response, error) {
		requested = append(requested, req.URL.Path)
		if req.Method != http.MethodGet || req.Host != "cleanup-proof.invalid" || req.Header.Get("Authorization") != "Bot proof-token" {
			t.Error("unexpected cleanup proof REST request")
		}
		if _, ok := req.Context().Deadline(); !ok {
			t.Error("cleanup proof REST request lost its deadline")
		}
		var status int
		var body string
		if intercept != nil {
			status, body = intercept(req)
		}
		if status == 0 {
			var ok bool
			body, ok = responses[req.URL.Path]
			if !ok {
				return nil, fmt.Errorf("unexpected cleanup proof route: %s", req.URL.Path)
			}
			status = http.StatusOK
		}
		return &http.Response{
			StatusCode: status,
			Header:     http.Header{"Content-Type": {"application/json"}},
			Body:       io.NopCloser(strings.NewReader(body)),
		}, nil
	})
	caches := disgocache.New(disgocache.WithCaches(disgocache.FlagGuilds, disgocache.FlagRoles, disgocache.FlagChannels, disgocache.FlagMembers))
	caches.SetSelfUser(disgodiscord.OAuth2User{User: disgodiscord.User{ID: 800, Bot: true}})
	client := &disgobot.Client{
		ApplicationID: 999,
		Caches:        caches,
		Rest: disgorest.New(disgorest.NewClient("proof-token", disgorest.WithURL("https://cleanup-proof.invalid"),
			disgorest.WithHTTPClient(&http.Client{Transport: transport}))),
	}
	return &Bot{runtime: newDisgoRuntime(client), stateCache: newDisgoStateCache(client)}, caches, &requested
}

func TestFreshCleanupReactivationPermissionsIgnoresStaleAllowedCache(t *testing.T) {
	for _, denied := range []int64{discordPermissionViewChannel, discordPermissionReadMessageHistory, discordPermissionManageMessages, cleanupProofRequired} {
		t.Run(fmt.Sprint(denied), func(t *testing.T) {
			responses := cleanupProofResponses()
			responses[cleanupProofChannelPath] = cleanupProofTextChannel(fmt.Sprintf(`[{"id":"800","type":1,"allow":"0","deny":"%d"}]`, denied))
			b, caches, requested := newCleanupProofBot(t, responses, nil)
			var cachedChannel disgodiscord.GuildTextChannel
			if err := cachedChannel.UnmarshalJSON([]byte(cleanupProofTextChannel(`[]`))); err != nil {
				t.Fatal(err)
			}
			caches.AddChannel(cachedChannel)
			caches.AddGuild(disgodiscord.CacheGuild{Guild: disgodiscord.Guild{ID: 100, OwnerID: 800}})
			caches.AddRole(disgodiscord.Role{GuildID: 100, ID: 100, Permissions: disgodiscord.PermissionAdministrator})
			caches.AddMember(disgodiscord.Member{GuildID: 100, User: disgodiscord.User{ID: 800, Bot: true}})

			ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
			defer cancel()
			got, named, err := b.freshCleanupReactivationPermissions(ctx, "100", "200", "", nil)
			if want := cleanupProofRequired &^ denied; got != want || named || err != nil {
				t.Fatalf("permissions = %d, named = %t, error = %v; want %d, false, nil", got, named, err, want)
			}
			wantRoutes := []string{cleanupProofChannelPath, cleanupProofGuildPath, cleanupProofRolesPath, cleanupProofBotPath}
			if !slices.Equal(*requested, wantRoutes) {
				t.Fatalf("routes = %v, want %v", *requested, wantRoutes)
			}
			guild, _ := caches.Guild(100)
			role, _ := caches.Role(100, 100)
			channel, ok := caches.Channel(200)
			if guild.OwnerID != 800 || role.Permissions != disgodiscord.PermissionAdministrator || !ok || len(channel.(disgodiscord.GuildTextChannel).PermissionOverwrites()) != 0 {
				t.Fatal("fresh proof overwrote the live cache")
			}
		})
	}
}

func TestFreshCleanupReactivationPermissionsOverwritesAndGuildAuthority(t *testing.T) {
	const roleOverwrites = `[{"id":"100","type":0,"allow":"0","deny":"74752"},{"id":"301","type":0,"allow":"73728","deny":"0"},{"id":"302","type":0,"allow":"0","deny":"73728"},{"id":"800","type":1,"allow":"1024","deny":"65536"}]`
	for _, tc := range []struct {
		name, owner, rolePermissions, overwrites string
		want                                     int64
	}{
		{"role allows beat role denies; member beats roles", "700", "0", roleOverwrites, discordPermissionViewChannel | discordPermissionManageMessages},
		{"administrator ignores overwrites", "700", "8", roleOverwrites, int64(disgodiscord.PermissionsAll)},
		{"owner ignores overwrites", "800", "0", roleOverwrites, int64(disgodiscord.PermissionsAll)},
		{"channel overwrite does not confer administrator", "700", "0", `[{"id":"800","type":1,"allow":"8","deny":"74752"}]`, 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			responses := cleanupProofResponses()
			responses[cleanupProofChannelPath] = cleanupProofTextChannel(tc.overwrites)
			responses[cleanupProofGuildPath] = `{"id":"100","owner_id":"` + tc.owner + `"}`
			responses[cleanupProofRolesPath] = `[{"id":"100","name":"@everyone","permissions":"74752"},{"id":"301","name":"first","permissions":"` + tc.rolePermissions + `"},{"id":"302","name":"second","permissions":"0"}]`
			responses[cleanupProofBotPath] = `{"user":{"id":"800","bot":true},"guild_id":"100","roles":["301","302"]}`
			b, _, _ := newCleanupProofBot(t, responses, nil)
			ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
			defer cancel()
			got, named, err := b.freshCleanupReactivationPermissions(ctx, "100", "200", "", nil)
			if got != tc.want || named || err != nil {
				t.Fatalf("permissions = %d, named = %t, error = %v; want %d, false, nil", got, named, err, tc.want)
			}
		})
	}
}

func TestFreshCleanupReactivationPermissionsVerifiesNamedCallerRole(t *testing.T) {
	for _, tc := range []struct {
		name, freshName, freshRoles, snapshotRole string
		want                                      bool
	}{
		{"still authorized", "풀봇", `["301"]`, "301", true},
		{"role renamed", "obsolete", `["301"]`, "301", false},
		{"role revoked", "풀봇", `[]`, "301", false},
		{"fresh role not in interaction", "풀봇", `["301"]`, "999", false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			responses := cleanupProofResponses()
			responses[cleanupProofRolesPath] = `[{"id":"100","name":"@everyone","permissions":"74752"},{"id":"301","name":"` + tc.freshName + `","permissions":"0"}]`
			responses[cleanupProofCallerPath] = `{"user":{"id":"900"},"roles":` + tc.freshRoles + `}`
			b, caches, requested := newCleanupProofBot(t, responses, nil)
			caches.AddRole(disgodiscord.Role{GuildID: 100, ID: 301, Name: "풀봇"})
			ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
			defer cancel()
			got, named, err := b.freshCleanupReactivationPermissions(ctx, "100", "200", "900", []string{tc.snapshotRole})
			var wantPermissions int64
			wantRoutes := []string{cleanupProofRolesPath, cleanupProofCallerPath}
			if tc.want {
				wantPermissions = cleanupProofRequired
				wantRoutes = append(wantRoutes, cleanupProofChannelPath, cleanupProofGuildPath, cleanupProofBotPath)
			}
			if got != wantPermissions || named != tc.want || err != nil {
				t.Fatalf("permissions = %d, named = %t, error = %v; want %d, %t, nil", got, named, err, wantPermissions, tc.want)
			}
			if !slices.Equal(*requested, wantRoutes) {
				t.Fatalf("routes = %v, want %v", *requested, wantRoutes)
			}
		})
	}
}

func TestFreshCleanupReactivationPermissionsRejectsUnknownEvidence(t *testing.T) {
	for _, tc := range []struct {
		name, path, body string
		status           int
	}{
		{"wrong channel", cleanupProofChannelPath, `{"id":"201","guild_id":"100","type":0,"permission_overwrites":[]}`, 200},
		{"wrong channel guild", cleanupProofChannelPath, `{"id":"200","guild_id":"101","type":0,"permission_overwrites":[]}`, 200},
		{"wrong channel type", cleanupProofChannelPath, `{"id":"200","guild_id":"100","type":5,"permission_overwrites":[]}`, 200},
		{"missing channel type", cleanupProofChannelPath, `{"id":"200","guild_id":"100","permission_overwrites":[]}`, 200},
		{"missing overwrites", cleanupProofChannelPath, `{"id":"200","guild_id":"100","type":0}`, 200},
		{"missing overwrite mask", cleanupProofChannelPath, cleanupProofTextChannel(`[{"id":"800","type":1,"allow":"0"}]`), 200},
		{"wrong guild", cleanupProofGuildPath, `{"id":"101","owner_id":"800"}`, 200},
		{"unknown owner", cleanupProofGuildPath, `{"id":"100"}`, 200},
		{"wrong role guild", cleanupProofRolesPath, `[{"id":"100","guild_id":"101","name":"@everyone","permissions":"74752"}]`, 200},
		{"missing everyone role", cleanupProofRolesPath, `[{"id":"301","name":"other","permissions":"74752"}]`, 200},
		{"missing role mask", cleanupProofRolesPath, `[{"id":"100","name":"@everyone"}]`, 200},
		{"wrong bot", cleanupProofBotPath, `{"user":{"id":"801","bot":true},"roles":[]}`, 200},
		{"wrong bot member guild", cleanupProofBotPath, `{"user":{"id":"800","bot":true},"guild_id":"101","roles":[]}`, 200},
		{"missing bot member", cleanupProofBotPath, `null`, 200},
		{"missing bot member role list", cleanupProofBotPath, `{"user":{"id":"800","bot":true}}`, 200},
		{"unlisted bot role", cleanupProofBotPath, `{"user":{"id":"800","bot":true},"roles":["999"]}`, 200},
		{"wrong caller", cleanupProofCallerPath, `{"user":{"id":"901"},"roles":["301"]}`, 200},
		{"unlisted caller role", cleanupProofCallerPath, `{"user":{"id":"900"},"roles":["301","999"]}`, 200},
		{"caller unavailable", cleanupProofCallerPath, `{"code":10007,"message":"Unknown Member"}`, 404},
		{"REST failure", cleanupProofRolesPath, `{"code":50001,"message":"Missing Access"}`, 403},
	} {
		t.Run(tc.name, func(t *testing.T) {
			b, _, requested := newCleanupProofBot(t, cleanupProofResponses(), func(req *http.Request) (int, string) {
				if req.URL.Path == tc.path {
					return tc.status, tc.body
				}
				return 0, ""
			})
			ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
			defer cancel()
			got, named, err := b.freshCleanupReactivationPermissions(ctx, "100", "200", "900", []string{"301"})
			if got != 0 || named || err == nil || !slices.Contains(*requested, tc.path) {
				t.Fatalf("permissions = %d, named = %t, error = %v, routes = %v; want failed proof at %s", got, named, err, *requested, tc.path)
			}
			var wantRoutes []string
			switch tc.path {
			case cleanupProofRolesPath:
				wantRoutes = []string{cleanupProofRolesPath}
			case cleanupProofCallerPath:
				wantRoutes = []string{cleanupProofRolesPath, cleanupProofCallerPath}
			}
			if wantRoutes != nil && !slices.Equal(*requested, wantRoutes) {
				t.Fatalf("routes on unproved caller = %v, want %v", *requested, wantRoutes)
			}
		})
	}
}

func TestFreshCleanupReactivationPermissionsDiscardsCanceledRESTProof(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	defer cancel()
	b, _, requested := newCleanupProofBot(t, cleanupProofResponses(), func(req *http.Request) (int, string) {
		if req.URL.Path == cleanupProofCallerPath {
			cancel()
			if !errors.Is(req.Context().Err(), context.Canceled) {
				t.Error("cancel did not reach the REST request")
			}
		}
		return 0, ""
	})
	got, named, err := b.freshCleanupReactivationPermissions(ctx, "100", "200", "900", []string{"301"})
	wantRoutes := []string{cleanupProofRolesPath, cleanupProofCallerPath}
	if got != 0 || named || !errors.Is(err, context.Canceled) || !slices.Equal(*requested, wantRoutes) {
		t.Fatalf("permissions = %d, named = %t, error = %v, routes = %v; want canceled proof with routes %v", got, named, err, *requested, wantRoutes)
	}
}

func TestFreshCleanupReactivationPermissionsRequiresBoundedContextAndIdentity(t *testing.T) {
	b, caches, requested := newCleanupProofBot(t, cleanupProofResponses(), nil)
	got, named, err := b.freshCleanupReactivationPermissions(context.Background(), "100", "200", "", nil)
	if got != 0 || named || err == nil || len(*requested) != 0 {
		t.Fatalf("missing deadline: permissions = %d, named = %t, error = %v, routes = %v", got, named, err, *requested)
	}
	expired, expire := context.WithDeadline(context.Background(), time.Now().Add(-time.Second))
	defer expire()
	got, named, err = b.freshCleanupReactivationPermissions(expired, "100", "200", "", nil)
	if got != 0 || named || !errors.Is(err, context.DeadlineExceeded) || len(*requested) != 0 {
		t.Fatalf("expired deadline: permissions = %d, named = %t, error = %v, routes = %v", got, named, err, *requested)
	}
	caches.SetSelfUser(disgodiscord.OAuth2User{})
	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	defer cancel()
	got, named, err = b.freshCleanupReactivationPermissions(ctx, "100", "200", "800", []string{"301"})
	if got != 0 || named || err == nil || len(*requested) != 0 {
		t.Fatalf("missing self identity: permissions = %d, named = %t, error = %v, routes = %v", got, named, err, *requested)
	}
}
