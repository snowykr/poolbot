package main

import (
	"fmt"
	"net/url"
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"strings"
	"testing"
	"time"

	"go.yaml.in/yaml/v3"
)

const (
	composeHealthcheckMinStartPeriod = 30 * time.Second
	composeStopGraceMargin           = 5 * time.Second
	cartesiaAPIKeyEnv                = "CARTESIA_API_KEY"
	sidecarPortEnv                   = "TTS_SERVER_PORT"
)

var (
	shippedDockerfiles = []string{"Dockerfile", "services/tts-server/Dockerfile"}
	actionCommitPin    = regexp.MustCompile(`^[^@\s]+@[0-9a-f]{40}$`)
	imageDigestPin     = regexp.MustCompile(`^[^@\s]+:[^@\s]+@sha256:[0-9a-f]{64}$`)
	sha256Hex          = regexp.MustCompile(`^[0-9a-f]{64}$`)
	makefileDefault    = regexp.MustCompile(`(?m)^(\w+) \?= (\S+)$`)
	installerDefault   = regexp.MustCompile(`(?m)^((?:LIBDAVE|GODAVE)_\w+)="\$\{(\w+):-([^}]*)\}"$`)
)

func TestComposeStopGracePeriodOutlastsShutdownWatchdog(t *testing.T) {
	bot := loadCompose(t).service(t, "poolbot")
	grace, err := time.ParseDuration(bot.StopGracePeriod)
	if err != nil {
		t.Fatalf("poolbot stop_grace_period %q: %v", bot.StopGracePeriod, err)
	}
	if minimum := shutdownTimeout + composeStopGraceMargin; grace < minimum {
		t.Fatalf("poolbot stop_grace_period %s is below %s: Docker would SIGKILL before the %s shutdown watchdog fires", grace, minimum, shutdownTimeout)
	}
}

func TestComposeHealthcheckStartPeriods(t *testing.T) {
	for name, service := range loadCompose(t).Services {
		if err := validateComposeHealthcheckStartPeriod(service.Healthcheck); err != nil {
			t.Errorf("compose service %s: %v", name, err)
		}
	}
}

func TestComposeHealthcheckStartPeriodValidation(t *testing.T) {
	for _, tc := range []struct {
		name        string
		serviceYAML string
		wantError   string
	}{
		{name: "no probe", serviceYAML: "image: test"},
		{name: "missing", serviceYAML: "healthcheck: {test: ['CMD', 'true']} # start_period: 60s", wantError: "required"},
		{name: "invalid", serviceYAML: "healthcheck: {start_period: not-a-duration}", wantError: "invalid"},
		{name: "below minimum", serviceYAML: "healthcheck: {start_period: 29999ms}", wantError: "below"},
		{name: "at minimum", serviceYAML: "healthcheck: {start_period: 30s}"},
		{name: "above minimum", serviceYAML: "healthcheck: {start_period: 1m5s}"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var service composeService
			if err := yaml.Unmarshal([]byte(tc.serviceYAML), &service); err != nil {
				t.Fatal(err)
			}
			err := validateComposeHealthcheckStartPeriod(service.Healthcheck)
			if tc.wantError == "" {
				if err != nil {
					t.Fatal(err)
				}
			} else if err == nil || !strings.Contains(err.Error(), tc.wantError) {
				t.Errorf("validation error = %v, want error containing %q", err, tc.wantError)
			}
		})
	}
}

func TestComposeCartesiaAPIKeyIsScopedToSidecar(t *testing.T) {
	compose := loadCompose(t)
	bot := composeEnvironment(t, compose.service(t, "poolbot").Environment)
	if key := bot[cartesiaAPIKeyEnv]; !key.explicit || key.value != "" {
		t.Errorf("poolbot must explicitly set %s to an empty value to override env_file", cartesiaAPIKeyEnv)
	}
	sidecar := composeEnvironment(t, compose.service(t, "poolbot_tts").Environment)
	if key := sidecar[cartesiaAPIKeyEnv]; key.value != "${CARTESIA_API_KEY:-}" {
		t.Errorf("poolbot_tts must receive the optional %s from Compose interpolation", cartesiaAPIKeyEnv)
	}
}

func TestComposeDiscordTokensComeFromRootEnvFile(t *testing.T) {
	bot := loadCompose(t).service(t, "poolbot")
	if len(bot.EnvFile) != 1 || bot.EnvFile[0] != ".env" {
		t.Error("poolbot must load the root .env as its service env_file")
	}
	environment := composeEnvironment(t, bot.Environment)
	for _, token := range []string{"DISCORD_TOKEN", "MUSIC_DISCORD_TOKEN"} {
		if _, ok := environment[token]; ok {
			t.Errorf("poolbot environment must not override %s from the root .env", token)
		}
	}
}

func TestDockerfileBuilderGoMatchesGoModToolchain(t *testing.T) {
	want := goModToolchain(t)
	builders := 0
	for _, stage := range parseDockerfile(t, "Dockerfile").stages {
		image, _, _ := strings.Cut(stage.base, "@")
		tag, ok := strings.CutPrefix(image, "golang:")
		if !ok {
			continue
		}
		builders++
		if version, _, _ := strings.Cut(tag, "-"); version != want {
			t.Errorf("Dockerfile builds with %s but go.mod selects Go %s", stage.base, want)
		}
	}
	if builders == 0 {
		t.Fatal("Dockerfile has no golang builder stage")
	}
}

func TestWorkflowActionsArePinnedToCommitSHA(t *testing.T) {
	workflows, err := filepath.Glob(repoPath(".github/workflows/*.y*ml"))
	if err != nil {
		t.Fatal(err)
	}
	references := 0
	for _, path := range workflows {
		var workflow struct {
			Jobs map[string]struct {
				Uses  string `yaml:"uses"`
				Steps []struct {
					Uses string `yaml:"uses"`
				} `yaml:"steps"`
			} `yaml:"jobs"`
		}
		name, _ := filepath.Rel(repoPath("."), path)
		decodeRepoYAML(t, name, &workflow)
		for jobName, job := range workflow.Jobs {
			uses := []string{job.Uses}
			for _, step := range job.Steps {
				uses = append(uses, step.Uses)
			}
			for _, reference := range uses {
				if reference == "" {
					continue
				}
				references++
				if !actionCommitPin.MatchString(reference) {
					t.Errorf("%s job %s uses %s, which is not pinned to a full commit SHA", name, jobName, reference)
				}
			}
		}
	}
	if references == 0 {
		t.Fatal("found no action references under .github/workflows")
	}
}

func TestVerifyWorkflowGatesDependencyDownloadOnLegacyMigrationChecks(t *testing.T) {
	var workflow struct {
		Jobs map[string]struct {
			If              string `yaml:"if"`
			ContinueOnError string `yaml:"continue-on-error"`
			Steps           []struct {
				Run             string `yaml:"run"`
				If              string `yaml:"if"`
				ContinueOnError string `yaml:"continue-on-error"`
				Env             struct {
					Python string `yaml:"PYTHON"`
				} `yaml:"env"`
			} `yaml:"steps"`
		} `yaml:"jobs"`
	}
	decodeRepoYAML(t, ".github/workflows/ci.yml", &workflow)
	job, ok := workflow.Jobs["verify"]
	if !ok {
		t.Fatal("CI workflow has no verify job")
	}
	isRequired := func(condition, continueOnError string) bool {
		return condition == "" && (continueOnError == "" || continueOnError == "false")
	}
	if !isRequired(job.If, job.ContinueOnError) {
		t.Fatal("CI verify job must not be conditional or allow failure")
	}

	commandArgs := func(command string) []string {
		if strings.ContainsAny(command, "\r\n") {
			return nil
		}
		return strings.FieldsFunc(command, func(r rune) bool { return r == ' ' || r == '\t' })
	}

	migrationGateSeen := false
	for _, step := range job.Steps {
		// Count standalone invocations, not mentions in an echo, comment, or script body.
		args := commandArgs(strings.Trim(step.Run, " \t\r\n"))
		if len(args) != 2 || args[0] != "make" {
			continue
		}
		switch args[1] {
		case "migrate-legacy-db-verify":
			if !isRequired(step.If, step.ContinueOnError) {
				continue
			}
			if !slices.Equal(commandArgs(step.Env.Python), []string{"uv", "run", "--no-project", "python"}) {
				t.Fatalf("CI verify job's make migrate-legacy-db-verify step must set env.PYTHON to uv run --no-project python, got %q", step.Env.Python)
			}
			migrationGateSeen = true
		case "deps":
			if !isRequired(step.If, step.ContinueOnError) {
				t.Fatal("CI verify job's make deps step must not be conditional or allow failure")
			}
			if !migrationGateSeen {
				t.Fatal("CI verify job must run a required make migrate-legacy-db-verify step before make deps")
			}
			return
		}
	}
	t.Fatal("CI verify job has no standalone make deps step")
}

func TestShippedImagesArePinnedByDigest(t *testing.T) {
	for _, path := range shippedDockerfiles {
		stages := parseDockerfile(t, path).stages
		internal := map[string]bool{}
		for _, stage := range stages {
			if stage.name != "" {
				internal[stage.name] = true
			}
		}
		images := []string{stages[len(stages)-1].base}
		for _, stage := range stages {
			images = append(images, stage.copyFrom...)
		}
		for _, image := range images {
			if internal[strings.ToLower(image)] || isStageIndex(image) {
				continue
			}
			if !imageDigestPin.MatchString(image) {
				t.Errorf("%s ships %s without a tag@sha256 digest pin", path, image)
			}
		}
	}
}

func TestRuntimeImagesRunAsNonRootUser(t *testing.T) {
	for _, path := range shippedDockerfiles {
		stages := parseDockerfile(t, path).stages
		if user := stages[len(stages)-1].user; !isNonRootUser(user) {
			t.Errorf("%s final stage runs as %q; it needs a USER that is neither root nor 0", path, user)
		}
	}
	for name, service := range loadCompose(t).Services {
		if service.User != "" && !isNonRootUser(service.User) {
			t.Errorf("compose service %s overrides its image user with %q", name, service.User)
		}
	}
}

func TestBotSynthURLTargetsSidecarServiceAndListeningPort(t *testing.T) {
	compose := loadCompose(t)
	raw := composeEnvironment(t, compose.service(t, "poolbot").Environment)["TTS_SYNTH_BASE_URL"].value
	synthURL, err := url.Parse(raw)
	if err != nil || synthURL.Hostname() == "" {
		t.Fatalf("poolbot TTS_SYNTH_BASE_URL %q is not an absolute URL", raw)
	}
	sidecar, ok := compose.Services[synthURL.Hostname()]
	if !ok {
		t.Fatalf("poolbot TTS_SYNTH_BASE_URL %q points at %q, which is not a service in docker-compose.yml", raw, synthURL.Hostname())
	}
	listening := composeEnvironment(t, sidecar.Environment)[sidecarPortEnv].value
	if listening == "" {
		stages := parseDockerfile(t, composeDockerfile(t, synthURL.Hostname(), sidecar.Build)).stages
		listening = stages[len(stages)-1].env[sidecarPortEnv]
	}
	if listening == "" {
		t.Fatalf("service %s sets %s neither in docker-compose.yml nor in its Dockerfile", synthURL.Hostname(), sidecarPortEnv)
	}
	port := synthURL.Port()
	if port == "" {
		port = map[string]string{"http": "80", "https": "443"}[synthURL.Scheme]
	}
	if port != listening {
		t.Errorf("poolbot TTS_SYNTH_BASE_URL %q uses port %q but %s listens on %s", raw, port, synthURL.Hostname(), listening)
	}
}

func TestDockerfileChecksumArgsAreSHA256Digests(t *testing.T) {
	checksums := 0
	for _, path := range shippedDockerfiles {
		for name, value := range parseDockerfile(t, path).args {
			if !strings.HasSuffix(name, "_SHA256") {
				continue
			}
			checksums++
			if !sha256Hex.MatchString(value) {
				t.Errorf("%s ARG %s=%q is not a lowercase hex SHA-256 digest", path, name, value)
			}
		}
	}
	if checksums == 0 {
		t.Fatal("found no *_SHA256 build args in the Dockerfiles")
	}
}

func TestLibdavePinsAgreeAcrossMakefileDockerfileAndInstaller(t *testing.T) {
	makefile := map[string]string{}
	for _, match := range makefileDefault.FindAllStringSubmatch(readRepoFile(t, "Makefile"), -1) {
		makefile[match[1]] = match[2]
	}
	dockerfile := parseDockerfile(t, "Dockerfile").args

	matches := installerDefault.FindAllStringSubmatch(readRepoFile(t, "scripts/install_libdave.sh"), -1)
	if len(matches) == 0 {
		t.Fatal("scripts/install_libdave.sh declares no LIBDAVE_/GODAVE_ pin defaults")
	}
	for _, match := range matches {
		name, defaultFor, pinned := match[1], match[2], match[3]
		if name != defaultFor {
			t.Errorf("scripts/install_libdave.sh defaults %s from ${%s}", name, defaultFor)
			continue
		}
		if makefile[name] != pinned || dockerfile[name] != pinned {
			t.Errorf("%s differs: install_libdave.sh=%q Makefile=%q Dockerfile=%q", name, pinned, makefile[name], dockerfile[name])
		}
	}
}

type composeFile struct {
	Services map[string]composeService `yaml:"services"`
}

type composeService struct {
	Build           any                 `yaml:"build"`
	EnvFile         []string            `yaml:"env_file"`
	Environment     any                 `yaml:"environment"`
	Healthcheck     *composeHealthcheck `yaml:"healthcheck"`
	User            string              `yaml:"user"`
	StopGracePeriod string              `yaml:"stop_grace_period"`
}

type composeHealthcheck struct {
	StartPeriod string `yaml:"start_period"`
}

func validateComposeHealthcheckStartPeriod(healthcheck *composeHealthcheck) error {
	if healthcheck == nil {
		return nil
	}
	if healthcheck.StartPeriod == "" {
		return fmt.Errorf("healthcheck start_period is required (minimum %s)", composeHealthcheckMinStartPeriod)
	}
	startPeriod, err := time.ParseDuration(healthcheck.StartPeriod)
	if err != nil {
		return fmt.Errorf("invalid healthcheck start_period: %w", err)
	}
	if startPeriod < composeHealthcheckMinStartPeriod {
		return fmt.Errorf("healthcheck start_period %s is below %s", startPeriod, composeHealthcheckMinStartPeriod)
	}
	return nil
}

func loadCompose(t *testing.T) composeFile {
	t.Helper()
	var compose composeFile
	decodeRepoYAML(t, "docker-compose.yml", &compose)
	return compose
}

func (c composeFile) service(t *testing.T, name string) composeService {
	t.Helper()
	service, ok := c.Services[name]
	if !ok {
		t.Fatalf("docker-compose.yml has no %s service", name)
	}
	return service
}

type composeEnvValue struct {
	value    string
	explicit bool // A bare list entry or null mapping value can inherit from the host.
}

func composeEnvironment(t *testing.T, environment any) map[string]composeEnvValue {
	t.Helper()
	values := map[string]composeEnvValue{}
	switch environment := environment.(type) {
	case nil:
	case []any:
		for _, entry := range environment {
			name, value, explicit := strings.Cut(fmt.Sprint(entry), "=")
			values[name] = composeEnvValue{value: value, explicit: explicit}
		}
	case map[string]any:
		for name, value := range environment {
			if value == nil {
				values[name] = composeEnvValue{}
			} else {
				values[name] = composeEnvValue{value: fmt.Sprint(value), explicit: true}
			}
		}
	default:
		t.Fatalf("unsupported compose environment shape %T", environment)
	}
	return values
}

func composeDockerfile(t *testing.T, service string, build any) string {
	t.Helper()
	switch build := build.(type) {
	case string:
		return filepath.Join(build, "Dockerfile")
	case map[string]any:
		buildContext, _ := build["context"].(string)
		dockerfile, _ := build["dockerfile"].(string)
		if dockerfile == "" {
			dockerfile = "Dockerfile"
		}
		return filepath.Join(buildContext, dockerfile)
	}
	t.Fatalf("compose service %s is not built from a Dockerfile in this repository", service)
	return ""
}

func isNonRootUser(user string) bool {
	name, _, _ := strings.Cut(user, ":")
	return name != "" && name != "root" && name != "0"
}

type dockerfileStage struct {
	base     string
	name     string
	user     string
	env      map[string]string
	copyFrom []string
}

type dockerfile struct {
	stages []dockerfileStage
	args   map[string]string
}

func parseDockerfile(t *testing.T, path string) dockerfile {
	t.Helper()
	parsed := dockerfile{args: map[string]string{}}
	for _, instruction := range dockerfileInstructions(readRepoFile(t, path)) {
		fields := strings.Fields(instruction)
		if strings.ToUpper(fields[0]) != "FROM" && strings.ToUpper(fields[0]) != "ARG" && len(parsed.stages) == 0 {
			t.Fatalf("%s: %q before the first FROM", path, instruction)
		}
		var current *dockerfileStage
		if len(parsed.stages) > 0 {
			current = &parsed.stages[len(parsed.stages)-1]
		}
		switch strings.ToUpper(fields[0]) {
		case "FROM":
			var operands []string
			for _, field := range fields[1:] {
				if !strings.HasPrefix(field, "--") {
					operands = append(operands, field)
				}
			}
			if len(operands) == 0 {
				t.Fatalf("%s: FROM without an image: %q", path, instruction)
			}
			stage := dockerfileStage{base: operands[0], env: map[string]string{}}
			if len(operands) == 3 && strings.EqualFold(operands[1], "AS") {
				stage.name = strings.ToLower(operands[2])
			}
			parsed.stages = append(parsed.stages, stage)
		case "COPY":
			for _, field := range fields[1:] {
				if source, ok := strings.CutPrefix(field, "--from="); ok {
					current.copyFrom = append(current.copyFrom, source)
				}
			}
		case "ARG":
			for _, field := range fields[1:] {
				if name, value, ok := strings.Cut(field, "="); ok {
					parsed.args[name] = value
				}
			}
		case "ENV":
			for _, field := range fields[1:] {
				if name, value, ok := strings.Cut(field, "="); ok {
					current.env[name] = strings.Trim(value, `"`)
				}
			}
		case "USER":
			if len(fields) > 1 {
				current.user = fields[1]
			}
		}
	}
	if len(parsed.stages) == 0 {
		t.Fatalf("%s has no FROM instruction", path)
	}
	return parsed
}

func dockerfileInstructions(content string) []string {
	var instructions []string
	var pending strings.Builder
	for _, line := range strings.Split(content, "\n") {
		trimmed := strings.TrimSpace(line)
		if trimmed == "" || strings.HasPrefix(trimmed, "#") {
			continue
		}
		body, continued := strings.CutSuffix(trimmed, `\`)
		pending.WriteString(body)
		pending.WriteString(" ")
		if !continued {
			instructions = append(instructions, strings.TrimSpace(pending.String()))
			pending.Reset()
		}
	}
	if pending.Len() > 0 {
		instructions = append(instructions, strings.TrimSpace(pending.String()))
	}
	return instructions
}

func isStageIndex(reference string) bool {
	return reference != "" && strings.Trim(reference, "0123456789") == ""
}

func goModToolchain(t *testing.T) string {
	t.Helper()
	var goDirective, toolchain string
	for _, line := range strings.Split(readRepoFile(t, "go.mod"), "\n") {
		fields := strings.Fields(line)
		if len(fields) < 2 {
			continue
		}
		switch fields[0] {
		case "go":
			goDirective = fields[1]
		case "toolchain":
			toolchain = strings.TrimPrefix(fields[1], "go")
		}
	}
	if toolchain != "" {
		return toolchain
	}
	if goDirective == "" {
		t.Fatal("go.mod has no go directive")
	}
	return goDirective
}

func decodeRepoYAML(t *testing.T, name string, out any) {
	t.Helper()
	if err := yaml.Unmarshal([]byte(readRepoFile(t, name)), out); err != nil {
		t.Fatalf("decode %s: %v", name, err)
	}
}

func readRepoFile(t *testing.T, name string) string {
	t.Helper()
	data, err := os.ReadFile(repoPath(name))
	if err != nil {
		t.Fatal(err)
	}
	return string(data)
}

func repoPath(name string) string {
	return filepath.Join("..", "..", filepath.FromSlash(name))
}
