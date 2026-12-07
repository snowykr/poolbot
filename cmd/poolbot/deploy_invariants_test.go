package main

import (
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"testing"
	"time"

	"go.yaml.in/yaml/v3"
)

const composeStopGraceMargin = 5 * time.Second

var (
	shippedDockerfiles = []string{"Dockerfile", "services/tts-server/Dockerfile"}
	actionCommitPin    = regexp.MustCompile(`^[^@\s]+@[0-9a-f]{40}$`)
	imageDigestPin     = regexp.MustCompile(`^[^@\s]+:[^@\s]+@sha256:[0-9a-f]{64}$`)
	sha256Hex          = regexp.MustCompile(`^[0-9a-f]{64}$`)
	makefileDefault    = regexp.MustCompile(`(?m)^(\w+) \?= (\S+)$`)
	installerDefault   = regexp.MustCompile(`(?m)^((?:LIBDAVE|GODAVE)_\w+)="\$\{(\w+):-([^}]*)\}"$`)
)

func TestComposeStopGracePeriodOutlastsShutdownWatchdog(t *testing.T) {
	var compose struct {
		Services map[string]struct {
			StopGracePeriod string `yaml:"stop_grace_period"`
		} `yaml:"services"`
	}
	decodeRepoYAML(t, "docker-compose.yml", &compose)

	bot, ok := compose.Services["poolbot"]
	if !ok {
		t.Fatal("docker-compose.yml has no poolbot service")
	}
	grace, err := time.ParseDuration(bot.StopGracePeriod)
	if err != nil {
		t.Fatalf("poolbot stop_grace_period %q: %v", bot.StopGracePeriod, err)
	}
	if minimum := shutdownTimeout + composeStopGraceMargin; grace < minimum {
		t.Fatalf("poolbot stop_grace_period %s is below %s: Docker would SIGKILL before the %s shutdown watchdog fires", grace, minimum, shutdownTimeout)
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

type dockerfileStage struct {
	base     string
	name     string
	copyFrom []string
}

type dockerfile struct {
	stages []dockerfileStage
	args   map[string]string
}

func parseDockerfile(t *testing.T, path string) dockerfile {
	t.Helper()
	parsed := dockerfile{args: map[string]string{}}
	continued := false
	for _, line := range strings.Split(readRepoFile(t, path), "\n") {
		trimmed := strings.TrimSpace(line)
		if trimmed == "" || strings.HasPrefix(trimmed, "#") {
			continue
		}
		insideInstruction := continued
		continued = strings.HasSuffix(trimmed, `\`)
		if insideInstruction {
			continue
		}
		fields := strings.Fields(trimmed)
		switch strings.ToUpper(fields[0]) {
		case "FROM":
			var operands []string
			for _, field := range fields[1:] {
				if !strings.HasPrefix(field, "--") {
					operands = append(operands, field)
				}
			}
			if len(operands) == 0 {
				t.Fatalf("%s: FROM without an image: %q", path, trimmed)
			}
			stage := dockerfileStage{base: operands[0]}
			if len(operands) == 3 && strings.EqualFold(operands[1], "AS") {
				stage.name = strings.ToLower(operands[2])
			}
			parsed.stages = append(parsed.stages, stage)
		case "COPY":
			for _, field := range fields[1:] {
				if source, ok := strings.CutPrefix(field, "--from="); ok {
					if len(parsed.stages) == 0 {
						t.Fatalf("%s: COPY before the first FROM: %q", path, trimmed)
					}
					current := &parsed.stages[len(parsed.stages)-1]
					current.copyFrom = append(current.copyFrom, source)
				}
			}
		case "ARG":
			for _, field := range fields[1:] {
				if name, value, ok := strings.Cut(field, "="); ok {
					parsed.args[name] = value
				}
			}
		}
	}
	if len(parsed.stages) == 0 {
		t.Fatalf("%s has no FROM instruction", path)
	}
	return parsed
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
