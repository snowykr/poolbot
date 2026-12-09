package database

import (
	"context"
	"crypto/rand"
	"database/sql"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/url"
	"os"
	"os/exec"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgconn"
	_ "github.com/jackc/pgx/v5/stdlib"
)

const (
	postgresTestImage        = "postgres:16-alpine"
	postgresTestUser         = "poolbot"
	postgresTestTemplateName = "poolbot_migrated_template"
	postgresStartTimeout     = 2 * time.Minute
	postgresCleanupTimeout   = 15 * time.Second
	postgresOwnerWaitTimeout = postgresCleanupTimeout + 2*time.Second
	postgresOwnerArg         = "--poolbot-postgres-test-owner"
	postgresMigrateArg       = "--poolbot-postgres-test-migrate"
	conditionWaitTimeout     = 10 * time.Second
)

var testServer postgresTestServer

func TestMain(m *testing.M) {
	if len(os.Args) > 1 && os.Args[1] == postgresOwnerArg {
		if len(os.Args) < 5 {
			fmt.Fprintln(os.Stderr, "PostgreSQL test owner requires a Docker executable, container name, and launch arguments")
			os.Exit(1)
		}
		// Use a separate descriptor so a vanished status reader produces EPIPE,
		// not a fatal SIGPIPE on stdout or stderr.
		const statusFD = 3
		syscall.CloseOnExec(statusFD)
		status := os.NewFile(statusFD, "postgres launch status")
		if err := ownPostgresContainer(os.Args[2], os.Args[3], os.Args[4:], os.Stdin, status); err != nil {
			fmt.Fprintln(os.Stderr, err)
			os.Exit(1)
		}
		os.Exit(0)
	}
	if len(os.Args) == 2 && os.Args[1] == postgresMigrateArg {
		dsn, err := io.ReadAll(os.Stdin)
		if err == nil {
			err = migratePostgresTemplate(string(dsn))
		}
		if err != nil {
			fmt.Fprintln(os.Stderr, err)
			os.Exit(1)
		}
		os.Exit(0)
	}

	code := m.Run()
	if err := testServer.stop(); err != nil {
		fmt.Fprintln(os.Stderr, err)
		if code == 0 {
			code = 1
		}
	}
	os.Exit(code)
}

type postgresTestServer struct {
	once       sync.Once
	skipReason string
	startErr   error

	containerName string
	baseURL       url.URL
	admin         *sql.DB
	owner         *postgresContainerOwner
	databases     atomic.Int64

	templateOnce sync.Once
	templateErr  error
}

func (s *postgresTestServer) require(t *testing.T) {
	t.Helper()

	if testing.Short() {
		t.Skip("skipping Docker-backed PostgreSQL test in short mode")
	}
	s.once.Do(func() {
		s.skipReason, s.startErr = s.start()
	})
	if s.skipReason != "" {
		t.Skip(s.skipReason)
	}
	if s.startErr != nil {
		t.Fatalf("PostgreSQL test server failed to start: %v", s.startErr)
	}
}

func (s *postgresTestServer) start() (string, error) {
	docker, err := exec.LookPath("docker")
	if err != nil {
		return fmt.Sprintf("skipping Docker-backed PostgreSQL test: docker not found: %v", err), nil
	}
	probeCtx, cancelProbe := context.WithTimeout(context.Background(), 10*time.Second)
	probe := exec.CommandContext(probeCtx, docker, "info")
	probe.WaitDelay = time.Second
	output, err := probe.CombinedOutput()
	probeErr := probeCtx.Err()
	cancelProbe()
	if probeErr != nil {
		return "", fmt.Errorf("docker info did not finish: %w", probeErr)
	}
	if err != nil {
		return fmt.Sprintf("skipping Docker-backed PostgreSQL test: docker unavailable: %v\n%s", err, strings.TrimSpace(string(output))), nil
	}

	var passwordBytes [16]byte
	if _, err := rand.Read(passwordBytes[:]); err != nil {
		return "", fmt.Errorf("failed to generate test database password: %w", err)
	}
	password := hex.EncodeToString(passwordBytes[:])
	s.containerName = fmt.Sprintf("poolbot-db-test-%d-%s", os.Getpid(), strings.ToLower(rand.Text()))
	ctx, cancel := context.WithTimeout(context.Background(), postgresStartTimeout)
	defer cancel()
	owner, err := startPostgresContainerOwner(docker, s.containerName, password,
		"run", "-d", "--rm",
		"--name", s.containerName,
		"-e", "POSTGRES_USER="+postgresTestUser,
		"-e", "POSTGRES_PASSWORD",
		"-e", "POSTGRES_DB=postgres",
		"-p", "127.0.0.1::5432",
		"--tmpfs", "/var/lib/postgresql/data",
		"--health-cmd", "pg_isready -q -h 127.0.0.1 -U "+postgresTestUser+" -d postgres",
		"--health-interval", "1s",
		"--health-start-period", "2m",
		postgresTestImage,
		"-c", "fsync=off",
		"-c", "synchronous_commit=off",
		"-c", "full_page_writes=off",
		"-c", "max_connections=500",
	)
	if err != nil {
		return "", err
	}
	s.owner = owner
	ready := false
	defer func() {
		if !ready {
			_ = owner.input.Close()
		}
	}()
	if err := owner.awaitLaunch(ctx); err != nil {
		return "", err
	}
	if err := waitForHealthyContainer(ctx, docker, s.containerName); err != nil {
		return "", err
	}

	portCommand := exec.CommandContext(ctx, docker, "port", s.containerName, "5432/tcp")
	portCommand.WaitDelay = time.Second
	port, err := portCommand.Output()
	if err != nil {
		return "", fmt.Errorf("docker port failed: %w", err)
	}
	hostPort, _, _ := strings.Cut(strings.TrimSpace(string(port)), "\n")
	if hostPort == "" {
		return "", errors.New("docker did not report a mapped PostgreSQL port")
	}
	s.baseURL = url.URL{
		Scheme:   "postgres",
		User:     url.UserPassword(postgresTestUser, password),
		Host:     hostPort,
		Path:     "/postgres",
		RawQuery: "sslmode=disable",
	}

	s.admin, err = sql.Open("pgx", s.baseURL.String())
	if err != nil {
		return "", err
	}
	if err := s.admin.PingContext(ctx); err != nil {
		return "", fmt.Errorf("failed to reach PostgreSQL test server at %s: %w", hostPort, err)
	}
	ready = true
	return "", nil
}

type postgresContainerOwner struct {
	name    string
	input   io.WriteCloser
	launch  chan error
	done    chan struct{}
	waitErr error
}

func startPostgresContainerOwner(docker, name, password string, launchArgs ...string) (*postgresContainerOwner, error) {
	executable, err := os.Executable()
	if err != nil {
		return nil, fmt.Errorf("failed to locate test owner executable: %w", err)
	}
	statusReader, statusWriter, err := os.Pipe()
	if err != nil {
		return nil, fmt.Errorf("failed to open test owner status pipe: %w", err)
	}
	defer func() { _ = statusWriter.Close() }()

	args := append([]string{postgresOwnerArg, docker, name}, launchArgs...)
	cmd := exec.Command(executable, args...)
	cmd.Env = append(os.Environ(), "POSTGRES_PASSWORD="+password)
	cmd.SysProcAttr = &syscall.SysProcAttr{Setpgid: true}
	cmd.ExtraFiles = []*os.File{statusWriter}
	var diagnostics strings.Builder
	cmd.Stderr = &diagnostics
	cmd.WaitDelay = postgresOwnerWaitTimeout
	input, err := cmd.StdinPipe()
	if err != nil {
		_ = statusReader.Close()
		return nil, fmt.Errorf("failed to open test owner lifetime pipe: %w", err)
	}
	if err := cmd.Start(); err != nil {
		_ = input.Close()
		_ = statusReader.Close()
		return nil, fmt.Errorf("failed to start test owner: %w", err)
	}

	owner := &postgresContainerOwner{name: name, input: input, launch: make(chan error, 1), done: make(chan struct{})}
	go func() {
		defer func() { _ = statusReader.Close() }()
		var failure string
		if err := json.NewDecoder(statusReader).Decode(&failure); err != nil {
			owner.launch <- fmt.Errorf("failed to read Docker launch status for %s: %w", name, err)
		} else if failure != "" {
			owner.launch <- errors.New(failure)
		} else {
			owner.launch <- nil
		}
	}()
	go func() {
		if err := cmd.Wait(); err != nil {
			owner.waitErr = fmt.Errorf("PostgreSQL test owner for %s failed: %w\n%s", name, err, diagnostics.String())
		}
		close(owner.done)
	}()
	return owner, nil
}

func (o *postgresContainerOwner) awaitLaunch(ctx context.Context) error {
	select {
	case err := <-o.launch:
		return err
	case <-ctx.Done():
		return fmt.Errorf("timed out waiting for Docker launch status for %s; owner will clean up after launch exits: %w", o.name, ctx.Err())
	}
}

func (o *postgresContainerOwner) stop() error {
	_ = o.input.Close()
	timer := time.NewTimer(postgresOwnerWaitTimeout)
	defer timer.Stop()
	select {
	case <-o.done:
		return o.waitErr
	case <-timer.C:
		return fmt.Errorf("timed out waiting for PostgreSQL test owner to remove %s; owner is still responsible for cleanup", o.name)
	}
}

func ownPostgresContainer(docker, name string, launchArgs []string, input io.Reader, status io.WriteCloser) error {
	// Do not cancel Docker run when the test process times out or dies. The
	// daemon could still create the container after a canceled CLI returns.
	output, launchErr := exec.Command(docker, launchArgs...).CombinedOutput()
	var failure string
	if launchErr != nil {
		failure = fmt.Sprintf("docker run for %s failed: %v\n%s", name, launchErr, output)
	}
	statusErr := json.NewEncoder(status).Encode(failure)
	_ = status.Close()
	if launchErr == nil && statusErr == nil {
		// The parent keeps this pipe open until TestMain finishes. Parent exit
		// also closes it; EOF cannot cause removal before Docker run returns.
		_, _ = io.Copy(io.Discard, input)
	}

	ctx, cancel := context.WithTimeout(context.Background(), postgresCleanupTimeout)
	defer cancel()
	remove := exec.CommandContext(ctx, docker, "rm", "-f", name)
	remove.WaitDelay = time.Second
	output, err := remove.CombinedOutput()
	if ctx.Err() != nil {
		return fmt.Errorf("docker rm for %s exceeded cleanup deadline: %w\n%s", name, ctx.Err(), output)
	}
	if err != nil && !strings.Contains(string(output), "No such container") {
		return fmt.Errorf("docker rm for %s failed: %w\n%s", name, err, output)
	}
	// A CLI transport failure can still leave an in-flight daemon create;
	// removal by name after the CLI exits is best effort in that case.
	return nil
}

func waitForHealthyContainer(ctx context.Context, docker, name string) error {
	ticker := time.NewTicker(250 * time.Millisecond)
	defer ticker.Stop()
	for {
		inspect := exec.CommandContext(ctx, docker, "inspect", "-f", "{{.State.Health.Status}}", name)
		inspect.WaitDelay = time.Second
		output, err := inspect.CombinedOutput()
		if ctx.Err() != nil {
			return fmt.Errorf("PostgreSQL test container %s did not become healthy: %w", name, ctx.Err())
		}
		if err != nil {
			return fmt.Errorf("docker inspect for %s failed: %w\n%s", name, err, output)
		}
		switch strings.TrimSpace(string(output)) {
		case "healthy":
			return nil
		case "starting":
		default:
			return fmt.Errorf("unexpected health status for PostgreSQL test container %s: %s", name, output)
		}
		select {
		case <-ctx.Done():
			return fmt.Errorf("PostgreSQL test container %s did not become healthy: %w", name, ctx.Err())
		case <-ticker.C:
		}
	}
}

func (s *postgresTestServer) createMigratedTemplate(ctx context.Context) error {
	if _, err := s.admin.ExecContext(ctx, "CREATE DATABASE "+postgresTestTemplateName); err != nil {
		return fmt.Errorf("failed to create template database: %w", err)
	}
	if err := runPostgresTemplateMigration(ctx, s.dsnFor(postgresTestTemplateName)); err != nil {
		return err
	}
	if _, err := s.admin.ExecContext(ctx, "ALTER DATABASE "+postgresTestTemplateName+" WITH ALLOW_CONNECTIONS false"); err != nil {
		return fmt.Errorf("failed to seal template database: %w", err)
	}
	return nil
}

func runPostgresTemplateMigration(ctx context.Context, dsn string) error {
	executable, err := os.Executable()
	if err != nil {
		return fmt.Errorf("failed to locate template migrator executable: %w", err)
	}
	// Production Migrate manages its own context and lifts statement timeouts.
	// Run it in a subprocess so this fixture deadline kills its client and closes
	// its sockets. A timed-out template is never cloned; the container owner
	// removes it with the server, including any unfinished backend work.
	migrate := exec.CommandContext(ctx, executable, postgresMigrateArg)
	migrate.Stdin = strings.NewReader(dsn)
	migrate.WaitDelay = time.Second
	output, err := migrate.CombinedOutput()
	if ctx.Err() != nil {
		return fmt.Errorf("template bootstrap interrupted: %w\n%s", ctx.Err(), output)
	}
	if err != nil {
		return fmt.Errorf("failed to prepare template database: %w\n%s", err, output)
	}
	return nil
}

func migratePostgresTemplate(dsn string) error {
	template, err := New(dsn)
	if err != nil {
		return fmt.Errorf("failed to open template database: %w", err)
	}
	migrateErr := template.Migrate()
	return errors.Join(migrateErr, template.Close())
}

func (s *postgresTestServer) stop() error {
	if s.admin != nil {
		_ = s.admin.Close()
	}
	if s.owner == nil {
		return nil
	}
	return s.owner.stop()
}

func (s *postgresTestServer) dsnFor(database string) string {
	dsn := s.baseURL
	dsn.Path = "/" + database
	return dsn.String()
}

func (s *postgresTestServer) createDatabase(t *testing.T, template string) testDatabase {
	t.Helper()
	s.require(t)

	if template == postgresTestTemplateName {
		s.templateOnce.Do(func() {
			ctx, cancel := context.WithTimeout(context.Background(), postgresStartTimeout)
			defer cancel()
			s.templateErr = s.createMigratedTemplate(ctx)
		})
		if s.templateErr != nil {
			t.Fatal(s.templateErr)
		}
	}

	name := fmt.Sprintf("poolbot_test_%d_%d", os.Getpid(), s.databases.Add(1))
	statement := "CREATE DATABASE " + name
	if template != "" {
		statement += " TEMPLATE " + template
	}
	// Even a canceled CREATE can have reached the server. Leave a cleanup in place.
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), postgresCleanupTimeout)
		defer cancel()
		if _, err := s.admin.ExecContext(ctx, "DROP DATABASE IF EXISTS "+name+" WITH (FORCE)"); err != nil {
			t.Errorf("failed to drop test database %s: %v", name, err)
		}
	})
	ctx, cancel := context.WithTimeout(t.Context(), postgresStartTimeout)
	defer cancel()
	if _, err := s.admin.ExecContext(ctx, statement); err != nil {
		t.Fatalf("failed to create test database %s: %v", name, err)
	}
	return testDatabase{dsn: s.dsnFor(name)}
}

type testDatabase struct {
	dsn string
}

func newEmptyTestDatabase(t *testing.T) testDatabase {
	t.Helper()
	return testServer.createDatabase(t, "")
}

func newMigratedTestDatabase(t *testing.T) testDatabase {
	t.Helper()
	return testServer.createDatabase(t, postgresTestTemplateName)
}

func newTestDatabase(t *testing.T) *Database {
	t.Helper()
	return newMigratedTestDatabase(t).connect(t)
}

func (d testDatabase) connect(t *testing.T, runtimeParams ...string) *Database {
	t.Helper()

	dsn := d.dsn
	for _, param := range runtimeParams {
		dsn += "&" + param
	}
	db, err := New(dsn)
	if err != nil {
		t.Fatalf("failed to open test database: %v", err)
	}
	t.Cleanup(func() { _ = db.Close() })
	return db
}

func (d testDatabase) open(t *testing.T) *sql.DB {
	t.Helper()

	db, err := sql.Open("pgx", d.dsn)
	if err != nil {
		t.Fatalf("failed to open PostgreSQL test database: %v", err)
	}
	t.Cleanup(func() { _ = db.Close() })
	return db
}

func mustConn(ctx context.Context, t *testing.T, db *sql.DB) *sql.Conn {
	t.Helper()

	conn, err := db.Conn(ctx)
	if err != nil {
		t.Fatalf("failed to pin PostgreSQL connection: %v", err)
	}
	t.Cleanup(func() { _ = conn.Close() })
	return conn
}

type queryRower interface {
	QueryRowContext(ctx context.Context, query string, args ...any) *sql.Row
}

func backendPID(ctx context.Context, t *testing.T, q queryRower) int {
	t.Helper()

	var pid int
	if err := q.QueryRowContext(ctx, `SELECT pg_backend_pid()`).Scan(&pid); err != nil {
		t.Fatalf("failed to query pg_backend_pid: %v", err)
	}
	return pid
}

func awaitDatabaseCondition(ctx context.Context, t *testing.T, observer *sql.DB, finished <-chan error, description, query string, args ...any) {
	t.Helper()

	ctx, cancel := context.WithTimeout(ctx, conditionWaitTimeout)
	defer cancel()
	ticker := time.NewTicker(5 * time.Millisecond)
	defer ticker.Stop()
	for {
		var satisfied bool
		if err := observer.QueryRowContext(ctx, query, args...).Scan(&satisfied); err != nil {
			t.Fatalf("failed to evaluate wait condition %q: %v", description, err)
		}
		if satisfied {
			return
		}
		select {
		case err := <-finished:
			t.Fatalf("operation returned before %s: %v", description, err)
		case <-ctx.Done():
			t.Fatalf("timed out waiting for %s", description)
		case <-ticker.C:
		}
	}
}

func isPostgresError(err error, code string) bool {
	var pgErr *pgconn.PgError
	return errors.As(err, &pgErr) && pgErr.Code == code
}
