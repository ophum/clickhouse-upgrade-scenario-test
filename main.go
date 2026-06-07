package main

import (
	"bufio"
	"context"
	"encoding/csv"
	"errors"
	"fmt"
	"io"
	"math/rand"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/ClickHouse/clickhouse-go/v2"
	"github.com/ClickHouse/clickhouse-go/v2/lib/proto"
	"golang.org/x/sync/errgroup"
)

const (
	defaultFixturePath  = "fixtures/events.tsv"
	defaultFixtureRows  = 10000
	defaultFixtureSeed  = 1
	defaultImage        = "clickhouse/clickhouse-server:25.3"
	defaultUpgradeImage = "clickhouse/clickhouse-server:26.3"
	insertRetryDelay    = 250 * time.Millisecond
	insertRetryMax      = 20
	netName             = "clickhouse-upgrade-scenario-test"
)

type service struct {
	name    string
	args    []string
	volumes []string
}

type latencyStats struct {
	mu    sync.Mutex
	count uint64
	total time.Duration
	min   time.Duration
	max   time.Duration
}

func (s *latencyStats) record(d time.Duration) {
	s.mu.Lock()
	defer s.mu.Unlock()

	if s.count == 0 || d < s.min {
		s.min = d
	}
	if d > s.max {
		s.max = d
	}
	s.count++
	s.total += d
}

func (s *latencyStats) print(label string) {
	s.mu.Lock()
	defer s.mu.Unlock()

	if s.count == 0 {
		fmt.Printf("%s: count=0\n", label)
		return
	}
	fmt.Printf("%s: count=%d min=%s max=%s avg=%s\n", label, s.count, s.min, s.max, s.total/time.Duration(s.count))
}

func main() {
	if len(os.Args) > 1 && os.Args[1] == "generate-fixtures" {
		must(generateFixtures(defaultFixturePath, defaultFixtureRows, defaultFixtureSeed))
		return
	}
	if len(os.Args) > 1 && os.Args[1] == "down" {
		must(down())
		return
	}
	must(up())
}

func up() error {
	wd, err := os.Getwd()
	if err != nil {
		return err
	}
	image := getenv("CLICKHOUSE_IMAGE", defaultImage)
	upgradeImage := getenv("CLICKHOUSE_UPGRADE_IMAGE", defaultUpgradeImage)

	_ = docker("network", "create", netName)
	keepers := keeperServices(wd, image)
	for _, svc := range keepers {
		if err := startService(svc); err != nil {
			return err
		}
	}
	if err := waitKeepers(keepers); err != nil {
		return err
	}

	for _, svc := range clickhouseServices(wd, image) {
		if err := startService(svc); err != nil {
			return err
		}
	}

	return setupAndRunScenarios(wd, image, upgradeImage)
}

func down() error {
	for _, name := range []string{"clickhouse-02", "clickhouse-01", "keeper-03", "keeper-02", "keeper-01"} {
		_ = docker("rm", "-f", name)
	}
	for _, name := range []string{"clickhouse-02-data", "clickhouse-01-data", "keeper-03-data", "keeper-02-data", "keeper-01-data"} {
		_ = docker("volume", "rm", "-f", name)
	}
	_ = docker("network", "rm", netName)
	return nil
}

func keeperServices(wd, image string) []service {
	return []service{
		keeper(wd, image, "keeper-01"),
		keeper(wd, image, "keeper-02"),
		keeper(wd, image, "keeper-03"),
	}
}

func clickhouseServices(wd, image string) []service {
	return []service{
		clickhouseService(wd, image, "clickhouse-01", "8123:8123", "9000:9000"),
		clickhouseService(wd, image, "clickhouse-02", "8124:8123", "9001:9000"),
	}
}

func keeper(wd, image, name string) service {
	data := name + "-data"
	return service{
		name:    name,
		volumes: []string{data},
		args: append(baseRun(name),
			"-v", bind(wd, "config/keeper/"+name+".xml", "/etc/clickhouse-keeper/keeper_config.xml"),
			"-v", data+":/var/lib/clickhouse-keeper",
			image,
			"clickhouse-keeper",
			"--config-file=/etc/clickhouse-keeper/keeper_config.xml",
		),
	}
}

func clickhouseService(wd, image, name, httpPort, nativePort string) service {
	data := name + "-data"
	return service{
		name:    name,
		volumes: []string{data},
		args: append(baseRun(name),
			"-p", httpPort,
			"-p", nativePort,
			"-v", bind(wd, "config/clickhouse/config.d/cluster.xml", "/etc/clickhouse-server/config.d/cluster.xml"),
			"-v", bind(wd, "config/clickhouse/config.d/logger.xml", "/etc/clickhouse-server/config.d/logger.xml"),
			"-v", bind(wd, "config/clickhouse/users.d/default.xml", "/etc/clickhouse-server/users.d/default.xml"),
			"-v", bind(wd, "config/clickhouse/"+name+"/macros.xml", "/etc/clickhouse-server/config.d/macros.xml"),
			"-v", data+":/var/lib/clickhouse",
			image,
		),
	}
}

func baseRun(name string) []string {
	return []string{"run", "-d", "--name", name, "--hostname", name, "--network", netName}
}

func bind(wd, src, dst string) string {
	return filepath.Join(wd, src) + ":" + dst + ":ro"
}

func docker(args ...string) error {
	cmd := exec.Command("docker", args...)
	cmd.Stdout = os.Stdout
	cmd.Stderr = os.Stderr
	return cmd.Run()
}

func dockerOutput(args ...string) ([]byte, error) {
	return exec.Command("docker", args...).CombinedOutput()
}

func startService(svc service) error {
	for _, v := range svc.volumes {
		_ = docker("volume", "create", v)
	}
	_ = docker("rm", "-f", svc.name)
	if err := docker(svc.args...); err != nil {
		return err
	}
	fmt.Println("started", svc.name)
	return nil
}

func startServiceWithoutForceRemove(svc service) error {
	for _, v := range svc.volumes {
		_ = docker("volume", "create", v)
	}
	if err := docker(svc.args...); err != nil {
		return err
	}
	fmt.Println("started", svc.name)
	return nil
}

func waitKeepers(keepers []service) error {
	fmt.Println("waiting for clickhouse-keeper")

	var lastErr error
	for range 60 {
		allReady := true
		for _, svc := range keepers {
			if err := checkKeeper(svc.name); err != nil {
				allReady = false
				lastErr = err
				break
			}
		}
		if allReady {
			fmt.Println("clickhouse-keeper is ready")
			return nil
		}
		time.Sleep(time.Second)
	}
	return fmt.Errorf("clickhouse-keeper is not ready: %w", lastErr)
}

func checkKeeper(name string) error {
	out, err := dockerOutput(
		"exec",
		name,
		"clickhouse-keeper-client",
		"--host",
		"127.0.0.1",
		"--port",
		"9181",
		"-q",
		"ls /",
	)
	if err != nil {
		return fmt.Errorf("%s keeper check failed: %w: %s", name, err, string(out))
	}
	return nil
}

func generateFixtures(path string, rows int, seed int64) error {
	if err := os.MkdirAll(filepath.Dir(path), 0755); err != nil {
		return err
	}

	f, err := os.Create(path)
	if err != nil {
		return err
	}
	defer f.Close()

	w := bufio.NewWriter(f)
	r := rand.New(rand.NewSource(seed))
	baseTime := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)

	for i := range rows {
		id := uint64(i + 1)
		createdAt := baseTime.Add(time.Duration(r.Intn(90*24*60*60)) * time.Second)
		message := fmt.Sprintf("fixture_event_%05d_group_%02d_score_%03d", id, r.Intn(20), r.Intn(1000))

		if _, err := fmt.Fprintf(w, "%d\t%s\t%s\n", id, createdAt.Format("2006-01-02 15:04:05"), message); err != nil {
			return err
		}
	}

	if err := w.Flush(); err != nil {
		return err
	}
	fmt.Printf("generated %s with %d rows\n", path, rows)
	return nil
}

func setupAndRunScenarios(wd, image, upgradeImage string) error {
	ctx := context.Background()
	conn, err := openClickHouse()
	if err != nil {
		return err
	}
	defer conn.Close()

	if err := waitClickHouse(ctx, conn); err != nil {
		return err
	}
	if err := createScenarioSchema(ctx, conn); err != nil {
		return err
	}
	if err := loadFixtures(ctx, conn, defaultFixturePath); err != nil {
		return err
	}
	return runScenarios(ctx, conn, wd, image, upgradeImage)
}

func openClickHouse() (clickhouse.Conn, error) {
	return openClickHouseWithAddrs([]string{"localhost:9000", "localhost:9001"}, clickhouse.ConnOpenInOrder)
}

func openClickHouseAt(addr string) (clickhouse.Conn, error) {
	return openClickHouseWithAddrs([]string{addr}, clickhouse.ConnOpenInOrder)
}

func openClickHouseWithAddrs(addrs []string, strategy clickhouse.ConnOpenStrategy) (clickhouse.Conn, error) {
	return clickhouse.Open(&clickhouse.Options{
		Addr:             addrs,
		Auth:             clickhouse.Auth{Database: "default", Username: "default"},
		DialStrategy:     loggingDialStrategy,
		ConnOpenStrategy: strategy,
	})
}

func loggingDialStrategy(ctx context.Context, connID int, opt *clickhouse.Options, dial clickhouse.Dial) (clickhouse.DialResult, error) {
	var lastErr error
	for i := range opt.Addr {
		var num int
		switch opt.ConnOpenStrategy {
		case clickhouse.ConnOpenInOrder:
			num = i
		case clickhouse.ConnOpenRoundRobin:
			num = (connID + i) % len(opt.Addr)
		case clickhouse.ConnOpenRandom:
			num = (rand.Int() + i) % len(opt.Addr)
		}

		addr := opt.Addr[num]
		result, err := dial(ctx, addr, opt)
		if err == nil {
			fmt.Printf("clickhouse dial success conn_id=%d addr=%s\n", connID, addr)
			return result, nil
		}
		lastErr = err
		fmt.Printf("clickhouse dial failed conn_id=%d addr=%s error=%v\n", connID, addr, err)
	}
	return clickhouse.DialResult{}, lastErr
}

func createScenarioSchema(ctx context.Context, conn clickhouse.Conn) error {
	queries := []string{
		"CREATE DATABASE IF NOT EXISTS upgrade_test ON CLUSTER replicated_cluster",
		`CREATE TABLE IF NOT EXISTS upgrade_test.events ON CLUSTER replicated_cluster
(
    id UInt64,
    created_at DateTime DEFAULT now(),
    message String
)
ENGINE = ReplicatedReplacingMergeTree('/clickhouse/tables/{shard}/upgrade_test/events', '{replica}')
ORDER BY id`,
	}
	for _, q := range queries {
		if err := conn.Exec(ctx, q); err != nil {
			return err
		}
	}
	fmt.Println("created upgrade_test.events")
	return nil
}

func loadFixtures(ctx context.Context, conn clickhouse.Conn, path string) error {
	f, err := os.Open(path)
	if err != nil {
		return err
	}
	defer f.Close()

	batch, err := conn.PrepareBatch(ctx, "INSERT INTO upgrade_test.events (id, created_at, message)")
	if err != nil {
		return err
	}

	r := csv.NewReader(f)
	r.Comma = '\t'
	r.FieldsPerRecord = 3

	var loaded uint64
	for {
		record, err := r.Read()
		if errors.Is(err, io.EOF) {
			break
		}
		if err != nil {
			return err
		}

		id, err := strconv.ParseUint(record[0], 10, 64)
		if err != nil {
			return fmt.Errorf("parse fixture id on row %d: %w", loaded+1, err)
		}
		createdAt, err := time.ParseInLocation("2006-01-02 15:04:05", record[1], time.UTC)
		if err != nil {
			return fmt.Errorf("parse fixture created_at on row %d: %w", loaded+1, err)
		}
		if err := batch.Append(id, createdAt, record[2]); err != nil {
			return err
		}
		loaded++
	}
	if loaded == 0 {
		return fmt.Errorf("%s has no rows", path)
	}

	if err := batch.Send(); err != nil {
		return err
	}
	fmt.Printf("loaded fixtures from %s: %d rows\n", path, loaded)
	return nil
}

func execInsertWithRetry(ctx context.Context, conn clickhouse.Conn, connectionLabel, query string, args ...any) (int, error) {
	for attempt := 1; ; attempt++ {
		err := conn.Exec(ctx, query, args...)
		if err == nil {
			return attempt, nil
		}
		if attempt >= insertRetryMax || !isRetryableInsertError(ctx, err) {
			return attempt, err
		}

		fmt.Printf("insert retry %d/%d connection=%s after error: %v\n", attempt, insertRetryMax-1, connectionLabel, err)

		timer := time.NewTimer(insertRetryDelay)
		select {
		case <-ctx.Done():
			timer.Stop()
			return attempt, ctx.Err()
		case <-timer.C:
		}
	}
}

func isRetryableInsertError(ctx context.Context, err error) bool {
	if ctx.Err() != nil {
		return false
	}

	var chErr *proto.Exception
	if errors.As(err, &chErr) {
		return chErr.Code == 394
	}
	if errors.Is(err, io.EOF) {
		return true
	}

	msg := strings.ToLower(err.Error())
	return strings.Contains(msg, "broken pipe") ||
		strings.Contains(msg, "connection refused") ||
		strings.Contains(msg, "connection reset") ||
		strings.Contains(msg, "use of closed network connection")
}

func runScenarios(ctx context.Context, conn clickhouse.Conn, wd, image, upgradeImage string) error {
	if err := scenarioInsertFor10SecondsAllSuccess(ctx, conn); err != nil {
		return err
	}
	if err := scenarioInsertWhileRollingRestart(ctx, conn, wd, image); err != nil {
		return err
	}
	if err := scenarioInsertWhileKeeperRollingRestart(ctx, conn, wd, image); err != nil {
		return err
	}
	if err := scenarioInsertWhileVersionUpgrade(ctx, conn, wd, upgradeImage); err != nil {
		return err
	}
	if err := scenarioInsertWhileKeeperVersionUpgrade(ctx, conn, wd, upgradeImage); err != nil {
		return err
	}
	return nil
}

func scenarioInsertFor10SecondsAllSuccess(ctx context.Context, conn clickhouse.Conn) error {
	fmt.Println("scenario start: 10 parallel inserts for 10 seconds, all success")

	launchCtx, cancelLaunch := context.WithTimeout(ctx, 10*time.Second)
	defer cancelLaunch()

	baseID := uint64(time.Now().UnixNano())
	var attempted uint64
	var retried uint64
	var succeeded uint64
	var stats latencyStats
	defer stats.print("insert latency")

	g, groupCtx := errgroup.WithContext(ctx)

	for workerID := range 10 {
		g.Go(func() error {
			for {
				select {
				case <-launchCtx.Done():
					return nil
				case <-groupCtx.Done():
					return nil
				default:
				}

				seq := atomic.AddUint64(&attempted, 1)
				id := baseID + seq
				start := time.Now()
				attempts, err := execInsertWithRetry(
					ctx,
					conn,
					"clickhouse-01->clickhouse-02",
					"INSERT INTO upgrade_test.events (id, message) VALUES (?, ?)",
					id,
					fmt.Sprintf("scenario_insert_for_10_seconds_all_success:worker=%d:seq=%d", workerID, seq),
				)
				stats.record(time.Since(start))
				if attempts > 1 {
					atomic.AddUint64(&retried, uint64(attempts-1))
				}
				if err != nil {
					return fmt.Errorf("worker %d insert failed at seq %d after %d attempts: %w", workerID, seq, attempts, err)
				}
				atomic.AddUint64(&succeeded, 1)
			}
		})
	}

	if err := g.Wait(); err != nil {
		return err
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	fmt.Printf("scenario success: %d inserts completed, %d retries\n", atomic.LoadUint64(&succeeded), atomic.LoadUint64(&retried))
	return nil
}

func scenarioInsertWhileRollingRestart(ctx context.Context, conn clickhouse.Conn, wd, image string) error {
	fmt.Println("scenario start: insert while recreating clickhouse-01 then clickhouse-02")

	insertCtx, stopInserts := context.WithCancel(ctx)
	defer stopInserts()

	baseID := uint64(time.Now().UnixNano())
	var attempted uint64
	var retried uint64
	var succeeded uint64
	var stats latencyStats
	defer stats.print("rolling restart insert latency")

	g, groupCtx := errgroup.WithContext(ctx)

	for workerID := range 10 {
		g.Go(func() error {
			for {
				select {
				case <-insertCtx.Done():
					return nil
				case <-groupCtx.Done():
					return nil
				default:
				}

				seq := atomic.AddUint64(&attempted, 1)
				id := baseID + seq
				start := time.Now()
				attempts, err := execInsertWithRetry(
					ctx,
					conn,
					"clickhouse-01->clickhouse-02",
					"INSERT INTO upgrade_test.events (id, message) VALUES (?, ?)",
					id,
					fmt.Sprintf("scenario_insert_while_rolling_restart:worker=%d:seq=%d", workerID, seq),
				)
				stats.record(time.Since(start))
				if attempts > 1 {
					atomic.AddUint64(&retried, uint64(attempts-1))
				}
				if err != nil {
					return fmt.Errorf("worker %d insert failed at seq %d after %d attempts: %w", workerID, seq, attempts, err)
				}
				atomic.AddUint64(&succeeded, 1)
			}
		})
	}

	g.Go(func() error {
		defer stopInserts()

		if err := recreateClickHouse(ctx, clickhouseService(wd, image, "clickhouse-01", "8123:8123", "9000:9000"), "localhost:9000", 5*time.Second); err != nil {
			return err
		}
		if err := recreateClickHouse(ctx, clickhouseService(wd, image, "clickhouse-02", "8124:8123", "9001:9000"), "localhost:9001", 5*time.Second); err != nil {
			return err
		}
		return nil
	})

	if err := g.Wait(); err != nil {
		return err
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	fmt.Printf("scenario success: %d inserts completed while recreating clickhouse containers, %d retries\n", atomic.LoadUint64(&succeeded), atomic.LoadUint64(&retried))
	return nil
}

func scenarioInsertWhileKeeperRollingRestart(ctx context.Context, conn clickhouse.Conn, wd, image string) error {
	fmt.Println("scenario start: insert while recreating keeper-01 then keeper-02 then keeper-03")

	insertCtx, stopInserts := context.WithCancel(ctx)
	defer stopInserts()

	baseID := uint64(time.Now().UnixNano())
	var attempted uint64
	var retried uint64
	var succeeded uint64
	var stats latencyStats
	defer stats.print("keeper rolling restart insert latency")

	g, groupCtx := errgroup.WithContext(ctx)

	for workerID := range 10 {
		g.Go(func() error {
			for {
				select {
				case <-insertCtx.Done():
					return nil
				case <-groupCtx.Done():
					return nil
				default:
				}

				seq := atomic.AddUint64(&attempted, 1)
				id := baseID + seq
				start := time.Now()
				attempts, err := execInsertWithRetry(
					ctx,
					conn,
					"clickhouse-01->clickhouse-02",
					"INSERT INTO upgrade_test.events (id, message) VALUES (?, ?)",
					id,
					fmt.Sprintf("scenario_insert_while_keeper_rolling_restart:worker=%d:seq=%d", workerID, seq),
				)
				stats.record(time.Since(start))
				if attempts > 1 {
					atomic.AddUint64(&retried, uint64(attempts-1))
				}
				if err != nil {
					return fmt.Errorf("worker %d insert failed at seq %d after %d attempts: %w", workerID, seq, attempts, err)
				}
				atomic.AddUint64(&succeeded, 1)
			}
		})
	}

	g.Go(func() error {
		defer stopInserts()

		for _, svc := range keeperServices(wd, image) {
			if err := recreateKeeper(ctx, svc, 5*time.Second); err != nil {
				return err
			}
		}
		return nil
	})

	if err := g.Wait(); err != nil {
		return err
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	fmt.Printf("scenario success: %d inserts completed while recreating keeper containers, %d retries\n", atomic.LoadUint64(&succeeded), atomic.LoadUint64(&retried))
	return nil
}

func scenarioInsertWhileVersionUpgrade(ctx context.Context, conn clickhouse.Conn, wd, upgradeImage string) error {
	fmt.Println("scenario start: insert while upgrading clickhouse-01 then clickhouse-02 to", upgradeImage)

	insertCtx, stopInserts := context.WithCancel(ctx)
	defer stopInserts()

	baseID := uint64(time.Now().UnixNano())
	var attempted uint64
	var retried uint64
	var succeeded uint64
	var stats latencyStats
	defer stats.print("version upgrade insert latency")

	g, groupCtx := errgroup.WithContext(ctx)

	for workerID := range 10 {
		g.Go(func() error {
			for {
				select {
				case <-insertCtx.Done():
					return nil
				case <-groupCtx.Done():
					return nil
				default:
				}

				seq := atomic.AddUint64(&attempted, 1)
				id := baseID + seq
				start := time.Now()
				attempts, err := execInsertWithRetry(
					ctx,
					conn,
					"clickhouse-01->clickhouse-02",
					"INSERT INTO upgrade_test.events (id, message) VALUES (?, ?)",
					id,
					fmt.Sprintf("scenario_insert_while_version_upgrade:worker=%d:seq=%d", workerID, seq),
				)
				stats.record(time.Since(start))
				if attempts > 1 {
					atomic.AddUint64(&retried, uint64(attempts-1))
				}
				if err != nil {
					return fmt.Errorf("worker %d insert failed at seq %d after %d attempts: %w", workerID, seq, attempts, err)
				}
				atomic.AddUint64(&succeeded, 1)
			}
		})
	}

	g.Go(func() error {
		defer stopInserts()

		if err := recreateClickHouse(ctx, clickhouseService(wd, upgradeImage, "clickhouse-01", "8123:8123", "9000:9000"), "localhost:9000", 5*time.Second); err != nil {
			return err
		}
		if err := recreateClickHouse(ctx, clickhouseService(wd, upgradeImage, "clickhouse-02", "8124:8123", "9001:9000"), "localhost:9001", 5*time.Second); err != nil {
			return err
		}
		return nil
	})

	if err := g.Wait(); err != nil {
		return err
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	fmt.Printf("scenario success: %d inserts completed while upgrading clickhouse containers to %s, %d retries\n", atomic.LoadUint64(&succeeded), upgradeImage, atomic.LoadUint64(&retried))
	return nil
}

func scenarioInsertWhileKeeperVersionUpgrade(ctx context.Context, conn clickhouse.Conn, wd, upgradeImage string) error {
	fmt.Println("scenario start: insert while upgrading keeper-01 then keeper-02 then keeper-03 to", upgradeImage)

	insertCtx, stopInserts := context.WithCancel(ctx)
	defer stopInserts()

	baseID := uint64(time.Now().UnixNano())
	var attempted uint64
	var retried uint64
	var succeeded uint64
	var stats latencyStats
	defer stats.print("keeper version upgrade insert latency")

	g, groupCtx := errgroup.WithContext(ctx)

	for workerID := range 10 {
		g.Go(func() error {
			for {
				select {
				case <-insertCtx.Done():
					return nil
				case <-groupCtx.Done():
					return nil
				default:
				}

				seq := atomic.AddUint64(&attempted, 1)
				id := baseID + seq
				start := time.Now()
				attempts, err := execInsertWithRetry(
					ctx,
					conn,
					"clickhouse-01->clickhouse-02",
					"INSERT INTO upgrade_test.events (id, message) VALUES (?, ?)",
					id,
					fmt.Sprintf("scenario_insert_while_keeper_version_upgrade:worker=%d:seq=%d", workerID, seq),
				)
				stats.record(time.Since(start))
				if attempts > 1 {
					atomic.AddUint64(&retried, uint64(attempts-1))
				}
				if err != nil {
					return fmt.Errorf("worker %d insert failed at seq %d after %d attempts: %w", workerID, seq, attempts, err)
				}
				atomic.AddUint64(&succeeded, 1)
			}
		})
	}

	g.Go(func() error {
		defer stopInserts()

		for _, svc := range keeperServices(wd, upgradeImage) {
			if err := recreateKeeper(ctx, svc, 5*time.Second); err != nil {
				return err
			}
		}
		return nil
	})

	if err := g.Wait(); err != nil {
		return err
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	fmt.Printf("scenario success: %d inserts completed while upgrading keeper containers to %s, %d retries\n", atomic.LoadUint64(&succeeded), upgradeImage, atomic.LoadUint64(&retried))
	return nil
}

func recreateClickHouse(ctx context.Context, svc service, addr string, startDelay time.Duration) error {
	if err := recreateService(ctx, svc, startDelay); err != nil {
		return err
	}

	conn, err := openClickHouseAt(addr)
	if err != nil {
		return err
	}
	defer conn.Close()

	if err := waitClickHouse(ctx, conn); err != nil {
		return fmt.Errorf("%s did not become ready: %w", svc.name, err)
	}
	fmt.Println("ready", svc.name)
	return nil
}

func recreateKeeper(ctx context.Context, svc service, startDelay time.Duration) error {
	if err := recreateService(ctx, svc, startDelay); err != nil {
		return err
	}
	if err := waitKeeper(ctx, svc); err != nil {
		return fmt.Errorf("%s did not become ready: %w", svc.name, err)
	}
	fmt.Println("ready", svc.name)
	return nil
}

func recreateService(ctx context.Context, svc service, startDelay time.Duration) error {
	fmt.Println("gracefully stopping", svc.name)
	_ = docker("stop", "--timeout", "60", svc.name)

	fmt.Println("removing", svc.name)
	_ = docker("rm", svc.name)

	if startDelay > 0 {
		fmt.Printf("waiting %s before starting %s\n", startDelay, svc.name)
		timer := time.NewTimer(startDelay)
		select {
		case <-ctx.Done():
			timer.Stop()
			return ctx.Err()
		case <-timer.C:
		}
	}

	fmt.Println("recreating", svc.name)
	return startServiceWithoutForceRemove(svc)
}

func waitKeeper(ctx context.Context, svc service) error {
	var lastErr error
	for range 60 {
		if err := checkKeeper(svc.name); err == nil {
			return nil
		} else {
			lastErr = err
		}

		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(time.Second):
		}
	}
	return fmt.Errorf("clickhouse-keeper is not ready: %w", lastErr)
}

func waitClickHouse(ctx context.Context, conn clickhouse.Conn) error {
	var lastErr error
	for range 60 {
		if err := conn.Ping(ctx); err == nil {
			return nil
		} else {
			lastErr = err
		}
		time.Sleep(time.Second)
	}
	return fmt.Errorf("clickhouse is not ready: %w", lastErr)
}

func getenv(key, fallback string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return fallback
}

func must(err error) {
	if err == nil {
		return
	}
	if errors.Is(err, exec.ErrNotFound) {
		fmt.Fprintln(os.Stderr, "docker command not found")
	} else {
		fmt.Fprintln(os.Stderr, err)
	}
	os.Exit(1)
}
