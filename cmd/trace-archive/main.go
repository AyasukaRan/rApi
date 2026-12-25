// Command trace-archive runs separately from the gateway and from trace
// ingestion. Only the staging/maintenance modes open the log database.
package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"io"
	"log"
	"net"
	"net/http"
	"os"
	"os/signal"
	"path/filepath"
	"strings"
	"syscall"
	"time"

	"github.com/QuantumNous/new-api/common"
	"github.com/QuantumNous/new-api/pkg/tracearchive"
	"github.com/glebarez/sqlite"
	"gorm.io/driver/mysql"
	"gorm.io/driver/postgres"
	"gorm.io/gorm"
	"gorm.io/gorm/logger"
)

func openLogDB() (*gorm.DB, error) {
	data, err := os.ReadFile(os.Getenv("TRACE_LOG_DSN_FILE"))
	if err != nil {
		return nil, errors.New("archive log database configuration unavailable")
	}
	dsn := strings.TrimSpace(string(data))
	var driver gorm.Dialector
	switch {
	case strings.HasPrefix(dsn, "postgres://") || strings.HasPrefix(dsn, "postgresql://"):
		driver = postgres.New(postgres.Config{DSN: dsn, PreferSimpleProtocol: true})
	case strings.HasPrefix(dsn, "sqlite://"):
		name := strings.TrimPrefix(dsn, "sqlite://")
		if !filepath.IsAbs(name) {
			return nil, errors.New("absolute sqlite path required")
		}
		if _, err := os.Stat(name); err != nil {
			return nil, err
		}
		driver = sqlite.Open(name)
	case strings.Contains(dsn, "@tcp(") || strings.Contains(dsn, "@unix("):
		driver = mysql.Open(dsn)
	default:
		return nil, errors.New("unsupported archive log database")
	}
	db, err := gorm.Open(driver, &gorm.Config{Logger: logger.Discard})
	if err != nil {
		return nil, errors.New("cannot open archive log database")
	}
	pool, err := db.DB()
	if err != nil {
		return nil, err
	}
	pool.SetMaxOpenConns(2)
	pool.SetMaxIdleConns(1)
	// This process only connects to the log store, including for row locks.
	dialect := common.DatabaseType(db.Dialector.Name())
	common.SetDatabaseTypes(dialect, dialect)
	return db, nil
}

func serve(ctx context.Context, j job, cachePacks int) error {
	if !filepath.IsAbs(j.socket) {
		return errors.New("absolute local socket required")
	}
	info, err := os.Stat(filepath.Dir(j.socket))
	if err != nil || info.Mode().Perm()&0077 != 0 {
		return errors.New("private socket directory required")
	}
	if old, err := os.Lstat(j.socket); err == nil {
		if old.Mode()&os.ModeSocket == 0 {
			return errors.New("archive listener path is occupied")
		}
		conn, err := net.DialTimeout("unix", j.socket, time.Second)
		if err == nil {
			conn.Close()
			return errors.New("archive reader already running")
		}
		if !errors.Is(err, syscall.ECONNREFUSED) {
			return err
		}
		if err = os.Remove(j.socket); err != nil {
			return err
		}
	}
	l, err := net.Listen("unix", j.socket)
	if err != nil {
		return err
	}
	defer l.Close()
	if err = os.Chmod(j.socket, 0600); err != nil {
		return err
	}
	r := &reader{store: j.s, catalog: catalog{root: j.dir}, packs: make([]readPack, cachePacks)}
	defer r.close()
	srv := &http.Server{Handler: tracearchive.Handler(r.read), ReadTimeout: 8 * time.Second, WriteTimeout: 45 * time.Second,
		IdleTimeout: 20 * time.Second, MaxHeaderBytes: 8192, ErrorLog: log.New(io.Discard, "", 0)}
	complete := make(chan struct{})
	stop := context.AfterFunc(ctx, func() {
		defer close(complete)
		shutdown, cancel := context.WithTimeout(context.Background(), 50*time.Second)
		defer cancel()
		_ = srv.Shutdown(shutdown)
	})
	defer stop()
	log.Print("private archive reader ready")
	err = srv.Serve(l)
	if errors.Is(err, http.ErrServerClosed) {
		<-complete
		return nil
	}
	return err
}

func run(ctx context.Context) error {
	mode := flag.String("mode", "serve", "serve, initialize, stage, audit, verify, retire, worker, receipts or conversations")
	follow := flag.Bool("follow", false, "follow new trace legs from a private conversation index")
	applyLinks := flag.Bool("apply-links", false, "publish verified tool continuations to the conversation list")
	linkState := flag.String("link-state", "", "absolute private directory for conversation proofs and checkpoints")
	cachePacks := flag.Int("read-packs", 0, "isolated bulk reader only: cache up to this many verified compressed packs in memory (64 MiB each)")
	allowRetire := flag.Bool("retire-verified", false, "retire verified bytes after full S3 and private reader checks")
	root := flag.String("index-dir", "/var/lib/rapi-trace-archive/index", "local cache of committed S3 indexes")
	socket := flag.String("socket", tracearchive.Socket, "private Unix listener")
	hourly := flag.Bool("hourly", false, "use closed UTC hours and archive headers with body fields")
	partitions := flag.Bool("partitions", false, "maintain an explicitly provisioned PostgreSQL trace partition set")
	kind := flag.String("kind", chunks, "chunks, legs (daily) or details (hourly)")
	start := flag.Int64("from", 0, "first closed UTC day, Unix seconds")
	end := flag.Int64("until", 0, "exclusive UTC day, Unix seconds")
	mib := flag.Int64("mib", 12, "maximum average packed MiB/s")
	flag.Parse()
	if !filepath.IsAbs(*root) || *mib < 1 || *mib > 128 || *cachePacks < 0 || *cachePacks > 96 || (*cachePacks > 0 && *mode != "serve") {
		return errors.New("invalid archive settings")
	}
	if *mode == "conversations" {
		// This mode has no S3 write capability. Historical chunks are read
		// through the same verified archive reader as the dashboard.
		return runToolIndex(ctx, *linkState, *start, *end, *follow, *applyLinks, *mib<<20)
	}
	if *follow || *applyLinks || *linkState != "" {
		return errors.New("conversation options require conversations mode")
	}
	s, err := newStore()
	if err != nil {
		return err
	}
	j := job{s: s, dir: *root, socket: *socket, rate: *mib << 20, hourly: *hourly}
	step := int64(tracearchive.Day)
	if j.hourly {
		step = tracearchive.Hour
	}
	switch *mode {
	case "serve":
		return serve(ctx, j, *cachePacks)
	case "initialize":
		return s.initialize(ctx)
	case "stage", "verify", "audit":
	case "retire", "worker", "receipts":
		if !*allowRetire {
			return errors.New("verified retirement must be explicitly enabled")
		}
	default:
		return errors.New("unknown archive operation")
	}
	if *mode != "worker" && *mode != "receipts" && (*start <= 0 || *start%step != 0 || *end <= *start || !j.closed(*end-step, time.Now()) || (*kind != chunks && *kind != j.sources()[1])) {
		return errors.New("invalid closed days or archive kind")
	}
	if *mode != "verify" {
		j.db, err = openLogDB()
		if err != nil {
			return err
		}
		pool, _ := j.db.DB()
		defer pool.Close()
	}
	if *mode == "receipts" {
		return j.receiptWorker(ctx)
	}
	if *mode == "worker" {
		if j.hourly {
			if *partitions {
				if !common.UsingLogDatabase(common.DatabaseTypePostgreSQL) {
					return errors.New("partitioning is not provisioned")
				}
				maintCtx, stop := context.WithCancel(ctx)
				done := make(chan struct{})
				go func() {
					defer close(done)
					j.maintainPartitions(maintCtx)
				}()
				defer func() { stop(); <-done }()
			}
			return j.hourlyWorker(ctx, *start)
		}
		return j.worker(ctx, *start)
	}
	for day := *start; day < *end; day += step {
		if err := ctx.Err(); err != nil {
			return err
		}
		started := time.Now()
		log.Printf("start mode=%s kind=%s day=%s", *mode, *kind, time.Unix(day, 0).UTC().Format(time.RFC3339))
		if *mode == "audit" || *mode == "retire" {
			cat := catalog{root: j.dir}
			a, err := j.audit(ctx, &cat, day)
			if err != nil {
				cat.close()
				return err
			}
			if err = j.checkReader(ctx, day, a); err != nil {
				cat.close()
				return err
			}
			log.Printf("audited bucket=%d chunks=%d legs=%d objects=%d raw=%d packed=%d elapsed=%s", day, a.Chunks, a.Legs, a.Packs, a.Raw, a.Packed, time.Since(started).Round(time.Millisecond))
			if *mode == "retire" {
				err = j.retire(ctx, &cat, a, *kind)
				if err != nil {
					cat.close()
					return err
				}
				log.Printf("retired bucket=%d kind=%s elapsed=%s", day, *kind, time.Since(started).Round(time.Millisecond))
			}
			cat.close()
			continue
		}
		if *mode == "verify" {
			cat := catalog{root: j.dir}
			if err := s.syncIndexes(ctx, j.dir, day); err != nil {
				return err
			}
			if err := cat.refresh(day); err != nil {
				cat.close()
				return err
			}
			err := cat.verifyObjects(ctx, s)
			cat.close()
			if err != nil {
				return err
			}
			log.Printf("verified bucket=%d elapsed=%s", day, time.Since(started).Round(time.Millisecond))
			continue
		}
		st, err := j.stage(ctx, day, *kind)
		if err != nil {
			return fmt.Errorf("stage day %d after %d records: %w", day, st.Scanned, err)
		}
		log.Printf("staged bucket=%d kind=%s rows=%d added=%d objects=%d raw=%d packed=%d elapsed=%s", day, *kind, st.Scanned, st.Added, st.Objects, st.Raw, st.Packed, time.Since(started).Round(time.Millisecond))
	}
	return nil
}

func main() {
	ctx, cancel := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer cancel()
	if err := run(ctx); err != nil {
		// Do not include DSNs, request bodies or provider error documents.
		log.Printf("archive stopped: %T", err)
		os.Exit(1)
	}
}
