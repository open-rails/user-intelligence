// Package clickhouse implements User Intelligence's ClickHouse activity log,
// daily rollups, outcome scoring, multi-window popularity rankings, affinity
// recommender, GDPR erasure, and reconnect supervisor as a separate Go
// submodule so the root user-intelligence module stays zero-ClickHouse.
package clickhouse

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"errors"
	"fmt"
	"os"
	"strings"
	"time"

	ch "github.com/ClickHouse/clickhouse-go/v2"
	"github.com/ClickHouse/clickhouse-go/v2/lib/driver"
)

// DefaultDialTimeout bounds dialing ClickHouse so an outage never stalls startup.
const DefaultDialTimeout = 2 * time.Second

// Exec is the minimal ClickHouse DDL/write surface (database creation, etc.).
type Exec interface {
	Exec(ctx context.Context, query string, args ...any) error
}

// Conn is the minimal ClickHouse surface the activity log needs;
// clickhouse-go's driver.Conn satisfies it. Implementations must forward the
// context unchanged so clickhouse-go receives query options, including
// settings and external tables.
type Conn interface {
	Exec
	Query(ctx context.Context, query string, args ...any) (driver.Rows, error)
}

// Config configures a ClickHouse activity connection and migration target.
type Config struct {
	// Addr is the native protocol address (e.g. "localhost:9000" or ":9440" for TLS).
	Addr string `yaml:"addr" json:"addr"`
	// Database is the target ClickHouse database name.
	Database string `yaml:"database" json:"database"`
	// Username and Password authenticate against ClickHouse.
	Username string `yaml:"username" json:"username"`
	Password string `yaml:"password" json:"password"`
	// Cluster, when non-empty, runs DDL with ON CLUSTER and selects
	// ReplicatedMergeTree engines by default.
	Cluster string `yaml:"cluster" json:"cluster"`
	// TLS enables TLS (ClickHouse's secure native port, usually 9440).
	TLS bool `yaml:"tls" json:"tls"`
	// CAFile is an optional PEM file of CAs verifying the server certificate;
	// requires TLS: true.
	CAFile string `yaml:"ca_file" json:"ca_file"`
	// Replicated overrides engine selection. When nil, defaults to Cluster != "".
	// Set to false with empty Cluster for single-node non-replicated ClickHouse.
	Replicated *bool `yaml:"replicated,omitempty" json:"replicated,omitempty"`
	// LedgerApp overrides the migratekit/chmigrate Postgres ledger app name
	// (default DefaultLedgerApp = "user_intelligence_activity").
	LedgerApp string `yaml:"ledger_app,omitempty" json:"ledger_app,omitempty"`
}

// tlsConfig returns the connection's TLS configuration, or nil when TLS is off.
func (c Config) tlsConfig() (*tls.Config, error) {
	if !c.TLS {
		if strings.TrimSpace(c.CAFile) != "" {
			return nil, errors.New("clickhouse: Config.CAFile needs TLS")
		}
		return nil, nil
	}
	t := &tls.Config{MinVersion: tls.VersionTLS12}
	if caFile := strings.TrimSpace(c.CAFile); caFile != "" {
		pem, err := os.ReadFile(caFile)
		if err != nil {
			return nil, fmt.Errorf("clickhouse: Config.CAFile: %w", err)
		}
		t.RootCAs = x509.NewCertPool()
		if !t.RootCAs.AppendCertsFromPEM(pem) {
			return nil, fmt.Errorf("clickhouse: Config.CAFile %s holds no PEM certificate", caFile)
		}
	}
	return t, nil
}

// isReplicated reports whether DDL should use Replicated* MergeTree engines.
func (c Config) isReplicated() bool {
	if c.Replicated != nil {
		return *c.Replicated
	}
	return strings.TrimSpace(c.Cluster) != ""
}

// ledgerApp returns the migration ledger app name.
func (c Config) ledgerApp() string {
	if app := strings.TrimSpace(c.LedgerApp); app != "" {
		return app
	}
	return DefaultLedgerApp
}

// Open dials a native ClickHouse connection with LZ4 compression, optional
// TLS/CAFile verification, and a 2-second dial timeout.
func Open(cfg Config) (driver.Conn, error) {
	addr := strings.TrimSpace(cfg.Addr)
	if addr == "" {
		return nil, errors.New("clickhouse: Addr is required")
	}
	db := strings.TrimSpace(cfg.Database)
	if db == "" {
		db = "default"
	}
	tlsConfig, err := cfg.tlsConfig()
	if err != nil {
		return nil, err
	}
	conn, err := ch.Open(&ch.Options{
		Addr: []string{addr},
		TLS:  tlsConfig,
		Auth: ch.Auth{
			Database: db,
			Username: cfg.Username,
			Password: cfg.Password,
		},
		DialTimeout: DefaultDialTimeout,
		Compression: &ch.Compression{
			Method: ch.CompressionLZ4,
		},
	})
	if err != nil {
		return nil, fmt.Errorf("clickhouse: open %s: %w", addr, err)
	}
	return conn, nil
}
