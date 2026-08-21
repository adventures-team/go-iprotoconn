// Package config implements the two-layer configuration scheme. The
// Source interface is a structural subset of onlineconf-go's Module and
// Subtree — this package imports neither — and the ForXXX mappers
// implement each consumer package's configuration interface by reading
// kebab-case parameters relative to the Source root ("/request-timeout",
// "/masters", …), falling back to the Default constants.
//
// Values are read at the point of use, so most changes apply without
// reconnection; the topology provider additionally watches server-list
// changes when the Source is Subscribable.
//
// Topology lives under /shards/<n>/masters and /shards/<n>/replicas
// (or the single-shard shorthand /masters and /replicas). Each value is
// a server list — a comma-separated scalar or a JSON/YAML array — and
// forms priority group 1; lower-priority groups sit at numbered child
// paths (/masters/2, /masters/3, …). An address containing '/' is a
// Unix socket path.
package config

import (
	"log/slog"
	"time"

	"github.com/adventures-team/go-iprotoconn/breaker"
	"github.com/adventures-team/go-iprotoconn/cluster"
	"github.com/adventures-team/go-iprotoconn/conn"
	"github.com/adventures-team/go-iprotoconn/dispatch"
	"github.com/adventures-team/go-iprotoconn/ilog"
	"github.com/adventures-team/go-iprotoconn/server"
)

// Source is the read surface, satisfied structurally by
// *onlineconf.Module and *onlineconf.Subtree. Every parameter is read
// at the point of use — on-the-fly configuration.
type Source interface {
	GetString(path, dflt string) string
	GetStringIfExists(path string) (string, bool)
	GetInt(path string, dflt int) int
	GetBool(path string, dflt bool) bool
	GetDuration(path string, dflt time.Duration) time.Duration
	GetFloat(path string, dflt float64) float64
	GetStrings(path string, dflt []string) []string
}

// Subscribable is the optional change-notification capability,
// detected by type assertion; its absence disables hot reconnect with
// a startup warning.
type Subscribable interface {
	SubscribeChan(path string, ch chan<- struct{}) error
	UnsubscribeChan(path string, ch chan<- struct{})
	SubscribeChanSubtree(path string, ch chan<- struct{}) error
	UnsubscribeChanSubtree(path string, ch chan<- struct{})
}

// Default parameter values (single source of truth; used when a
// parameter is absent from the Source).
const (
	DefaultMaxPacketSize          = 1 << 20
	DefaultHeaderReadTimeout      = 5 * time.Second
	DefaultPayloadReadTimeout     = 5 * time.Second
	DefaultIdleTimeout            = 150 * time.Second
	DefaultPingInterval           = 60 * time.Second
	DefaultPingRateLimit          = 1
	DefaultWriteQueueSize         = 50
	DefaultWriteBufferSize        = 4096
	DefaultWriteTimeout           = 5 * time.Second
	DefaultMaxInFlight            = 1000
	DefaultConnectTimeout         = 200 * time.Millisecond
	DefaultConnectionWaitTimeout  = time.Second
	DefaultShutdownTimeout        = 5 * time.Second
	DefaultNetworkShutdownEnabled = false
	DefaultCancelsEnabled         = true

	DefaultMaxConnections          = 1024
	DefaultRateLimit               = 10000
	DefaultRateLimitBurst          = 10000
	DefaultResponseWriteTimeout    = 5 * time.Second
	DefaultHandlerSaturationPolicy = "pause"
	DefaultStrictUnmarshal         = false

	DefaultServerFreezeDuration = 15 * time.Second
	DefaultMasterFallback       = true

	DefaultMaxTries               = 3
	DefaultRequestTimeout         = 500 * time.Millisecond
	DefaultAttemptTimeout         = 0
	DefaultEarlyTimeout           = 50 * time.Millisecond
	DefaultHedgeFanout            = 2
	DefaultRetryFlags             = "safe"
	DefaultSoftRetryMinDelay      = 100 * time.Millisecond
	DefaultSoftRetryMaxDelay      = 900 * time.Millisecond
	DefaultRetryBudgetRatio       = 0.5
	DefaultRetryBudgetWindow      = 10 * time.Second
	DefaultRetryBudgetScope       = "shard"
	DefaultRetryBackoffBase       = 10 * time.Millisecond
	DefaultRetryBackoffMultiplier = 5.0
	DefaultRetryBackoffCap        = 500 * time.Millisecond
	DefaultMaxBulkSize            = 100
	DefaultNeverSentReplay        = true

	DefaultBreakerErrorThreshold = 0.5
	DefaultBreakerWindow         = 20
	DefaultBreakerOpenDuration   = 30 * time.Second
	DefaultBreakerProbes         = 3

	DefaultRedialInterval          = 10 * time.Millisecond
	DefaultRedialBackoffMultiplier = 2.0
	DefaultMaxRedialInterval       = 5 * time.Second
	DefaultRedialTimeout           = time.Hour
	DefaultRedialForever           = false
	DefaultPreDial                 = true
	DefaultEagerDial               = false
	DefaultFailOnCutoff            = false

	DefaultLogLevel              = "warning"
	DefaultLogThrottleInterval   = time.Minute
	DefaultDebugPayloadMaxLength = 256
	DefaultDerivedMetricRefresh  = 5 * time.Second
)

// ForConn maps a Source onto conn.Config.
func ForConn(src Source) conn.Config { return connConfig{src} }

type connConfig struct{ src Source }

func (c connConfig) GetMaxPacketSize() int {
	return c.src.GetInt("/max-packet-size", DefaultMaxPacketSize)
}
func (c connConfig) GetHeaderReadTimeout() time.Duration {
	return c.src.GetDuration("/header-read-timeout", DefaultHeaderReadTimeout)
}
func (c connConfig) GetPayloadReadTimeout() time.Duration {
	return c.src.GetDuration("/payload-read-timeout", DefaultPayloadReadTimeout)
}
func (c connConfig) GetIdleTimeout() time.Duration {
	return c.src.GetDuration("/idle-timeout", DefaultIdleTimeout)
}
func (c connConfig) GetPingInterval() time.Duration {
	return c.src.GetDuration("/ping-interval", DefaultPingInterval)
}
func (c connConfig) GetPingRateLimit() int {
	return c.src.GetInt("/ping-rate-limit", DefaultPingRateLimit)
}
func (c connConfig) GetWriteQueueSize() int {
	return c.src.GetInt("/write-queue-size", DefaultWriteQueueSize)
}
func (c connConfig) GetWriteBufferSize() int {
	return c.src.GetInt("/write-buffer-size", DefaultWriteBufferSize)
}
func (c connConfig) GetWriteTimeout() time.Duration {
	return c.src.GetDuration("/write-timeout", DefaultWriteTimeout)
}
func (c connConfig) GetMaxInFlight() int {
	return c.src.GetInt("/max-in-flight", DefaultMaxInFlight)
}
func (c connConfig) GetShutdownTimeout() time.Duration {
	return c.src.GetDuration("/shutdown-timeout", DefaultShutdownTimeout)
}
func (c connConfig) GetNetworkShutdownEnabled() bool {
	return c.src.GetBool("/network-shutdown-enabled", DefaultNetworkShutdownEnabled)
}

// GetCancelsEnabled reports /cancels-enabled: whether abandoning a request
// emits a Cancel (0xFF02) control packet to the peer. Disable for legacy
// peers that treat unknown control types as a protocol error and close the
// connection; request tracking (tombstones for late responses) is unaffected.
func (c connConfig) GetCancelsEnabled() bool {
	return c.src.GetBool("/cancels-enabled", DefaultCancelsEnabled)
}
func (c connConfig) GetConnectTimeout() time.Duration {
	return c.src.GetDuration("/connect-timeout", DefaultConnectTimeout)
}

// ForServer maps a Source onto server.Config.
func ForServer(src Source) server.Config { return serverConfig{src} }

type serverConfig struct{ src Source }

func (c serverConfig) GetListenAddr() string { return c.src.GetString("/listen", "") }
func (c serverConfig) GetMaxConnections() int {
	return c.src.GetInt("/max-connections", DefaultMaxConnections)
}
func (c serverConfig) GetRateLimit() int { return c.src.GetInt("/rate-limit", DefaultRateLimit) }
func (c serverConfig) GetRateLimitBurst() int {
	return c.src.GetInt("/rate-limit-burst", DefaultRateLimitBurst)
}
func (c serverConfig) GetResponseWriteTimeout() time.Duration {
	return c.src.GetDuration("/response-write-timeout", DefaultResponseWriteTimeout)
}
func (c serverConfig) GetHandlerSaturationPolicy() string {
	return c.src.GetString("/handler-saturation-policy", DefaultHandlerSaturationPolicy)
}
func (c serverConfig) GetStrictUnmarshal() bool {
	return c.src.GetBool("/strict-unmarshal", DefaultStrictUnmarshal)
}

// ForCluster maps a Source onto cluster.Config.
func ForCluster(src Source) cluster.Config { return clusterConfig{src} }

type clusterConfig struct{ src Source }

func (c clusterConfig) GetServerFreezeDuration() time.Duration {
	return c.src.GetDuration("/server-freeze-duration", DefaultServerFreezeDuration)
}
func (c clusterConfig) GetMasterFallback() bool {
	return c.src.GetBool("/master-fallback", DefaultMasterFallback)
}
func (c clusterConfig) GetConnectionWaitTimeout() time.Duration {
	return c.src.GetDuration("/connection-wait-timeout", DefaultConnectionWaitTimeout)
}
func (c clusterConfig) GetFailOnCutoff() bool {
	return c.src.GetBool("/fail-on-cutoff", DefaultFailOnCutoff)
}
func (c clusterConfig) GetRedialInterval() time.Duration {
	return c.src.GetDuration("/redial-interval", DefaultRedialInterval)
}
func (c clusterConfig) GetRedialBackoffMultiplier() float64 {
	return c.src.GetFloat("/redial-backoff-multiplier", DefaultRedialBackoffMultiplier)
}
func (c clusterConfig) GetMaxRedialInterval() time.Duration {
	return c.src.GetDuration("/max-redial-interval", DefaultMaxRedialInterval)
}
func (c clusterConfig) GetRedialTimeout() time.Duration {
	return c.src.GetDuration("/redial-timeout", DefaultRedialTimeout)
}
func (c clusterConfig) GetRedialForever() bool {
	return c.src.GetBool("/redial-forever", DefaultRedialForever)
}
func (c clusterConfig) GetPreDial() bool { return c.src.GetBool("/pre-dial", DefaultPreDial) }

// GetEagerDial reports /eager-dial: maintain a connection to every
// server referenced by the live topology, dialing in the background
// from apply time and redialing without a deadline after drops.
// Push-only clients (Handle without any call) need it; default-off
// keeps first dials on demand.
func (c clusterConfig) GetEagerDial() bool {
	return c.src.GetBool("/eager-dial", DefaultEagerDial)
}

// ForDispatch maps a Source onto dispatch.Config.
func ForDispatch(src Source) dispatch.Config { return dispatchConfig{src} }

type dispatchConfig struct{ src Source }

func (c dispatchConfig) GetMaxTries() int { return c.src.GetInt("/max-tries", DefaultMaxTries) }
func (c dispatchConfig) GetRequestTimeout() time.Duration {
	return c.src.GetDuration("/request-timeout", DefaultRequestTimeout)
}
func (c dispatchConfig) GetAttemptTimeout() time.Duration {
	return c.src.GetDuration("/attempt-timeout", DefaultAttemptTimeout)
}
func (c dispatchConfig) GetEarlyTimeout() time.Duration {
	return c.src.GetDuration("/early-timeout", DefaultEarlyTimeout)
}
func (c dispatchConfig) GetHedgeFanout() int {
	return c.src.GetInt("/hedge-fanout", DefaultHedgeFanout)
}
func (c dispatchConfig) GetRetryFlags() []string {
	return c.src.GetStrings("/retry-flags", []string{DefaultRetryFlags})
}
func (c dispatchConfig) GetSoftRetryDelayMin() time.Duration {
	return c.src.GetDuration("/soft-retry-delay-min", DefaultSoftRetryMinDelay)
}
func (c dispatchConfig) GetSoftRetryDelayMax() time.Duration {
	return c.src.GetDuration("/soft-retry-delay-max", DefaultSoftRetryMaxDelay)
}
func (c dispatchConfig) GetRetryBudgetRatio() float64 {
	return c.src.GetFloat("/retry-budget-ratio", DefaultRetryBudgetRatio)
}
func (c dispatchConfig) GetRetryBudgetWindow() time.Duration {
	return c.src.GetDuration("/retry-budget-window", DefaultRetryBudgetWindow)
}
func (c dispatchConfig) GetRetryBudgetScope() string {
	return c.src.GetString("/retry-budget-scope", DefaultRetryBudgetScope)
}
func (c dispatchConfig) GetRetryBackoffBase() time.Duration {
	return c.src.GetDuration("/retry-backoff-base", DefaultRetryBackoffBase)
}
func (c dispatchConfig) GetRetryBackoffMultiplier() float64 {
	return c.src.GetFloat("/retry-backoff-multiplier", DefaultRetryBackoffMultiplier)
}
func (c dispatchConfig) GetRetryBackoffCap() time.Duration {
	return c.src.GetDuration("/retry-backoff-cap", DefaultRetryBackoffCap)
}
func (c dispatchConfig) GetNeverSentReplay() bool {
	return c.src.GetBool("/never-sent-replay", DefaultNeverSentReplay)
}

func (c dispatchConfig) GetMaxBulkSize() int {
	return c.src.GetInt("/max-bulk-size", DefaultMaxBulkSize)
}

// ForBreaker maps a Source onto breaker.Config.
func ForBreaker(src Source) breaker.Config { return breakerConfig{src} }

type breakerConfig struct{ src Source }

func (c breakerConfig) GetBreakerErrorThreshold() float64 {
	return c.src.GetFloat("/breaker-error-threshold", DefaultBreakerErrorThreshold)
}
func (c breakerConfig) GetBreakerWindow() int {
	return c.src.GetInt("/breaker-window", DefaultBreakerWindow)
}
func (c breakerConfig) GetBreakerOpenDuration() time.Duration {
	return c.src.GetDuration("/breaker-open-duration", DefaultBreakerOpenDuration)
}
func (c breakerConfig) GetBreakerProbes() int {
	return c.src.GetInt("/breaker-probes", DefaultBreakerProbes)
}

// ForLog maps a Source onto ilog.Config.
func ForLog(src Source) ilog.Config { return logConfig{src} }

type logConfig struct{ src Source }

func (c logConfig) GetLogLevel() slog.Level {
	switch c.src.GetString("/log-level", DefaultLogLevel) {
	case "error":
		return slog.LevelError
	case "debug":
		return slog.LevelDebug
	default:
		return slog.LevelWarn
	}
}
func (c logConfig) GetLogThrottleInterval() time.Duration {
	return c.src.GetDuration("/log-throttle-interval", DefaultLogThrottleInterval)
}
func (c logConfig) GetDebugPayloadMaxLength() int {
	return c.src.GetInt("/debug-payload-max-length", DefaultDebugPayloadMaxLength)
}

// StrictUnmarshal returns the live /strict-unmarshal getter.
func StrictUnmarshal(src Source) func() bool {
	return func() bool { return src.GetBool("/strict-unmarshal", DefaultStrictUnmarshal) }
}
