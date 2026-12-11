package snuffle

import (
	"os"
	"strconv"
	"strings"
	"time"
)

type Config struct {
	CHAddr               string
	CHUser               string
	CHPassword           string
	AllowUnauthenticated bool
	CHDatabase           string
	SchemaLayout         string
	SeriesTable          string
	SamplesTable         string
	LabelIndexTable      string
	AttributeTable       string
	MetricNamesTable     string
	// AttributeTableHasMetricName allows filtered label discovery to read the
	// attribute table. The legacy metric_attributes2 table has no metric_name.
	AttributeTableHasMetricName bool
	LabelPostingsTable          string
	ActivityTable               string
	MetricsTable                string
	MetricsInputTable           string
	LogSchemaLayout             string
	LogsTable                   string
	LogStreamsTable             string
	LogStreamLabelsTable        string
	LogAttributesTable          string
	LogStreamStatsTable         string
	HistogramsTable             string
	ExemplarsTable              string
	HTTPHost                    string
	HTTPPort                    string
	TLSEnabled                  bool
	TLSCertFile                 string
	TLSKeyFile                  string
	CHTimeout                   time.Duration
	CHCompression               string
	QueryTimeout                time.Duration
	LookbackDelta               time.Duration
	MaxSamples                  int
	MaxSeries                   int
	IDChunkSize                 int
	AggregateThreads            int
	RangePushdown               bool
	RangeQueryThreads           int
	RangePushdownMaxExpansion   int
	RangeCacheMaxBytes          int
	RangeCacheOffset            time.Duration
	RangeCacheTTL               time.Duration
	RemoteWriteInterval         time.Duration
	SampleAttributes            bool
	TeamID                      uint64
	DefaultTeamID               uint64
	TeamHeader                  string
	TeamQueryParam              string
	QueryTagsHeader             string
	Pprof                       bool
	PostHogCompactHistograms    bool
	// PostHogHistogramPushdown sums delta histogram windows in ClickHouse.
	PostHogHistogramPushdown bool
	SelfScrapeEnabled        bool
	SelfScrapeInterval       time.Duration
	SelfScrapeTeamID         uint64
	SelfScrapeJob            string
	SelfScrapeInstance       string
	LogRetention             time.Duration
	LogQueryMaxRows          int
	// LogQueryNoTopKSetting omits query_plan_max_limit_for_top_k_optimization
	// from raw log queries, for ClickHouse servers that do not know it.
	LogQueryNoTopKSetting bool
	MetricsRetention      time.Duration
}

func ConfigFromEnv() Config {
	httpPort := getenv("SIDECAR_PORT", "9091")
	tlsCertFile := os.Getenv("SNUFFLE_TLS_CERT_FILE")
	tlsKeyFile := os.Getenv("SNUFFLE_TLS_KEY_FILE")
	defaultTeamID := envUint64("SNUFFLE_DEFAULT_TEAM_ID", 0)
	schemaLayout := storageSchemaLayout(getenv("CH_SCHEMA_LAYOUT", getenv("SNUFFLE_SCHEMA_LAYOUT", string(schemaLayoutCurrent))))
	logSchemaLayoutDefault := string(logSchemaLayoutSnuffle)
	if schemaLayout == schemaLayoutPostHog {
		logSchemaLayoutDefault = string(logSchemaLayoutPostHog)
	}
	logSchemaLayout := storageLogSchemaLayout(getenv("CH_LOG_SCHEMA_LAYOUT", getenv("SNUFFLE_LOG_SCHEMA_LAYOUT", logSchemaLayoutDefault)))
	sampleAttributesDefault := schemaLayout == schemaLayoutPostHog
	seriesTableDefault := "metrics_series"
	samplesTableDefault := "metrics_samples"
	labelIndexTableDefault := "metrics_label_index"
	histogramsTableDefault := "metrics_histograms"
	exemplarsTableDefault := "metrics_exemplars"
	metadataTableDefault := "metrics_metadata"
	attributeTableDefault := "metric_attributes"
	metricNamesTableDefault := ""
	metricsInputTableDefault := ""
	logsTableDefault := "logs"
	logStreamsTableDefault := "log_streams"
	logStreamLabelsTableDefault := "log_stream_labels"
	logAttributesTableDefault := ""
	logStreamStatsTableDefault := "log_stream_stats"
	aggregateThreadsDefault := 1
	if schemaLayout == schemaLayoutPostHog {
		seriesTableDefault = "metrics4_series"
		samplesTableDefault = "metrics4_samples"
		labelIndexTableDefault = ""
		attributeTableDefault = "metrics4_attributes"
		metricNamesTableDefault = "metrics4_names"
		metricsInputTableDefault = "metrics4_input"
		histogramsTableDefault = ""
		exemplarsTableDefault = ""
		metadataTableDefault = ""
	}
	if logSchemaLayout == logSchemaLayoutPostHog {
		logsTableDefault = "logs34"
		logStreamsTableDefault = ""
		logStreamLabelsTableDefault = ""
		logAttributesTableDefault = "log_attributes3"
		logStreamStatsTableDefault = ""
	}
	metricNamesTable, metricNamesTableSet := os.LookupEnv("CH_METRIC_NAMES_TABLE")
	if !metricNamesTableSet {
		metricNamesTable = metricNamesTableDefault
	}
	return Config{
		CHAddr:                      getenv("CH_ADDR", "localhost:9000"),
		CHUser:                      getenv("CH_USER", "default"),
		CHPassword:                  os.Getenv("CH_PASSWORD"),
		AllowUnauthenticated:        envBool("SNUFFLE_ALLOW_UNAUTHENTICATED", false),
		CHDatabase:                  getenv("CH_DATABASE", "default"),
		SchemaLayout:                string(schemaLayout),
		SeriesTable:                 getenv("CH_SERIES_TABLE", getenv("CH_TAGS_TABLE", seriesTableDefault)),
		SamplesTable:                getenv("CH_SAMPLES_TABLE", getenv("CH_DATA_TABLE", samplesTableDefault)),
		LabelIndexTable:             getenv("CH_LABEL_INDEX_TABLE", labelIndexTableDefault),
		AttributeTable:              getenv("CH_ATTRIBUTE_TABLE", attributeTableDefault),
		MetricNamesTable:            metricNamesTable,
		AttributeTableHasMetricName: envBool("CH_ATTRIBUTE_TABLE_HAS_METRIC_NAME", schemaLayout == schemaLayoutPostHog),
		LabelPostingsTable:          getenv("CH_LABEL_POSTINGS_TABLE", ""),
		ActivityTable:               getenv("CH_ACTIVITY_TABLE", ""),
		MetricsTable:                getenv("CH_METRICS_TABLE", metadataTableDefault),
		MetricsInputTable:           getenv("CH_METRICS_INPUT_TABLE", metricsInputTableDefault),
		LogSchemaLayout:             string(logSchemaLayout),
		LogsTable:                   getenv("CH_LOGS_TABLE", logsTableDefault),
		LogStreamsTable:             getenv("CH_LOG_STREAMS_TABLE", logStreamsTableDefault),
		LogStreamLabelsTable:        getenv("CH_LOG_STREAM_LABELS_TABLE", logStreamLabelsTableDefault),
		LogAttributesTable:          getenv("CH_LOG_ATTRIBUTES_TABLE", getenv("CH_LOG_ATTRIBUTE_TABLE", logAttributesTableDefault)),
		LogStreamStatsTable:         getenv("CH_LOG_STREAM_STATS_TABLE", logStreamStatsTableDefault),
		HistogramsTable:             getenv("CH_HISTOGRAMS_TABLE", histogramsTableDefault),
		ExemplarsTable:              getenv("CH_EXEMPLARS_TABLE", exemplarsTableDefault),
		HTTPHost:                    getenv("SIDECAR_HOST", "0.0.0.0"),
		HTTPPort:                    httpPort,
		TLSEnabled:                  envBool("SNUFFLE_TLS_ENABLED", tlsCertFile != "" || tlsKeyFile != ""),
		TLSCertFile:                 tlsCertFile,
		TLSKeyFile:                  tlsKeyFile,
		CHTimeout:                   envDurationSeconds("CH_TIMEOUT_SECONDS", 30*time.Second),
		CHCompression:               strings.ToLower(getenv("CH_COMPRESSION", "zstd")),
		QueryTimeout:                envDurationSeconds("PROMQL_QUERY_TIMEOUT_SECONDS", 30*time.Second),
		LookbackDelta:               envDuration("PROMQL_LOOKBACK_DELTA", 5*time.Minute),
		MaxSamples:                  envInt("PROMQL_MAX_SAMPLES", 50_000_000, 1),
		MaxSeries:                   envInt("CH_MAX_SERIES", 1_000_000, 1),
		IDChunkSize:                 envInt("CH_ID_CHUNK_SIZE", 20000, 1),
		AggregateThreads:            envInt("CH_AGGREGATE_MAX_THREADS", aggregateThreadsDefault, 0),
		RangePushdown:               envBool("SNUFFLE_RANGE_PUSHDOWN", true),
		RangeQueryThreads:           envInt("CH_RANGE_QUERY_MAX_THREADS", 8, 0),
		RangePushdownMaxExpansion:   envInt("CH_RANGE_PUSHDOWN_MAX_EXPANSION", 512, 1),
		RangeCacheMaxBytes:          envInt("SNUFFLE_RANGE_CACHE_MAX_BYTES", 512<<20, 0),
		RangeCacheOffset:            envDurationAllowZero("SNUFFLE_RANGE_CACHE_OFFSET", 5*time.Minute),
		RangeCacheTTL:               envDuration("SNUFFLE_RANGE_CACHE_TTL", time.Hour),
		RemoteWriteInterval:         envDurationAllowZero("REMOTE_WRITE_SAMPLE_INTERVAL", 15*time.Second),
		SampleAttributes:            envBool("SNUFFLE_SAMPLE_ATTRIBUTES", sampleAttributesDefault),
		TeamID:                      defaultTeamID,
		DefaultTeamID:               defaultTeamID,
		TeamHeader:                  getenv("SNUFFLE_TEAM_HEADER", "X-Team-ID"),
		TeamQueryParam:              getenv("SNUFFLE_TEAM_QUERY_PARAM", "team_id"),
		QueryTagsHeader:             getenv("SNUFFLE_QUERY_TAGS_HEADER", "X-PostHog-Query-Tags"),
		Pprof:                       envBool("SNUFFLE_PPROF", false),
		PostHogCompactHistograms:    envBool("SNUFFLE_POSTHOG_COMPACT_HISTOGRAMS", true),
		PostHogHistogramPushdown:    envBool("SNUFFLE_POSTHOG_HISTOGRAM_PUSHDOWN", true),
		SelfScrapeEnabled:           envBool("SNUFFLE_SELF_SCRAPE_ENABLED", true),
		SelfScrapeInterval:          envDurationAllowZero("SNUFFLE_SELF_SCRAPE_INTERVAL", 15*time.Second),
		SelfScrapeTeamID:            envUint64("SNUFFLE_SELF_SCRAPE_TEAM_ID", defaultTeamID),
		SelfScrapeJob:               getenv("SNUFFLE_SELF_SCRAPE_JOB", "snuffle"),
		SelfScrapeInstance:          getenv("SNUFFLE_SELF_SCRAPE_INSTANCE", defaultSelfScrapeInstance(httpPort)),
		LogRetention:                envDuration("SNUFFLE_LOG_RETENTION", 30*24*time.Hour),
		LogQueryMaxRows:             envInt("SNUFFLE_LOG_QUERY_MAX_ROWS", 100000, 1),
		LogQueryNoTopKSetting:       !envBool("SNUFFLE_LOG_QUERY_TOP_K_SETTING", true),
		MetricsRetention:            envDuration("SNUFFLE_METRICS_RETENTION", 90*24*time.Hour),
	}
}

func defaultSelfScrapeInstance(port string) string {
	hostname, err := os.Hostname()
	if err != nil || hostname == "" {
		hostname = "localhost"
	}
	return hostname + ":" + port
}

func getenv(key, fallback string) string {
	if value := os.Getenv(key); value != "" {
		return value
	}
	return fallback
}

func envInt(key string, fallback, min int) int {
	value := os.Getenv(key)
	if value == "" {
		return fallback
	}
	parsed, err := strconv.Atoi(value)
	if err != nil || parsed < min {
		return fallback
	}
	return parsed
}

func envUint64(key string, fallback uint64) uint64 {
	value := os.Getenv(key)
	if value == "" {
		return fallback
	}
	parsed, err := strconv.ParseUint(value, 10, 64)
	if err != nil {
		return fallback
	}
	return parsed
}

func envBool(key string, fallback bool) bool {
	value := strings.ToLower(strings.TrimSpace(os.Getenv(key)))
	switch value {
	case "":
		return fallback
	case "1", "true", "yes", "y", "on":
		return true
	case "0", "false", "no", "n", "off":
		return false
	default:
		return fallback
	}
}

func envDurationSeconds(key string, fallback time.Duration) time.Duration {
	value := os.Getenv(key)
	if value == "" {
		return fallback
	}
	parsed, err := strconv.ParseFloat(value, 64)
	if err != nil || parsed <= 0 {
		return fallback
	}
	return time.Duration(parsed * float64(time.Second))
}

func envDuration(key string, fallback time.Duration) time.Duration {
	value := os.Getenv(key)
	if value == "" {
		return fallback
	}
	parsed, err := time.ParseDuration(value)
	if err == nil && parsed > 0 {
		return parsed
	}
	if seconds, err := strconv.ParseFloat(value, 64); err == nil && seconds > 0 {
		return time.Duration(seconds * float64(time.Second))
	}
	return fallback
}

func envDurationAllowZero(key string, fallback time.Duration) time.Duration {
	value := os.Getenv(key)
	if value == "" {
		return fallback
	}
	if value == "0" {
		return 0
	}
	parsed, err := time.ParseDuration(value)
	if err == nil && parsed >= 0 {
		return parsed
	}
	if seconds, err := strconv.ParseFloat(value, 64); err == nil && seconds >= 0 {
		return time.Duration(seconds * float64(time.Second))
	}
	return fallback
}
