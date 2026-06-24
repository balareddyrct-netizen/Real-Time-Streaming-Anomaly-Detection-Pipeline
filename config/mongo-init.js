// ============================================================
// MongoDB Initialization Script
// Creates database, collections, indexes, and TTL policies
// ============================================================

// Switch to the pipeline database
db = db.getSiblingDB('pipeline');

// --- Create collections ---
print('Creating collections...');

db.createCollection('anomalies');
db.createCollection('metrics');
db.createCollection('dlq_events');
db.createCollection('processor_state');

// --- Anomalies collection indexes ---
print('Creating anomalies indexes...');

// TTL index: auto-delete anomalies older than 90 days
db.anomalies.createIndex(
  { "detected_at": 1 },
  { expireAfterSeconds: 7776000, name: "ttl_90_days" }
);

// Query indexes for dashboard
db.anomalies.createIndex(
  { "anomaly_type": 1, "detected_at": -1 },
  { name: "idx_type_time" }
);

db.anomalies.createIndex(
  { "severity": 1, "detected_at": -1 },
  { name: "idx_severity_time" }
);

db.anomalies.createIndex(
  { "user_id": 1, "detected_at": -1 },
  { name: "idx_user_time" }
);

db.anomalies.createIndex(
  { "source": 1, "detected_at": -1 },
  { name: "idx_source_time" }
);

// Compound index for filtered queries
db.anomalies.createIndex(
  { "source": 1, "anomaly_type": 1, "severity": 1, "detected_at": -1 },
  { name: "idx_compound_filter" }
);

// --- Metrics collection indexes ---
print('Creating metrics indexes...');

// TTL index: auto-delete metrics older than 7 days
db.metrics.createIndex(
  { "timestamp": 1 },
  { expireAfterSeconds: 604800, name: "ttl_7_days" }
);

db.metrics.createIndex(
  { "metric_name": 1, "timestamp": -1 },
  { name: "idx_metric_time" }
);

// --- DLQ events collection indexes ---
print('Creating DLQ events indexes...');

// TTL index: auto-delete DLQ events older than 30 days
db.dlq_events.createIndex(
  { "received_at": 1 },
  { expireAfterSeconds: 2592000, name: "ttl_30_days" }
);

db.dlq_events.createIndex(
  { "error_type": 1, "received_at": -1 },
  { name: "idx_error_type_time" }
);

db.dlq_events.createIndex(
  { "source_topic": 1, "received_at": -1 },
  { name: "idx_source_topic_time" }
);

// --- Processor state collection ---
print('Creating processor state indexes...');

db.processor_state.createIndex(
  { "processor_id": 1 },
  { unique: true, name: "idx_processor_id" }
);

// --- Insert initial metrics document ---
db.metrics.insertOne({
  metric_name: "pipeline_initialized",
  timestamp: new Date(),
  value: 1,
  metadata: {
    version: "1.0.0",
    initialized_at: new Date().toISOString()
  }
});

print('MongoDB initialization complete.');
print('Collections: anomalies, metrics, dlq_events, processor_state');
print('TTL policies: anomalies=90d, metrics=7d, dlq_events=30d');
