db = db.getSiblingDB("edustream");

db.createCollection("events", {
  validator: {
    $jsonSchema: {
      bsonType: "object",
      required: ["event_id", "timestamp", "student_id"],
      properties: {
        event_id:   { bsonType: "string" },
        timestamp:  { bsonType: "string" },
        student_id: { bsonType: "int"    },
      }
    }
  }
});

db.createCollection("risk_scores");
db.createCollection("metrics_agg");
db.createCollection("alerts");

db.events.createIndex({ timestamp:  -1 });
db.events.createIndex({ student_id:  1 });
db.events.createIndex({ risk_pred:   1 });

db.risk_scores.createIndex({ student_id: 1 }, { unique: true });

db.metrics_agg.createIndex({ window_start: -1 });
db.metrics_agg.createIndex({ department: 1, window_start: -1 });

db.alerts.createIndex({ detected_at: -1 });
db.alerts.createIndex({ student_id: 1, detected_at: -1 });
db.alerts.createIndex({ risk_prob: -1 });

print("EduStream DB initialized — collections: events, risk_scores, metrics_agg, alerts");
