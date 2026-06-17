db = db.getSiblingDB("acme_ev");

if (!db.getCollectionNames().includes("gps_events")) {
  db.createCollection("gps_events");
}

db.gps_events.createIndex(
  { timestamp: 1 },
  { expireAfterSeconds: 2592000, name: "ttl_30_days" }
);

db.gps_events.createIndex(
  { vin: 1, timestamp: -1 },
  { unique: true, name: "vin_timestamp_unique" }
);

