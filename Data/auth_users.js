db = db.getSiblingDB("admin")
db.auth("root", "root")

db = db.getSiblingDB("health_db")

db.createUser({
  user: "health_analyst", 
  pwd: "analyst123", 
  roles: [{role: "read", db: "health_db"}]
})

db.createRole({
  role: "healthDataWriter", 
  privileges: [
    {
      resource: {db: "health_db", collection: "metric_windows"},
      actions: ["find", "insert", "update", "remove", "createIndex"]
    },
    {
      resource: {db: "health_db", collection: "normal_snapshots"},
      actions: ["find", "insert", "update", "remove", "createIndex"]
    },
    {
      resource: {db: "health_db", collection: "merged_snapshots"},
      actions: ["find", "insert", "update", "remove", "createIndex"]
    },
    {
      resource: {db: "health_db", collection: "metric_windows_all"},
      actions: ["find", "insert", "update", "remove", "createIndex"]
    }
  ],
  roles: []
})

db.createUser({
  user: "spark_writer", 
  pwd: "spark123", 
  roles: ["healthDataWriter"]
})

db.createRole({
  role: "emergencyMonitor", 
  privileges: [
    {
      resource: {db: "health_db", collection: "alerts"},
      actions: ["find", "insert", "update", "remove", "createIndex"]
    },
    {
      resource: {db: "health_db", collection: "merged_snapshots"},
      actions: ["find"]
    }
  ],
  roles: []
})

db.createUser({
  user: "alert_system", 
  pwd: "alert123", 
  roles: ["emergencyMonitor"]
})

db.createRole({
  role: "dashboardViewer", 
  privileges: [
    {
      resource: {db: "health_db", collection: ""},
      actions: ["find", "collStats"]
    }
  ],
  roles: []
})

db.createUser({
  user: "dashboard", 
  pwd: "dashboard123", 
  roles: ["dashboardViewer"]
})
