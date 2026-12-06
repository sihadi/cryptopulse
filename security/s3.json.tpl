{
  "identities": [
    {
      "name": "admin",
      "credentials": [{ "accessKey": "${S3_ADMIN_ACCESS_KEY}", "secretKey": "${S3_ADMIN_SECRET_KEY}" }],
      "actions": ["Admin", "Read", "List", "Tagging", "Write"]
    },
    {
      "name": "ingest",
      "credentials": [{ "accessKey": "${S3_INGEST_ACCESS_KEY}", "secretKey": "${S3_INGEST_SECRET_KEY}" }],
      "actions": ["Read:bronze", "List:bronze", "Write:bronze", "Read:checkpoints", "List:checkpoints", "Write:checkpoints"]
    },
    {
      "name": "etl",
      "credentials": [{ "accessKey": "${S3_ETL_ACCESS_KEY}", "secretKey": "${S3_ETL_SECRET_KEY}" }],
      "actions": [
        "Read:bronze", "List:bronze", "Write:bronze",
        "Read:silver", "List:silver", "Write:silver",
        "Read:gold", "List:gold", "Write:gold",
        "Read:ops", "List:ops", "Write:ops",
        "Read:checkpoints", "List:checkpoints", "Write:checkpoints",
        "Read:mlflow", "List:mlflow", "Write:mlflow"
      ]
    },
    {
      "name": "analyst",
      "credentials": [{ "accessKey": "${S3_ANALYST_ACCESS_KEY}", "secretKey": "${S3_ANALYST_SECRET_KEY}" }],
      "actions": ["Read:gold", "List:gold"]
    }
  ]
}
