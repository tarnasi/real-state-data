# UAE Real Estate Data Pipeline — Phase 1

## What this phase builds

```
CSV file → Kafka Producer → topic: listings → Kafka Consumer → MinIO (Parquet)
```

## Folder structure

```
uae-realestate-pipeline/
├── docker-compose.yml          # Kafka + Zookeeper + MinIO + Kafka UI
├── requirements.txt
├── verify.py                   # sanity check after running
├── data/
│   └── raw/                    # put your CSV file here
├── producer/
│   └── producer.py             # streams CSV → Kafka
├── consumer/
│   └── consumer.py             # Kafka → MinIO Parquet
├── spark/                      # Phase 3
├── airflow/                    # Phase 5
└── dashboard/                  # Phase 6
```

---

## Step-by-step

### 1. Put your CSV file in place

```bash
# rename your downloaded file to transactions.csv
cp ~/Downloads/your-kaggle-file.csv data/raw/transactions.csv
```

### 2. Create Python virtual environment

```bash
cd uae-realestate-pipeline
python3 -m venv .venv
source .venv/bin/activate
pip install -r requirements.txt
```

### 3. Start the infrastructure

```bash
docker compose up -d
```

Wait ~20 seconds for Kafka to be healthy. Check:

```bash
docker compose ps
# All services should show "healthy" or "Up"
```

### 4. Open Kafka UI (optional but useful)

Open http://localhost:8080 in your browser.
You can browse topics, see messages, and check consumer groups.

Open http://localhost:9001 for MinIO console.
Login: minioadmin / minioadmin123

### 5. Start the consumer FIRST (in terminal 1)

```bash
source .venv/bin/activate
python consumer/consumer.py
```

Leave it running. It will wait for messages.

### 6. Run the producer (in terminal 2)

```bash
source .venv/bin/activate

# Full speed (for testing):
python producer/producer.py --file data/raw/transactions.csv

# Slow stream (simulates live feed, good for watching Kafka UI):
python producer/producer.py --file data/raw/transactions.csv --delay 0.01

# Test with first 2000 rows only:
python producer/producer.py --file data/raw/transactions.csv --limit 2000
```

### 7. Verify everything worked

```bash
python verify.py
```

You should see:
- Kafka topic `listings` with message count matching your CSV rows
- MinIO bucket `uae-realestate-raw` with Parquet files inside

---

## What each service does

| Service    | Port  | Purpose                              |
|------------|-------|--------------------------------------|
| Zookeeper  | 2181  | Kafka coordination (internal only)   |
| Kafka      | 29092 | Message broker (host access)         |
| Kafka UI   | 8080  | Visual topic browser                 |
| MinIO      | 9000  | S3-compatible object store (API)     |
| MinIO UI   | 9001  | File browser                         |

## MinIO bucket layout after Phase 1

```
uae-realestate-raw/
└── listings/
    └── year=2024/
        └── month=01/
            └── day=15/
                ├── batch_1705312800.parquet
                ├── batch_1705312830.parquet
                └── ...
```

This partition layout (year/month/day) is called **Hive partitioning**.
PySpark will use it in Phase 3 for efficient filtered reads.

---

## Stopping everything

```bash
docker compose down          # stops containers, keeps volumes (data survives)
docker compose down -v       # stops + deletes all data (fresh start)
```