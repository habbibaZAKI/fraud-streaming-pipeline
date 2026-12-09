# Real-Time Banking Fraud Detection — Phase 2 (Streaming Pipeline)

End-to-end **real-time** fraud detection pipeline: card transactions are streamed through **Kafka**, scored by
**Spark Structured Streaming** with the **MLlib model from Phase 1**, stored in **MongoDB**, and shown on a
**live dashboard** with insights and corrective actions. Everything runs with **one Docker command**.

```mermaid
flowchart LR
    A["Data source<br/>Python producer<br/>10 transactions/s"] -->|JSON| B[("Kafka<br/>topic: transactions")]
    B --> C["Spark Structured Streaming<br/>Kafka consumer"]
    C <--> D["MLlib PipelineModel<br/>SQL features → VectorAssembler → GBT"]
    C -->|"predictions + alerts"| E[("MongoDB<br/>fraud_db")]
    E --> F["Real-time dashboard<br/>Streamlit · refresh 3 s"]
```

| Layer (lecture diagram) | Technology | Folder / service |
|---|---|---|
| Data sources | Python producer generating live card transactions (same schema and fraud logic as Phase 1) | `producer/` |
| Data ingestion | Apache Kafka 3.9 (KRaft, no ZooKeeper), topic `transactions`, 3 partitions | `kafka`, `kafka-init` |
| Data processing | Spark 4.0 Structured Streaming + Spark-Kafka consumer + MLlib `PipelineModel` | `spark_streaming/` |
| Storage | MongoDB 7 — collections `predictions`, `alerts`, `batch_stats` | `mongo` |
| Visualization | Streamlit real-time dashboard (insights + corrective actions) | `dashboard/` |

![Dashboard preview](docs/dashboard_preview.png)

---

## Quick start

**Requirements:** [Docker Desktop](https://www.docker.com/products/docker-desktop/) (Windows/Mac) or Docker Engine (Linux), about 6 GB free RAM.

**Windows: just double-click `start_demo.bat`.** It starts Docker Desktop if needed, builds and launches all
containers, waits for the dashboard and opens it in your browser. Double-click `stop_demo.bat` to stop.

Mac / Linux: `./start_demo.sh`. Or manually:
```bash
git clone https://github.com/habbibaZAKI/fraud-streaming-pipeline
cd fraud-streaming-pipeline
docker compose up --build
```

The first build takes a few minutes (downloads images, Spark and the Kafka connector). Then open:

| What | URL |
|---|---|
| **Live dashboard** | http://localhost:8501 |
| Kafka UI (topic + messages) | http://localhost:8080 |
| MongoDB UI (stored predictions) | http://localhost:8081 |
| Spark UI (streaming micro-batches) | http://localhost:4040 |

Stop everything: `docker compose down` (add `-v` to also delete the stored MongoDB data).

---

## How it works

### 1. Producer → Kafka (`producer/`)
* `generator.py` is a Python port of the Phase 1 Spark generator: same 17 columns, same distributions, same fraud
  risk formula (~2 % fraud), and the same missing values.
* `producer.py` sends **10 transactions per second** to the topic `transactions` (key = `customer_id`).
* A **simulated clock** runs 150× faster, so day/night patterns appear within minutes.
* Every 3 minutes a **20-second fraud campaign** is injected (foreign, new-device, high-amount online payments) to
  demonstrate real-time detection and corrective actions.

### 2. Spark Structured Streaming + MLlib (`spark_streaming/stream_job.py`)
```python
stream = spark.readStream.format("kafka").option("subscribe", "transactions").load()
parsed = from_json(value, schema)                      # same 17 raw columns as Phase 1
query  = parsed.writeStream.foreachBatch(write_batch).trigger(processingTime="2 seconds").start()
```
In every micro-batch (`foreachBatch`):
1. the saved Phase 1 pipeline is applied: `PipelineModel.load("models/fraud_pipeline_best")`
   (SQLTransformer feature engineering → VectorAssembler → Gradient-Boosted Trees);
2. `fraud_probability` is extracted and mapped to a risk level and an action:

   | Fraud probability | Risk | Corrective action |
   |---|---|---|
   | ≥ 0.9 | HIGH | **Block card & call customer** |
   | 0.5 – 0.9 | MEDIUM | **Step-up authentication (OTP)** |
   | < 0.5 | LOW | Approve |

3. results are written to MongoDB (`predictions`; flagged ones also to `alerts`; batch timing to `batch_stats`).
   Writes are idempotent (`_id = transaction_id`), so a replayed micro-batch never creates duplicates.

Other streaming choices: `maxOffsetsPerTrigger = 5000` (back-pressure), a checkpoint directory (exactly-once offsets),
and 4 shuffle partitions (small micro-batches).

### 3. MongoDB
Each document holds the transaction, `fraud_probability`, `prediction`, `risk_level`, `action`, the true label
(`is_fraud`, like a confirmed chargeback), and timing fields (`produced_at`, `processed_at`, `latency_ms`).

### 4. Real-time dashboard (`dashboard/app.py`)
Auto-refreshes every 3 s (configurable) and shows:
* **KPIs:** transactions, throughput, flagged, blocked, fraud $ stopped, % of fraud caught, end-to-end latency
* **Insights & corrective actions**, computed live from the data, for example:
  * *Fraud campaign detected* → escalate to the fraud team, enforce OTP on foreign online payments
  * *Foreign merchants N× riskier* → 3-D Secure on all foreign card-not-present payments
  * *New devices N× riskier* → step-up authentication on first use, device binding
  * *High velocity (≥ 5 txns/24 h)* → hold the 6th transaction for review
  * *Riskiest category* → manual-review queue above 3× the customer's average
  * *Model check vs confirmed labels* → keep or tune thresholds / retrain
* live traffic (transactions, flagged, blocked per 10 s), the decisions split (approve / OTP / block), alert rate by
  country, category, channel and hour, the customers with most alerts, and the latest alerts table
* **CSV export** of the current window, for Power BI / Excel

---

## Project structure
```
├── start_demo.bat / stop_demo.bat   # one-click start / stop (Windows)
├── start_demo.sh               # one-command start (Mac / Linux)
├── docker-compose.yml          # Kafka, Kafka UI, MongoDB, Mongo Express, producer, Spark job, dashboard
├── models/
│   ├── fraud_pipeline_best/    # Phase 1 Spark PipelineModel (GBT)
│   └── pipeline_metadata.json  # features, training medians, Phase 1 test metrics
├── producer/                   # data source -> Kafka
├── spark_streaming/            # Kafka -> Spark Structured Streaming + MLlib -> MongoDB
├── dashboard/                  # MongoDB -> real-time Streamlit dashboard
├── docs/                       # demo guide + dashboard preview
└── phase1/                     # Phase 1 notebook (EDA, models, Spark optimization, GPU, SHAP) + guide
```

## Configuration
Change the values in `docker-compose.yml`:

| Variable | Default | Meaning |
|---|---|---|
| `EVENTS_PER_SEC` | 10 | transactions produced per second |
| `CAMPAIGN_EVERY_SEC` / `CAMPAIGN_LENGTH_SEC` | 180 / 20 | fraud-campaign simulation (0 = off) |
| `TRIGGER_INTERVAL` | 2 seconds | Spark micro-batch interval |
| `BLOCK_THRESHOLD` / `REVIEW_THRESHOLD` | 0.9 / 0.5 | risk tiers |

## Useful commands
```bash
docker compose logs -f spark-streaming     # one line per micro-batch: txns, flagged, blocked, seconds
docker compose logs -f producer            # messages sent, simulated time, campaign on/off
docker exec -it kafka /opt/kafka/bin/kafka-console-consumer.sh --bootstrap-server kafka:9092 --topic transactions
docker exec -it mongo mongosh fraud_db --eval "db.alerts.find().sort({processed_at:-1}).limit(3)"
```

## Phase 1 recap
Model trained in Phase 1 on 36 M synthetic transactions (3.41 GB) with PySpark MLlib. The best model was
Gradient-Boosted Trees (test PR-AUC 0.397, ROC-AUC 0.920, recall 0.814). It was saved as a full `PipelineModel`
that takes **raw** transactions, which is what lets this streaming job score Kafka messages directly.
See [`phase1/fraud_detection_phase1.ipynb`](phase1/fraud_detection_phase1.ipynb).
