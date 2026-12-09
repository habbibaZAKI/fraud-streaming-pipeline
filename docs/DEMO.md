# Demo guide (about 5 minutes)

## Before the demo (10 min earlier)
1. Open Docker Desktop and wait until it says *Engine running*.
2. Double-click **`start_demo.bat`** in the project folder. It starts everything and opens the dashboard,
   Kafka UI and Mongo Express in your browser. The window keeps showing the live Spark micro-batches (step 5 below).
3. Wait about 1 minute until the dashboard numbers are moving.
5. Open the code in VS Code: `producer/producer.py`, `spark_streaming/stream_job.py`, `dashboard/app.py`.

## The demo, step by step
| # | Show | Say |
|---|---|---|
| 1 | README diagram | "We implemented the lecture pipeline: data source → Kafka → Spark Streaming + MLlib → MongoDB → dashboard, all in Docker." |
| 2 | `docker compose ps` | "One command starts 8 containers: Kafka, Kafka UI, MongoDB, Mongo Express, producer, Spark job and dashboard. Nobody has to install Java, Spark or Kafka." |
| 3 | `producer.py` + Kafka UI → topic `transactions` → Messages | "The producer sends 10 card transactions per second as JSON, with the same 17 columns as our Phase 1 dataset." |
| 4 | `stream_job.py`: `readStream` → `from_json` → `PipelineModel.load` → `foreachBatch` | "Spark reads Kafka every 2 seconds, parses the JSON, and applies the exact pipeline we saved in Phase 1. Then it writes to MongoDB." |
| 5 | `docker compose logs -f spark-streaming` | "One line per micro-batch: how many transactions, how many flagged and blocked, and the time taken (under 1 s)." |
| 6 | Mongo Express → `fraud_db` → `predictions` | "Each document stores the transaction, the fraud probability, the risk level and the action." |
| 7 | Dashboard | "KPIs update every 3 s. Every 3 minutes our producer injects a fraud campaign; watch the red line spike, and the insight panel detects it and recommends the corrective action." |
| 8 | Insight cards | "The insights are computed from live data: foreign payments, new devices and high velocity are the riskiest, and each comes with an action like OTP, 3-D Secure or a velocity rule." |

**Timing tip:** the campaign runs during seconds 160–180 of every 3-minute cycle, counted from when the producer
container started. `docker compose logs -f producer` prints `FRAUD CAMPAIGN` while it is running.

## Likely questions
| Question | Answer |
|---|---|
| Why Kafka? | It decouples producers from consumers, buffers bursts, keeps messages (replay) and scales with partitions. |
| What is a micro-batch? | Structured Streaming processes new Kafka messages in small batches on a trigger (every 2 s here). |
| Why `foreachBatch`? | It lets us reuse the batch ML pipeline and write each batch to MongoDB with normal Python code. |
| How do you avoid duplicates? | The checkpoint stores Kafka offsets, and `_id = transaction_id` makes writes idempotent. |
| How is the model the same as Phase 1? | We load the saved `PipelineModel` (SQL feature engineering + VectorAssembler + GBT), so raw messages are prepared exactly as in training. |
| Why MongoDB? | It stores flexible JSON documents, handles fast inserts, and the dashboard can query recent records by time. |
| Why Streamlit instead of Power BI? | Power BI refreshes on a schedule; Streamlit queries MongoDB every 3 s, which gives a real-time dashboard (the bonus). We also export CSV for Power BI. |
| What happens if Spark crashes? | `restart: unless-stopped` restarts it, and the checkpoint resumes from the last committed offsets. |
| Latency? | Shown on the dashboard: a few seconds from producer to MongoDB (2 s trigger + under 1 s scoring). |
