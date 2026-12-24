# ==============================================================================
# MAKEFILE TIỆN ÍCH CHO CREDIT RISK LAKEHOUSE (Chạy trên WSL Ubuntu)
# ==============================================================================

.PHONY: up down clean ps sim-seed sim-backfill sim-run sim-check sim-test init-cdc dbt

# 1. Bật cụm Hạ tầng Docker
up:
	docker compose up -d

# 2. Nạp dữ liệu danh mục tham chiếu (provinces, branches, loan_products, debt_group_rules, staff)
sim-seed:
	.venv/bin/python simulator/main.py seed

# 3. Chạy Backfill 12 tháng lịch sử (hết tốc lực, không sleep)
sim-backfill:
	.venv/bin/python simulator/main.py backfill --months 12

# 4. Chạy Simulator chế độ Streaming nén thời gian 60x (1 phút thực = 1 giờ mô phỏng)
sim-run:
	.venv/bin/python simulator/main.py run

# 5. Kiểm tra 7 bất biến sổ cái & thống kê số bản ghi 17 bảng OLTP
sim-check:
	.venv/bin/python simulator/main.py check

# 6. Chạy bộ Golden Unit Tests & Invariant Tests của Simulator
sim-test:
	PYTHONPATH=. .venv/bin/pytest simulator/tests/test_generators.py -v

# 7. Kiểm tra trạng thái & mức tiêu thụ RAM/CPU của containers
ps:
	docker compose ps
	docker stats --no-stream --format "table {{.Name}}\t{{.CPUPerc}}\t{{.MemUsage}}\t{{.MemPerc}}"

# 8. Đăng ký Debezium Postgres Connector vào Kafka Connect (Phase 2.7)
init-cdc:
	curl -i -X POST -H "Accept:application/json" -H "Content-Type:application/json" \
		http://localhost:8083/connectors/ -d @pipeline/configs/debezium-pg-connector.json

# 9. Tắt toàn bộ hệ thống (giữ lại dữ liệu volume)
down:
	docker compose down

# 10. Xóa sạch cả dữ liệu volume để làm lại từ đầu
clean:
	docker compose down -v

# 11. Chạy Unit Tests PySpark + Chispa trong container Spark
spark-test:
	docker exec -it credit-spark-engine pytest /opt/spark_jobs/tests/test_pii_and_dedup.py -v

# 12. Chạy toàn bộ dbt (snapshot + run + test) trong container Airflow
dbt:
	docker exec -it credit-airflow-orchestrator bash -c \
		"cd /opt/airflow/dbt_credit_dw && dbt snapshot --profiles-dir . && dbt run --profiles-dir . && dbt test --profiles-dir ."

# 13. Chạy thủ công Nightly Reconciliation & Self-Healing
reconcile:
	docker exec -it credit-spark-engine /opt/spark/bin/spark-submit \
		--master spark://spark:7077 /opt/spark_jobs/batch/reconcile_nightly_hash.py /opt/configs/tables.yml
	docker exec -it credit-spark-engine python3 /opt/spark_jobs/batch/resync_mismatched_records.py /opt/configs/tables.yml

# 14. Chạy thủ công HDFS Raw Compaction cho ngày hôm qua
compact:
	docker exec -it credit-spark-engine /opt/spark/bin/spark-submit \
		--master spark://spark:7077 /opt/spark_jobs/batch/compact_hdfs_raw_files.py /opt/configs/tables.yml