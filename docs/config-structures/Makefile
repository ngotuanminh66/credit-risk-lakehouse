# ==============================================================================
# MAKEFILE TIỆN ÍCH CHO CREDIT RISK LAKEHOUSE (Chạy trên WSL Ubuntu)
# Đặt tại: Makefile (Root của dự án)
# ==============================================================================

.PHONY: up down ps logs init-cdc sim test dbt

# 1. Bật toàn bộ Full Flow (Infra + Airflow + Simulator)
up:
	docker compose up -d

# 2. Chỉ bật cụm Hạ tầng (Postgres, Kafka, Debezium, HDFS, Spark)
up-infra:
	docker compose -f infrastructure/docker-compose.infra.yml up -d

# 3. Bật thêm cụm Airflow
up-airflow:
	docker compose -f infrastructure/docker-compose.airflow.yml up -d

# 4. Bật Simulator sinh dữ liệu Core Banking
sim:
	docker compose -f infrastructure/docker-compose.simulator.yml up -d --build

# 5. Kiểm tra trạng thái & mức tiêu thụ RAM/CPU của toàn bộ containers
ps:
	docker compose ps
	@echo "\n--- MỨC TIÊU THỤ TÀI NGUYÊN HIỆN TẠI ---"
	docker stats --no-stream --format "table {{.Name}}\t{{.CPUPerc}}\t{{.MemUsage}}\t{{.MemPerc}}"

# 6. Đăng ký Debezium Postgres Connector vào Kafka Connect
init-cdc:
	curl -i -X POST -H "Accept:application/json" -H "Content-Type:application/json" \
		http://localhost:8083/connectors/ -d @pipeline/configs/debezium-pg-connector.json

# 7. Chạy dbt models và tests trong container Airflow
dbt:
	docker exec -it crl-airflow-scheduler bash -c "cd /opt/airflow/dbt_credit_dw && dbt deps && dbt run --profiles-dir . && dbt test --profiles-dir ."

# 8. Chạy Unit Test PySpark & Simulator
test:
	pytest simulator/tests pipeline/spark_jobs/tests

# 9. Tắt toàn bộ hệ thống (giữ lại dữ liệu volume)
down:
	docker compose down

# 10. Xóa sạch cả dữ liệu volume để làm lại từ đầu
clean:
	docker compose down -v
