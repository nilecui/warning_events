.PHONY: help install test clean docker-build docker-up docker-down docker-logs start-worker start-beat start-api test-api

# 默认目标
help:
	@echo "预警事件提取系统 - 常用命令"
	@echo ""
	@echo "安装和测试:"
	@echo "  make install      - 安装Python依赖"
	@echo "  make test         - 运行系统测试"
	@echo "  make test-api     - 测试API接口"
	@echo ""
	@echo "传统部署:"
	@echo "  make start-worker - 启动Celery Worker"
	@echo "  make start-beat   - 启动Celery Beat"
	@echo "  make start-api    - 启动FastAPI服务"
	@echo ""
	@echo "Docker部署:"
	@echo "  make docker-build - 构建Docker镜像"
	@echo "  make docker-up    - 启动所有Docker服务"
	@echo "  make docker-down  - 停止所有Docker服务"
	@echo "  make docker-logs  - 查看Docker服务日志"
	@echo "  make docker-ps    - 查看Docker服务状态"
	@echo ""
	@echo "清理:"
	@echo "  make clean        - 清理临时文件"

# 安装依赖
install:
	pip install -r requirements.txt

# 运行系统测试
test:
	python test_system.py

# 测试API
test-api:
	./test_api.sh

# 启动Celery Worker
start-worker:
	./start_worker.sh

# 启动Celery Beat
start-beat:
	./start_beat.sh

# 启动FastAPI
start-api:
	./start_api.sh

# Docker构建
docker-build:
	docker-compose build

# Docker启动
docker-up:
	docker-compose up -d

# Docker停止
docker-down:
	docker-compose down

# Docker日志
docker-logs:
	docker-compose logs -f

# Docker状态
docker-ps:
	docker-compose ps

# Docker重启
docker-restart:
	docker-compose restart

# 清理临时文件
clean:
	find . -type d -name "__pycache__" -exec rm -rf {} + 2>/dev/null || true
	find . -type f -name "*.pyc" -delete
	find . -type f -name "*.pyo" -delete
	find . -type f -name "*.log" -delete
	rm -f celerybeat-schedule
	rm -f celerybeat.pid
	@echo "清理完成"

# 清理Docker
docker-clean:
	docker-compose down -v
	docker system prune -f
	@echo "Docker清理完成"
