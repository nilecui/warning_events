# 快速开始指南

## 部署方式选择

### 方式1: Docker部署（推荐，最简单）

```bash
# 一键启动所有服务
docker-compose up -d

# 查看服务状态
docker-compose ps

# 查看日志
docker-compose logs -f
```

访问 http://localhost:8000/docs 查看API文档

详细说明：[Docker部署指南](DOCKER_DEPLOYMENT.md)

### 方式2: 传统部署

需要分别启动3个组件，适合开发调试。

## 一键测试（传统部署前）

运行系统测试，确保所有组件正常工作:

```bash
python test_system.py

# 或使用make命令
make test
```

## 启动系统（传统部署）

系统需要启动3个组件。**推荐在3个终端窗口中分别运行:**

### 终端 1: 启动Celery Worker

```bash
./start_worker.sh
```

或手动运行:

```bash
export PYTHONPATH=$PWD:$PYTHONPATH
celery -A celery_tasks worker --loglevel=info --concurrency=4
```

### 终端 2: 启动Celery Beat

```bash
./start_beat.sh
```

或手动运行:

```bash
export PYTHONPATH=$PWD:$PYTHONPATH
celery -A celery_tasks beat --loglevel=info
```

### 终端 3: 启动FastAPI服务

```bash
./start_api.sh
```

或手动运行:

```bash
export PYTHONPATH=$PWD:$PYTHONPATH
uvicorn main:app --host 0.0.0.0 --port 8000 --reload
```

## 验证系统运行

### 1. 查看API文档

浏览器访问: http://localhost:8000/docs

### 2. 测试健康检查

```bash
curl http://localhost:8000/health
```

### 3. 查询今日预警事件

```bash
curl http://localhost:8000/api/events/today
```

### 4. 查看Celery任务状态

```bash
celery -A celery_app inspect active
```

## 工作流程

1. **Celery Beat** 每10秒触发一次定时任务
2. **Celery Worker** 执行任务，从Kafka拉取消息
3. **DSPy** 提取事件信息
4. **时间标准化** 处理事件时间
5. **地点提取** 识别地点和坐标
6. **过滤预警** 只有is_warning=true的事件写入ES
7. **FastAPI** 提供查询接口

## 测试API接口

系统提供了测试接口，用于验证功能：

### 快速测试（推荐）

```bash
# 运行自动化测试脚本
./test_api.sh

# 或使用make命令
make test-api
```

### 手动测试

#### 1. 插入模拟数据到ES

```bash
# 插入5条模拟预警事件
curl -X POST "http://localhost:8000/api/test/es/mock?count=5"
```

#### 2. 查询刚插入的数据

```bash
# 查询今日事件
curl http://localhost:8000/api/events/today
```

#### 3. 推送测试数据到Kafka

```bash
# 推送单条测试数据
curl -X POST http://localhost:8000/api/test/kafka

# 批量推送10条
curl -X POST "http://localhost:8000/api/test/kafka/batch?count=10"
```

等待10秒后，Celery Worker会自动消费这些消息并处理。

#### 4. 查看统计信息

```bash
curl http://localhost:8000/api/events/stats
```

## 监控日志

### 查看Celery Worker日志

在Celery Worker终端中可以看到:
- 任务接收信息
- 消息处理进度
- 事件提取结果
- ES写入状态

### 查看Celery Beat日志

在Celery Beat终端中可以看到:
- 定时任务调度信息
- 每10秒的任务触发

### 查看API日志

在FastAPI终端中可以看到:
- API请求信息
- 查询执行结果

## 常见问题

### Q: Celery任务不执行?

A: 检查:
1. Redis是否运行: `redis-cli -h 192.168.12.223 -a ef89Gc0081 ping`
2. Celery Worker是否启动
3. Celery Beat是否启动

### Q: 无法查询到数据?

A: 检查:
1. Celery任务是否正常执行
2. Kafka是否有消息
3. ES索引是否创建: 访问 http://192.168.12.220:19200/warning_events_test
4. 是否有is_warning=true的事件

### Q: DSPy提取失败?

A: 检查:
1. LLM服务是否可访问: http://192.168.12.225:8583/v1
2. .env中DSPY_API_BASE配置是否正确

## 停止系统

在每个终端中按 `Ctrl+C` 停止对应服务。

## 生产部署建议

建议使用进程管理工具如 Supervisor 或 systemd 来管理服务:

### 使用Supervisor示例

创建 `/etc/supervisor/conf.d/warning_events.conf`:

```ini
[program:warning_events_worker]
command=/path/to/venv/bin/celery -A celery_app worker --loglevel=info
directory=/home/nilecui/warning_events
autostart=true
autorestart=true
stderr_logfile=/var/log/warning_events_worker.err.log
stdout_logfile=/var/log/warning_events_worker.out.log

[program:warning_events_beat]
command=/path/to/venv/bin/celery -A celery_app beat --loglevel=info
directory=/home/nilecui/warning_events
autostart=true
autorestart=true
stderr_logfile=/var/log/warning_events_beat.err.log
stdout_logfile=/var/log/warning_events_beat.out.log

[program:warning_events_api]
command=/path/to/venv/bin/uvicorn main:app --host 0.0.0.0 --port 8000
directory=/home/nilecui/warning_events
autostart=true
autorestart=true
stderr_logfile=/var/log/warning_events_api.err.log
stdout_logfile=/var/log/warning_events_api.out.log
```

然后:

```bash
supervisorctl reread
supervisorctl update
supervisorctl start all
```
