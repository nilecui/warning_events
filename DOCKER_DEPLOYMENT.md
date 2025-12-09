# Docker 部署指南

本指南说明如何使用Docker和Docker Compose部署预警事件提取系统。

## 前提条件

- Docker 20.10+
- Docker Compose 2.0+
- 外部服务可访问：Kafka、Elasticsearch、时间标准化服务

## 部署架构

系统包含3个Docker容器：

1. **celery-worker** - Celery Worker，处理Kafka消息
2. **celery-beat** - Celery Beat，定时调度任务
3. **api** - FastAPI，提供查询接口
4. **redis** - Redis（可选，如果没有外部Redis）

所有容器共享代码目录（通过volume挂载），便于开发和调试。

## 快速开始

### 1. 准备环境文件

确保 `.env` 文件配置正确：

```bash
# 检查配置
cat .env | grep -E "KAFKA|REDIS|ES_"
```

关键配置项：
- `KAFKA_CLUSTERS` - Kafka集群地址
- `ES_HOSTS` - Elasticsearch集群地址
- `REDIS_HOST` - Redis地址（如果使用外部Redis）
- `CELERY_REDIS_DB` - Celery使用的Redis数据库

### 2. 构建镜像

```bash
docker-compose build
```

### 3. 启动所有服务

```bash
docker-compose up -d
```

### 4. 查看服务状态

```bash
docker-compose ps
```

### 5. 查看日志

```bash
# 查看所有服务日志
docker-compose logs -f

# 查看特定服务日志
docker-compose logs -f celery-worker
docker-compose logs -f celery-beat
docker-compose logs -f api
```

## 服务访问

- **FastAPI文档**: http://localhost:8000/docs
- **健康检查**: http://localhost:8000/health
- **查询今日事件**: http://localhost:8000/api/events/today

## 常用命令

### 启动服务

```bash
# 启动所有服务
docker-compose up -d

# 启动特定服务
docker-compose up -d api
docker-compose up -d celery-worker
```

### 停止服务

```bash
# 停止所有服务
docker-compose down

# 停止但保留数据
docker-compose stop

# 停止并删除数据卷
docker-compose down -v
```

### 重启服务

```bash
# 重启所有服务
docker-compose restart

# 重启特定服务
docker-compose restart celery-worker
```

### 查看服务状态

```bash
# 查看运行状态
docker-compose ps

# 查看资源占用
docker stats
```

### 进入容器

```bash
# 进入API容器
docker-compose exec api bash

# 进入Worker容器
docker-compose exec celery-worker bash

# 执行Python命令
docker-compose exec api python test_system.py
```

### 更新代码

由于代码通过volume挂载，直接修改代码即可：

```bash
# 修改代码后重启服务
docker-compose restart api
docker-compose restart celery-worker
```

对于Python代码修改，API服务会自动重载（--reload模式）。

## 配置说明

### docker-compose.yml 配置

#### 代码挂载
```yaml
volumes:
  - ./:/app  # 将当前目录挂载到容器的/app
```

这样修改本地代码会立即反映到容器中。

#### 环境变量
```yaml
env_file:
  - .env  # 从.env文件加载环境变量

environment:
  - PYTHONPATH=/app  # 设置Python路径
  - TZ=Asia/Shanghai  # 设置时区
```

#### 端口映射
```yaml
ports:
  - "8000:8000"  # 主机端口:容器端口
```

### 网络配置

所有服务在同一网络 `warning_events_network` 中：

```yaml
networks:
  warning_events_network:
    driver: bridge
```

服务间可通过容器名称互相访问。

## 生产环境部署

### 1. 使用外部服务

生产环境建议使用外部Redis、Kafka、ES：

1. 注释掉 docker-compose.yml 中的 `redis` 服务
2. 在 .env 中配置外部服务地址

### 2. 资源限制

添加资源限制：

```yaml
services:
  celery-worker:
    deploy:
      resources:
        limits:
          cpus: '2'
          memory: 2G
        reservations:
          cpus: '1'
          memory: 1G
```

### 3. 日志管理

配置日志驱动：

```yaml
logging:
  driver: "json-file"
  options:
    max-size: "10m"
    max-file: "3"
```

### 4. 健康检查

已配置健康检查：

```yaml
healthcheck:
  test: ["CMD", "curl", "-f", "http://localhost:8000/health"]
  interval: 30s
  timeout: 10s
  retries: 3
```

### 5. 自动重启

配置自动重启策略：

```yaml
restart: unless-stopped  # 除非手动停止，否则总是重启
```

## 故障排查

### 服务无法启动

```bash
# 查看详细日志
docker-compose logs celery-worker

# 检查容器状态
docker-compose ps

# 检查网络
docker network ls
docker network inspect warning_events_warning_events_network
```

### 无法连接外部服务

```bash
# 进入容器测试连接
docker-compose exec api bash

# 测试Kafka连接
telnet 192.168.12.221 19092

# 测试ES连接
curl http://192.168.12.220:19200

# 测试Redis连接
redis-cli -h 192.168.12.223 -p 6379 -a ef89Gc0081 ping
```

### 代码修改未生效

```bash
# 重启服务
docker-compose restart api celery-worker

# 强制重新构建
docker-compose build --no-cache
docker-compose up -d --force-recreate
```

### 清理环境

```bash
# 停止并删除所有容器
docker-compose down

# 删除所有数据卷
docker-compose down -v

# 删除镜像
docker rmi warning_events_api warning_events_celery-worker warning_events_celery-beat

# 清理未使用的资源
docker system prune -a
```

## 监控和维护

### Celery监控

```bash
# 查看活跃任务
docker-compose exec celery-worker celery -A celery_tasks inspect active

# 查看调度任务
docker-compose exec celery-worker celery -A celery_tasks inspect scheduled

# 查看Worker状态
docker-compose exec celery-worker celery -A celery_tasks inspect stats
```

### 查看性能

```bash
# 实时资源占用
docker stats

# 容器资源使用
docker-compose top
```

### 数据备份

```bash
# 备份Redis数据
docker-compose exec redis redis-cli -a ef89Gc0081 SAVE
docker cp warning_events_redis:/data/dump.rdb ./backup/

# 备份日志
tar -czf logs_backup_$(date +%Y%m%d).tar.gz logs/
```

## 升级部署

### 滚动更新

```bash
# 1. 拉取最新代码
git pull

# 2. 更新依赖（如果有变化）
docker-compose build

# 3. 依次重启服务
docker-compose restart celery-beat
sleep 5
docker-compose restart celery-worker
sleep 5
docker-compose restart api
```

### 零停机更新

```bash
# 使用多个Worker实例
docker-compose up -d --scale celery-worker=3

# 滚动重启
for i in {1..3}; do
  docker-compose restart celery-worker-$i
  sleep 10
done
```

## 开发环境

开发时可以只启动需要的服务：

```bash
# 只启动API（用于开发API）
docker-compose up api

# 只启动Worker（用于测试消费）
docker-compose up celery-worker

# 在本地运行，使用Docker的Redis
docker-compose up redis
export PYTHONPATH=$PWD:$PYTHONPATH
python main.py
```

## 附录

### 完整的docker-compose命令参考

```bash
# 构建
docker-compose build [service]
docker-compose build --no-cache  # 强制重新构建

# 启动
docker-compose up -d  # 后台运行
docker-compose up --scale celery-worker=3  # 扩展服务

# 停止
docker-compose stop [service]
docker-compose down  # 停止并删除容器
docker-compose down -v  # 同时删除数据卷

# 日志
docker-compose logs -f [service]
docker-compose logs --tail=100 [service]

# 执行命令
docker-compose exec [service] [command]
docker-compose run [service] [command]

# 其他
docker-compose ps  # 查看状态
docker-compose top  # 查看进程
docker-compose config  # 验证配置
```

## 技术支持

如有问题，请查看：
- 容器日志: `docker-compose logs`
- 应用日志: `./logs/`
- 健康检查: http://localhost:8000/health
