# 预警事件提取系统

基于Celery + Kafka + DSPy的自动化预警事件提取和查询系统。

## 功能特性

- **自动化消费**: 使用Celery定时任务每10秒从Kafka消费新闻数据
- **智能提取**: 基于DSPy框架的事件智能提取
- **时间标准化**: 自动标准化事件时间信息
- **地点识别**: 自动提取事件地点并获取坐标
- **预警过滤**: 自动识别未来事件并写入Elasticsearch
- **查询API**: 提供FastAPI接口查询预警事件

## 系统架构

```
Kafka (新闻数据源)
    ↓
Celery定时任务 (每10秒)
    ↓
DSPy事件提取
    ↓
时间标准化 + 地点提取
    ↓
过滤预警事件 (is_warning=True)
    ↓
Elasticsearch存储
    ↓
FastAPI查询接口
```

## 目录结构

```
warning_events/
├── main.py                          # FastAPI查询接口
├── celery_app.py                    # Celery应用配置
├── celery_tasks.py                  # Celery定时任务
├── models.py                        # 数据模型
├── event_summary_dspy.py            # DSPy事件提取模块
├── event_processor.py               # 事件处理器
├── kafka_service.py                 # Kafka生产者/消费者服务
├── kafka_consumer_service.py        # Kafka消费管理器
├── time_standardization_service.py  # 时间标准化服务
├── location_service.py              # 地点提取服务
├── geocoding_service.py             # 地理编码服务
├── es_service.py                    # Elasticsearch服务
├── redis_service.py                 # Redis服务
├── .env                             # 环境变量配置
├── requirements.txt                 # Python依赖
└── README.md                        # 本文件
```

## 环境要求

- Python 3.8+
- Redis
- Kafka
- Elasticsearch
- 时间标准化服务 (http://192.168.12.225:8511)

## 部署方式

系统支持两种部署方式：

### 方式1: Docker部署（推荐）

使用Docker Compose一键部署所有服务：

```bash
# 构建镜像
docker-compose build

# 启动所有服务
docker-compose up -d

# 查看服务状态
docker-compose ps

# 查看日志
docker-compose logs -f
```

详细说明请查看：[Docker部署指南](DOCKER_DEPLOYMENT.md)

**优点**：
- 一键部署，环境隔离
- 代码通过volume挂载，便于开发
- 自动重启，易于管理
- 包含健康检查

### 方式2: 传统部署

手动安装和运行各个组件。

## 传统部署步骤

### 1. 安装Python依赖

```bash
pip install -r requirements.txt
```

### 2. 配置环境变量

编辑 `.env` 文件，确保以下配置正确:

```env
# Kafka配置
KAFKA_CLUSTERS=192.168.12.221:19092,192.168.12.222:19092,192.168.12.223:19092
KAFKA_CONSUMER_TOPIC=news_comsumer_warning
KAFKA_CONSUMER_GROUP=event_consumer_group
KAFKA_CONSUMER_INTERVAL=10

# Elasticsearch配置
ENABLE_ES_OUTPUT=true
ES_HOSTS=http://192.168.12.220:19200,http://192.168.12.221:19200,http://192.168.12.222:19200
ES_INDEX=warning_events_test

# Redis配置
REDIS_HOST=192.168.12.223
REDIS_PORT=6379
REDIS_PASSWORD=ef89Gc0081
REDIS_DB=1

# Celery配置
CELERY_REDIS_DB=0
CELERY_TIMEZONE=Asia/Shanghai

# 时间标准化服务
TIME_STANDARDIZATION_URL=http://192.168.12.225:8511
```

## 运行系统

系统包含三个组件，需要分别启动:

### 1. 启动Celery Worker

```bash
# 方式1: 使用启动脚本（推荐）
./start_worker.sh

# 方式2: 手动启动
export PYTHONPATH=$PWD:$PYTHONPATH
celery -A celery_tasks worker --loglevel=info --concurrency=4
```

### 2. 启动Celery Beat (定时调度器)

```bash
# 方式1: 使用启动脚本（推荐）
./start_beat.sh

# 方式2: 手动启动
export PYTHONPATH=$PWD:$PYTHONPATH
celery -A celery_tasks beat --loglevel=info
```

### 3. 启动FastAPI查询服务

```bash
# 方式1: 使用启动脚本（推荐）
./start_api.sh

# 方式2: 手动启动
export PYTHONPATH=$PWD:$PYTHONPATH
python main.py

# 或使用uvicorn
export PYTHONPATH=$PWD:$PYTHONPATH
uvicorn main:app --host 0.0.0.0 --port 8000 --reload
```

## 使用方法

### API文档

启动FastAPI服务后，访问以下地址查看API文档:

- Swagger UI: http://localhost:8000/docs
- ReDoc: http://localhost:8000/redoc

### API端点

#### 1. 获取今日预警事件

```bash
GET /api/events/today?page=1&size=10
```

#### 2. 搜索预警事件

```bash
GET /api/events/search?date=2025-12-09&event_type=1&page=1&size=10
```

参数说明:
- `date`: 事件日期 (YYYY-MM-DD)
- `event_type`: 事件类型 (1:军事, 2:政治, 3:外交, 4:安全, 5:金融, 6:科技, 7:生物)
- `location`: 地点
- `is_related_china`: 是否与中国相关 (0/1)
- `page`: 页码
- `size`: 每页数量

#### 3. 获取统计信息

```bash
GET /api/events/stats
```

#### 4. 健康检查

```bash
GET /health
```

#### 5. 测试接口 - Kafka推送

```bash
# 推送单条测试数据到Kafka
POST /api/test/kafka

# 批量推送测试数据到Kafka（默认5条）
POST /api/test/kafka/batch?count=10
```

#### 6. 测试接口 - ES模拟数据

```bash
# 插入模拟预警事件到ES（默认5条）
POST /api/test/es/mock?count=10
```

### 使用示例

#### 查询今日预警事件

```bash
curl http://localhost:8000/api/events/today?page=1&size=10
```

#### 查询特定日期的军事事件

```bash
curl "http://localhost:8000/api/events/search?date=2025-12-09&event_type=1&page=1&size=20"
```

#### 查询与中国相关的事件

```bash
curl "http://localhost:8000/api/events/search?is_related_china=1&page=1&size=10"
```

#### 测试Kafka推送

```bash
# 推送单条测试数据
curl -X POST http://localhost:8000/api/test/kafka

# 批量推送10条测试数据
curl -X POST "http://localhost:8000/api/test/kafka/batch?count=10"
```

#### 测试ES插入

```bash
# 插入5条模拟预警事件
curl -X POST "http://localhost:8000/api/test/es/mock?count=5"

# 然后查询验证
curl http://localhost:8000/api/events/today
```

## 数据流程

### 输入数据结构 (Kafka消息)

```json
{
  "content": "新闻内容",
  "entity_extra_info": [],
  "entity_match": [],
  "language": "zh",
  "paragraph_id": "3806dd70a5e69bdec494146747aeb515",
  "project_name": "060",
  "pub_time": "2025-12-09 11:19:00",
  "title": "新闻标题",
  "title_id": "3806dd70a5e69bdec494146747aeb515",
  "version": "1.0.0"
}
```

### 输出数据结构 (预警事件)

```json
{
  "event_id": "5ebd0cdc97fecb19eac188ccf9cbc5c4_03",
  "type": "2",
  "event_description": "事件描述",
  "event_time": "2025-11-19",
  "pub_time": "2025-11-19 20:05:11",
  "news_id": ["5ebd0cdc97fecb19eac188ccf9cbc5c4"],
  "title": "新闻标题",
  "is_related_china": 1,
  "location": "太平里村",
  "coordinates": {
    "lo": 112.70,
    "la": 25.73
  },
  "is_warning": true,
  "labels": ["政治", "金融"],
  "emotion": "正向",
  "hot_words": ["关键词1", "关键词2"]
}
```

## 监控和日志

### Celery监控

查看Celery任务执行情况:

```bash
celery -A celery_app inspect active
celery -A celery_app inspect scheduled
celery -A celery_app inspect stats
```

### 日志查看

所有组件都会输出详细日志:
- Celery Worker日志: 查看任务执行情况
- Celery Beat日志: 查看定时调度情况
- FastAPI日志: 查看API请求情况

## 注意事项

1. **预警事件过滤**: 只有 `is_warning=True` 的事件会被写入Elasticsearch
2. **定时间隔**: Celery任务每10秒执行一次，可在 `.env` 中配置 `KAFKA_CONSUMER_INTERVAL`
3. **资源配置**: 确保Redis、Kafka、Elasticsearch服务可访问
4. **时间标准化**: 依赖外部时间标准化服务，确保服务可用

## 故障排查

### Celery任务未执行

1. 检查Redis连接: `redis-cli -h 192.168.12.223 -a ef89Gc0081 ping`
2. 检查Celery Worker是否运行
3. 检查Celery Beat是否运行
4. 查看日志确认错误信息

### Kafka消费失败

1. 检查Kafka集群连接
2. 确认topic名称正确: `news_comsumer_warning`
3. 确认consumer group正确: `event_consumer_group`

### Elasticsearch写入失败

1. 检查ES集群连接
2. 确认索引名称: `warning_events_test`
3. 检查ES索引是否存在

### API查询无数据

1. 确认Celery任务正常运行
2. 检查ES中是否有数据
3. 确认查询条件正确
4. 检查日期格式是否正确 (YYYY-MM-DD)

## 开发和调试

### 测试DSPy事件提取

```bash
python event_summary_dspy.py
```

### 手动执行Celery任务

```python
from celery_tasks import consume_kafka_messages
result = consume_kafka_messages.delay()
print(result.get())
```

### 测试ES连接

```python
from es_service import init_es_service
es = init_es_service(
    es_hosts=["http://192.168.12.220:19200"],
    es_index="warning_events_test"
)
print(es.ping())
```

## 许可证

内部项目
