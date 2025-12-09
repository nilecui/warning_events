# 更新说明

本文档记录了最新添加的功能和改进。

## 新增功能 (2025-12-09)

### 1. 测试接口

新增了三个测试接口，方便开发和调试：

#### 1.1 Kafka测试接口

**单条推送**
```bash
POST /api/test/kafka
```
推送单条测试新闻数据到Kafka，如果不提供数据体，将使用默认模拟数据。

**批量推送**
```bash
POST /api/test/kafka/batch?count=10
```
批量生成并推送测试新闻数据到Kafka，参数 `count` 指定数量（1-100）。

**功能说明**：
- 自动生成符合格式的测试数据
- 包含多种类型的新闻模板
- 自动生成UUID和时间戳
- 可验证Kafka生产者和整个处理流程

#### 1.2 ES模拟数据接口

```bash
POST /api/test/es/mock?count=5
```
直接插入模拟预警事件到Elasticsearch，参数 `count` 指定数量（1-100）。

**功能说明**：
- 生成多种类型的模拟预警事件（军事、科技、外交等）
- 包含完整的事件信息（地点、坐标、标签等）
- 所有事件 `is_warning=True`，确保能被查询到
- 事件时间设置为2026年，模拟未来事件

**使用场景**：
- 快速测试ES查询接口
- 验证数据展示功能
- 演示系统功能

### 2. Docker部署支持

新增了完整的Docker部署方案：

#### 2.1 文件清单

- **Dockerfile** - 应用容器镜像定义
- **docker-compose.yml** - 多服务编排配置
- **.dockerignore** - Docker构建忽略文件
- **DOCKER_DEPLOYMENT.md** - 详细部署文档

#### 2.2 架构设计

Docker Compose包含4个服务：

1. **celery-worker** - Celery Worker服务
   - 处理Kafka消息
   - 自动重启
   - 健康检查

2. **celery-beat** - Celery Beat调度器
   - 定时触发任务
   - 依赖worker服务

3. **api** - FastAPI服务
   - 提供查询接口
   - 端口映射到主机8000
   - 支持热重载

4. **redis** - Redis服务（可选）
   - 内置Redis服务
   - 数据持久化
   - 可配置密码

#### 2.3 特性

- **代码volume挂载** - 修改代码无需重新构建
- **环境变量配置** - 通过.env文件统一管理
- **网络隔离** - 独立Docker网络
- **健康检查** - 自动监控服务状态
- **自动重启** - 服务异常自动恢复
- **日志管理** - 统一日志输出

#### 2.4 快速使用

```bash
# 构建并启动
docker-compose up -d

# 查看状态
docker-compose ps

# 查看日志
docker-compose logs -f

# 停止服务
docker-compose down
```

### 3. 辅助工具

#### 3.1 Makefile

新增Makefile，提供快捷命令：

```bash
make help          # 显示帮助
make install       # 安装依赖
make test          # 运行测试
make test-api      # 测试API
make docker-build  # 构建Docker镜像
make docker-up     # 启动Docker服务
make docker-down   # 停止Docker服务
make clean         # 清理临时文件
```

#### 3.2 API测试脚本

**test_api.sh** - 自动化API测试脚本

```bash
./test_api.sh
```

功能：
- 自动测试所有API端点
- 彩色输出，清晰易读
- JSON格式化输出
- 返回HTTP状态码

测试覆盖：
- 健康检查
- 插入模拟数据
- 查询预警事件
- Kafka推送测试
- 统计信息查询

### 4. 文档更新

#### 4.1 新增文档

- **DOCKER_DEPLOYMENT.md** - Docker部署完整指南
  - 快速开始
  - 常用命令
  - 配置说明
  - 故障排查
  - 生产环境建议
  - 监控和维护

- **UPDATES.md** - 本文档，记录更新内容

#### 4.2 更新文档

- **README.md** - 主文档
  - 添加Docker部署说明
  - 添加测试接口说明
  - 添加使用示例

- **QUICKSTART.md** - 快速开始指南
  - 添加Docker快速启动
  - 添加测试接口说明
  - 优化启动流程

## 使用建议

### 开发环境

1. **使用Docker** - 快速搭建环境
   ```bash
   docker-compose up -d
   ```

2. **代码实时更新** - 修改代码会自动生效（API有热重载）

3. **测试接口** - 使用测试接口快速验证功能
   ```bash
   ./test_api.sh
   ```

### 生产环境

1. **使用外部服务** - Redis、Kafka、ES使用外部集群

2. **资源限制** - 在docker-compose.yml中配置CPU和内存限制

3. **日志管理** - 配置日志驱动和轮转策略

4. **监控告警** - 配置Prometheus + Grafana监控

## 测试流程

### 端到端测试

1. **启动系统**
   ```bash
   docker-compose up -d
   ```

2. **插入模拟数据到ES**
   ```bash
   curl -X POST "http://localhost:8000/api/test/es/mock?count=5"
   ```

3. **查询验证**
   ```bash
   curl http://localhost:8000/api/events/today
   ```

4. **推送到Kafka**
   ```bash
   curl -X POST "http://localhost:8000/api/test/kafka/batch?count=3"
   ```

5. **等待10秒，查看Worker日志**
   ```bash
   docker-compose logs -f celery-worker
   ```

6. **再次查询，验证新数据**
   ```bash
   curl http://localhost:8000/api/events/today
   ```

## API端点总结

### 查询接口

- `GET /` - 根路径，系统信息
- `GET /health` - 健康检查
- `GET /api/events/today` - 获取今日预警事件
- `GET /api/events/search` - 搜索预警事件
- `GET /api/events/stats` - 获取统计信息

### 测试接口

- `POST /api/test/kafka` - 推送单条测试数据到Kafka
- `POST /api/test/kafka/batch` - 批量推送测试数据到Kafka
- `POST /api/test/es/mock` - 插入模拟数据到ES

### 文档接口

- `GET /docs` - Swagger UI文档
- `GET /redoc` - ReDoc文档

## 技术栈

### 核心框架
- FastAPI - Web框架
- Celery - 任务队列
- DSPy - 事件提取

### 中间件
- Redis - 缓存和Celery后端
- Kafka - 消息队列
- Elasticsearch - 搜索引擎

### 部署
- Docker - 容器化
- Docker Compose - 服务编排

## 下一步计划

- [ ] 添加Prometheus监控集成
- [ ] 添加单元测试和集成测试
- [ ] 优化DSPy提取准确率
- [ ] 添加Web前端界面
- [ ] 支持Kubernetes部署
- [ ] 添加性能监控和告警

## 联系方式

如有问题或建议，请查看：
- README.md - 完整使用文档
- DOCKER_DEPLOYMENT.md - Docker部署指南
- QUICKSTART.md - 快速开始指南
