"""
Celery定时任务 - Kafka消息消费
"""
import logging
from celery import Task
from celery.schedules import crontab
from celery_app import celery_app
from pydantic_settings import BaseSettings, SettingsConfigDict
from pydantic import Field
from dotenv import load_dotenv

# 配置日志
logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s - %(name)s - %(levelname)s - %(message)s'
)
logger = logging.getLogger(__name__)

# 加载环境变量
load_dotenv()


class Settings(BaseSettings):
    """应用配置"""
    model_config = SettingsConfigDict(
        env_file=".env",
        env_file_encoding="utf-8",
        extra="ignore",  # 忽略未定义的额外字段
        case_sensitive=False
    )

    # Kafka配置
    kafka_clusters: str = Field(
        default="192.168.12.221:19092,192.168.12.222:19092,192.168.12.223:19092",
        alias="KAFKA_CLUSTERS"
    )
    kafka_consumer_topic: str = Field(
        default="news_comsumer_warning",
        alias="KAFKA_CONSUMER_TOPIC"
    )
    kafka_consumer_group: str = Field(
        default="event_consumer_group",
        alias="KAFKA_CONSUMER_GROUP"
    )
    kafka_consumer_interval: int = Field(
        default=10,
        alias="KAFKA_CONSUMER_INTERVAL"
    )

    # Redis配置
    redis_host: str = Field(default="192.168.12.223", alias="REDIS_HOST")
    redis_port: int = Field(default=6379, alias="REDIS_PORT")
    redis_password: str = Field(default="ef89Gc0081", alias="REDIS_PASSWORD")
    redis_db: int = Field(default=1, alias="REDIS_DB")
    redis_hot_words_db: int = Field(default=7, alias="REDIS_HOT_WORDS_DB")

    # ES配置
    enable_es_output: bool = Field(default=True, alias="ENABLE_ES_OUTPUT")
    es_hosts: str = Field(
        default="http://192.168.12.220:19200,http://192.168.12.221:19200,http://192.168.12.222:19200",
        alias="ES_HOSTS"
    )
    es_index: str = Field(default="warning_events_test", alias="ES_INDEX")

    # 时间标准化配置
    time_standardization_url: str = Field(
        default="http://192.168.12.225:8511",
        alias="TIME_STANDARDIZATION_URL"
    )


settings = Settings()


# 全局服务实例
_services_initialized = False
_kafka_consumer_manager = None


def init_services():
    """初始化所有服务"""
    global _services_initialized, _kafka_consumer_manager

    if _services_initialized:
        return _kafka_consumer_manager

    logger.info("初始化服务...")

    try:
        # 初始化DSPy事件提取器
        from event_summary_dspy import EventSummaryModule
        event_extractor = EventSummaryModule()
        logger.info("✅ DSPy事件提取器初始化成功")

        # 初始化时间标准化服务
        from time_standardization_service import init_time_service
        time_service = init_time_service(api_base_url=settings.time_standardization_url)
        logger.info("✅ 时间标准化服务初始化成功")

        # 初始化地点提取服务
        from location_service import init_location_service_dspy
        location_service = init_location_service_dspy()
        logger.info("✅ 地点提取服务初始化成功")

        # 初始化Redis服务
        from redis_service import init_redis_service
        redis_service = init_redis_service(
            host=settings.redis_host,
            port=settings.redis_port,
            password=settings.redis_password,
            db=settings.redis_hot_words_db
        )
        logger.info("✅ Redis服务初始化成功")

        # 初始化地理编码服务
        from geocoding_service import init_geocoding_service
        geocoding_service = init_geocoding_service(redis_service=redis_service)
        logger.info("✅ 地理编码服务初始化成功")

        # 初始化ES服务
        es_service = None
        if settings.enable_es_output:
            from es_service import init_es_service
            es_hosts = [host.strip() for host in settings.es_hosts.split(',')]
            es_service = init_es_service(
                es_hosts=es_hosts,
                es_index=settings.es_index
            )
            logger.info("✅ ES服务初始化成功")

        # 初始化事件处理器
        from event_processor import create_event_processor
        processor = create_event_processor(
            event_extractor=event_extractor,
            time_service=time_service,
            location_service=location_service,
            geocoding_service=geocoding_service,
            es_service=es_service,
            redis_service=redis_service
        )
        logger.info("✅ 事件处理器初始化成功")

        # 初始化Kafka消费者管理器
        from kafka_consumer_service import init_kafka_consumer_manager
        kafka_clusters = [cluster.strip() for cluster in settings.kafka_clusters.split(',')]
        _kafka_consumer_manager = init_kafka_consumer_manager(
            bootstrap_servers=kafka_clusters,
            topic=settings.kafka_consumer_topic,
            group_id=settings.kafka_consumer_group,
            processor=processor
        )
        logger.info("✅ Kafka消费者管理器初始化成功")

        _services_initialized = True
        logger.info("🎉 所有服务初始化完成")

        return _kafka_consumer_manager

    except Exception as e:
        logger.error(f"❌ 服务初始化失败: {e}", exc_info=True)
        raise


class KafkaConsumerTask(Task):
    """Kafka消费者任务基类"""
    _consumer_manager = None

    @property
    def consumer_manager(self):
        if self._consumer_manager is None:
            self._consumer_manager = init_services()
        return self._consumer_manager


@celery_app.task(base=KafkaConsumerTask, bind=True, name="tasks.consume_kafka_messages")
def consume_kafka_messages(self):
    """
    定期从Kafka消费消息并处理

    这个任务会被Celery Beat每10秒调用一次
    """
    try:
        logger.info("开始消费Kafka消息...")

        # 拉取并处理消息
        processed_count = self.consumer_manager.poll_and_process(
            timeout_ms=5000,  # 5秒超时
            max_records=100  # 最多拉取100条
        )

        logger.info(f"Kafka消息消费完成: 处理数量={processed_count}")
        return {
            "status": "success",
            "processed_count": processed_count
        }

    except Exception as e:
        logger.error(f"Kafka消息消费失败: {e}", exc_info=True)
        return {
            "status": "error",
            "error": str(e)
        }


# 配置Beat调度
celery_app.conf.beat_schedule = {
    "consume-kafka-every-10-seconds": {
        "task": "tasks.consume_kafka_messages",
        "schedule": settings.kafka_consumer_interval,  # 10秒
        "options": {
            "expires": settings.kafka_consumer_interval - 1,  # 9秒过期，避免堆积
        }
    },
}
