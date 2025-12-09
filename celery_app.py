"""
Celery应用配置
"""
from celery import Celery
from pydantic_settings import BaseSettings, SettingsConfigDict
from pydantic import Field
from dotenv import load_dotenv

# 加载环境变量
load_dotenv()


class CelerySettings(BaseSettings):
    """Celery配置"""
    model_config = SettingsConfigDict(
        env_file=".env",
        env_file_encoding="utf-8",
        extra="ignore",  # 忽略未定义的额外字段
        case_sensitive=False
    )

    # Redis配置（用作Celery broker和backend）
    redis_host: str = Field(default="192.168.12.223", alias="REDIS_HOST")
    redis_port: int = Field(default=6379, alias="REDIS_PORT")
    redis_password: str = Field(default="ef89Gc0081", alias="REDIS_PASSWORD")
    redis_db: int = Field(default=0, alias="CELERY_REDIS_DB")

    # Celery配置
    celery_broker_url: str = Field(default="", alias="CELERY_BROKER_URL")
    celery_result_backend: str = Field(default="", alias="CELERY_RESULT_BACKEND")
    celery_timezone: str = Field(default="Asia/Shanghai", alias="CELERY_TIMEZONE")


# 实例化配置
settings = CelerySettings()

# 构建broker和backend URL
if not settings.celery_broker_url:
    if settings.redis_password:
        settings.celery_broker_url = (
            f"redis://:{settings.redis_password}@{settings.redis_host}:"
            f"{settings.redis_port}/{settings.redis_db}"
        )
    else:
        settings.celery_broker_url = (
            f"redis://{settings.redis_host}:{settings.redis_port}/{settings.redis_db}"
        )

if not settings.celery_result_backend:
    settings.celery_result_backend = settings.celery_broker_url

# 创建Celery应用
celery_app = Celery(
    "warning_events",
    broker=settings.celery_broker_url,
    backend=settings.celery_result_backend
)

# Celery配置
celery_app.conf.update(
    # 时区
    timezone=settings.celery_timezone,
    enable_utc=True,

    # 任务配置
    task_serializer="json",
    accept_content=["json"],
    result_serializer="json",
    result_expires=3600,  # 结果过期时间1小时

    # Worker配置
    worker_prefetch_multiplier=1,  # 每次只预取1个任务
    worker_max_tasks_per_child=1000,  # 每个worker处理1000个任务后重启

    # Beat调度配置
    beat_schedule_filename="celerybeat-schedule",
)

# 注意: 任务在 celery_tasks.py 中定义，该文件会导入 celery_app
# 不需要使用 autodiscover_tasks，因为任务文件会直接导入并注册
