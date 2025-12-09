"""
事件处理器 - 从Kafka消息到预警事件
"""
import logging
from typing import List, Optional
from datetime import datetime
from models import KafkaNewsInput, WarningEvent, Coordinates
from event_summary_dspy import EventSummaryModule
from time_standardization_service import TimeStandardizationService
from location_service import LocationExtractorModule
from geocoding_service import GeocodingService
from es_service import ESService
from redis_service import RedisService

logger = logging.getLogger(__name__)


class EventProcessor:
    """事件处理器"""

    def __init__(
        self,
        event_extractor: EventSummaryModule,
        time_service: Optional[TimeStandardizationService] = None,
        location_service: Optional[LocationExtractorModule] = None,
        geocoding_service: Optional[GeocodingService] = None,
        es_service: Optional[ESService] = None,
        redis_service: Optional[RedisService] = None
    ):
        """
        初始化事件处理器

        Args:
            event_extractor: DSPy事件提取模块
            time_service: 时间标准化服务
            location_service: 地点提取服务
            geocoding_service: 地理编码服务
            es_service: Elasticsearch服务
            redis_service: Redis服务
        """
        self.event_extractor = event_extractor
        self.time_service = time_service
        self.location_service = location_service
        self.geocoding_service = geocoding_service
        self.es_service = es_service
        self.redis_service = redis_service

        logger.info("事件处理器初始化完成")

    def process_news(self, news_data: dict) -> List[WarningEvent]:
        """
        处理单条新闻数据

        Args:
            news_data: Kafka新闻数据

        Returns:
            预警事件列表
        """
        try:
            # 解析输入数据
            news_input = KafkaNewsInput(**news_data)

            # 使用DSPy提取事件
            logger.debug(f"开始提取事件: title={news_input.title}")
            extraction_result = self.event_extractor(
                news_id=news_input.title_id,
                news_title=news_input.title,
                news_pub_time=news_input.pub_time,
                news_content=news_input.content
            )

            # 存储热词到Redis
            if self.redis_service and extraction_result.hot_words:
                self._store_hot_words(extraction_result.hot_words)

            # 转换为WarningEvent
            warning_events = []
            for event_summary in extraction_result.event_summary:
                # 标准化事件时间
                event_time = event_summary.event_time
                if self.time_service and event_summary.event_description:
                    standardized_time = self.time_service.standardize_event_time(
                        event_summary.event_description,
                        news_input.pub_time
                    )
                    if standardized_time:
                        event_time = standardized_time

                # 提取地点和坐标
                location = None
                coordinates = None
                if self.location_service and self.geocoding_service:
                    location = self.location_service.forward(event_summary.event_description)
                    if location:
                        coords_dict = self.geocoding_service.get_coordinates(location)
                        if coords_dict:
                            coordinates = Coordinates(**coords_dict)

                # 构建预警事件
                warning_event = WarningEvent(
                    event_id=event_summary.event_id,
                    type=self._determine_event_type(extraction_result.labels),
                    event_description=event_summary.event_description,
                    event_time=event_time,
                    pub_time=news_input.pub_time,
                    news_id=[news_input.title_id],
                    title=news_input.title,
                    is_related_china=1 if event_summary.is_related_china else 0,
                    location=location,
                    coordinates=coordinates,
                    is_warning=event_summary.is_warning,
                    labels=extraction_result.labels,
                    emotion=extraction_result.emotion,
                    hot_words=extraction_result.hot_words
                )

                warning_events.append(warning_event)

                # 如果是预警事件，写入ES
                if warning_event.is_warning and self.es_service:
                    success = self.es_service.index_event(warning_event)
                    if success:
                        logger.info(f"预警事件已写入ES: event_id={warning_event.event_id}")
                    else:
                        logger.warning(f"预警事件写入ES失败: event_id={warning_event.event_id}")

            logger.info(
                f"事件处理完成: title={news_input.title}, "
                f"提取事件数={len(warning_events)}, "
                f"预警事件数={sum(1 for e in warning_events if e.is_warning)}"
            )

            return warning_events

        except Exception as e:
            logger.error(f"处理新闻失败: {e}", exc_info=True)
            return []

    def process_batch(self, news_batch: List[dict]) -> List[WarningEvent]:
        """
        批量处理新闻

        Args:
            news_batch: 新闻数据列表

        Returns:
            所有预警事件列表
        """
        all_events = []
        for news_data in news_batch:
            events = self.process_news(news_data)
            all_events.extend(events)

        logger.info(
            f"批量处理完成: 新闻数={len(news_batch)}, "
            f"事件数={len(all_events)}, "
            f"预警事件数={sum(1 for e in all_events if e.is_warning)}"
        )

        return all_events

    def _determine_event_type(self, labels: List[str]) -> str:
        """
        根据标签确定事件类型

        Args:
            labels: 标签列表

        Returns:
            事件类型编号
        """
        # 标签到类型的映射
        label_type_map = {
            "军事": "1",
            "政治": "2",
            "外交": "3",
            "安全": "4",
            "金融": "5",
            "科技": "6",
            "生物": "7"
        }

        # 返回第一个匹配的类型
        for label in labels:
            if label in label_type_map:
                return label_type_map[label]

        # 默认返回政治类型
        return "2"

    def _store_hot_words(self, hot_words: List[str]):
        """
        存储热词到Redis

        Args:
            hot_words: 热词列表
        """
        if not self.redis_service or not hot_words:
            return

        try:
            # 使用有序集合存储热词及其频率
            hot_words_key = "hot_words:global"
            for word in hot_words:
                self.redis_service.zincrby(hot_words_key, 1, word)

            logger.debug(f"存储热词到Redis: {hot_words}")
        except Exception as e:
            logger.warning(f"存储热词失败: {e}")


def create_event_processor(
    event_extractor: EventSummaryModule,
    time_service: Optional[TimeStandardizationService] = None,
    location_service: Optional[LocationExtractorModule] = None,
    geocoding_service: Optional[GeocodingService] = None,
    es_service: Optional[ESService] = None,
    redis_service: Optional[RedisService] = None
) -> EventProcessor:
    """
    创建事件处理器

    Args:
        event_extractor: DSPy事件提取模块
        time_service: 时间标准化服务
        location_service: 地点提取服务
        geocoding_service: 地理编码服务
        es_service: Elasticsearch服务
        redis_service: Redis服务

    Returns:
        EventProcessor实例
    """
    return EventProcessor(
        event_extractor=event_extractor,
        time_service=time_service,
        location_service=location_service,
        geocoding_service=geocoding_service,
        es_service=es_service,
        redis_service=redis_service
    )
