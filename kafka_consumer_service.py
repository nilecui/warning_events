"""
Kafka消费者服务 - 用于定期拉取消息
"""
import logging
from typing import List
from kafka_service import KafkaConsumerService
from event_processor import EventProcessor

logger = logging.getLogger(__name__)


class KafkaConsumerManager:
    """Kafka消费者管理器"""

    def __init__(
        self,
        consumer: KafkaConsumerService,
        processor: EventProcessor
    ):
        """
        初始化消费者管理器

        Args:
            consumer: Kafka消费者服务
            processor: 事件处理器
        """
        self.consumer = consumer
        self.processor = processor

        logger.info("Kafka消费者管理器初始化完成")

    def poll_and_process(self, timeout_ms: int = 1000, max_records: int = 100) -> int:
        """
        拉取并处理消息

        Args:
            timeout_ms: 超时时间(毫秒)
            max_records: 最大记录数

        Returns:
            处理的消息数量
        """
        try:
            # 拉取消息
            messages = self.consumer.poll(timeout_ms=timeout_ms, max_records=max_records)

            if not messages:
                logger.debug("没有新消息")
                return 0

            logger.info(f"拉取到 {len(messages)} 条消息")

            # 处理消息
            processed_count = 0
            for message in messages:
                try:
                    # 处理单条消息
                    warning_events = self.processor.process_news(message)
                    if warning_events:
                        processed_count += 1
                        logger.debug(
                            f"处理消息成功: title={message.get('title', 'unknown')}, "
                            f"事件数={len(warning_events)}"
                        )
                except Exception as e:
                    logger.error(f"处理单条消息失败: {e}", exc_info=True)

            logger.info(f"批次处理完成: 总消息数={len(messages)}, 成功处理={processed_count}")
            return processed_count

        except Exception as e:
            logger.error(f"拉取和处理消息失败: {e}", exc_info=True)
            return 0

    def close(self):
        """关闭消费者"""
        try:
            self.consumer.close()
            logger.info("Kafka消费者已关闭")
        except Exception as e:
            logger.error(f"关闭Kafka消费者失败: {e}")


def init_kafka_consumer_manager(
    bootstrap_servers: List[str],
    topic: str,
    group_id: str,
    processor: EventProcessor
) -> KafkaConsumerManager:
    """
    初始化Kafka消费者管理器

    Args:
        bootstrap_servers: Kafka服务器列表
        topic: 主题
        group_id: 消费者组ID
        processor: 事件处理器

    Returns:
        KafkaConsumerManager实例
    """
    from kafka_service import init_kafka_consumer

    consumer = init_kafka_consumer(
        bootstrap_servers=bootstrap_servers,
        topic=topic,
        group_id=group_id
    )

    return KafkaConsumerManager(consumer=consumer, processor=processor)
