"""
Kafka服务 - 生产者和消费者
"""
import json
import logging
from typing import List, Optional, Dict, Any, Callable
from kafka import KafkaProducer, KafkaConsumer
from kafka.errors import KafkaError

logger = logging.getLogger(__name__)


class KafkaProducerService:
    """Kafka生产者服务"""

    def __init__(
        self,
        bootstrap_servers: List[str],
        topic: str,
        **kwargs
    ):
        """
        初始化Kafka生产者

        Args:
            bootstrap_servers: Kafka服务器列表
            topic: 主题名称
            kwargs: 其他KafkaProducer参数
        """
        self.bootstrap_servers = bootstrap_servers
        self.topic = topic

        # 默认配置
        default_config = {
            'value_serializer': lambda v: json.dumps(v, ensure_ascii=False).encode('utf-8'),
            'key_serializer': lambda k: k.encode('utf-8') if k else None,
            'acks': 'all',
            'retries': 3,
            'max_in_flight_requests_per_connection': 1
        }
        default_config.update(kwargs)

        self.producer = KafkaProducer(
            bootstrap_servers=bootstrap_servers,
            **default_config
        )
        logger.info(f"Kafka生产者初始化: servers={bootstrap_servers}, topic={topic}")

    def send(self, message: Dict[str, Any], key: Optional[str] = None) -> bool:
        """
        发送消息

        Args:
            message: 消息内容(字典)
            key: 消息键

        Returns:
            是否发送成功
        """
        try:
            future = self.producer.send(self.topic, value=message, key=key)
            # 等待发送完成
            record_metadata = future.get(timeout=10)
            logger.debug(
                f"消息发送成功: topic={record_metadata.topic}, "
                f"partition={record_metadata.partition}, "
                f"offset={record_metadata.offset}"
            )
            return True
        except KafkaError as e:
            logger.error(f"Kafka发送失败: {e}")
            return False
        except Exception as e:
            logger.error(f"消息发送异常: {e}")
            return False

    def send_batch(self, messages: List[Dict[str, Any]]) -> int:
        """
        批量发送消息

        Args:
            messages: 消息列表

        Returns:
            成功发送的消息数量
        """
        success_count = 0
        for message in messages:
            if self.send(message):
                success_count += 1
        self.flush()
        return success_count

    def flush(self):
        """刷新缓冲区，确保所有消息发送"""
        try:
            self.producer.flush()
        except Exception as e:
            logger.error(f"Kafka刷新失败: {e}")

    def close(self):
        """关闭生产者"""
        try:
            self.producer.close()
            logger.info("Kafka生产者已关闭")
        except Exception as e:
            logger.error(f"Kafka生产者关闭失败: {e}")


class KafkaConsumerService:
    """Kafka消费者服务"""

    def __init__(
        self,
        bootstrap_servers: List[str],
        topic: str,
        group_id: str,
        **kwargs
    ):
        """
        初始化Kafka消费者

        Args:
            bootstrap_servers: Kafka服务器列表
            topic: 主题名称
            group_id: 消费者组ID
            kwargs: 其他KafkaConsumer参数
        """
        self.bootstrap_servers = bootstrap_servers
        self.topic = topic
        self.group_id = group_id

        # 默认配置
        default_config = {
            'value_deserializer': lambda m: json.loads(m.decode('utf-8')),
            'key_deserializer': lambda k: k.decode('utf-8') if k else None,
            'auto_offset_reset': 'latest',
            'enable_auto_commit': True,
            'max_poll_records': 100
        }
        default_config.update(kwargs)

        self.consumer = KafkaConsumer(
            topic,
            bootstrap_servers=bootstrap_servers,
            group_id=group_id,
            **default_config
        )
        logger.info(
            f"Kafka消费者初始化: servers={bootstrap_servers}, "
            f"topic={topic}, group={group_id}"
        )

    def poll(self, timeout_ms: int = 1000, max_records: Optional[int] = None) -> List[Dict[str, Any]]:
        """
        拉取消息

        Args:
            timeout_ms: 超时时间(毫秒)
            max_records: 最大记录数

        Returns:
            消息列表
        """
        messages = []
        try:
            records = self.consumer.poll(timeout_ms=timeout_ms, max_records=max_records)
            for topic_partition, consumer_records in records.items():
                for record in consumer_records:
                    messages.append(record.value)
                    logger.debug(
                        f"接收消息: topic={record.topic}, "
                        f"partition={record.partition}, "
                        f"offset={record.offset}"
                    )
        except Exception as e:
            logger.error(f"Kafka拉取消息失败: {e}")

        return messages

    def consume(self, callback: Callable[[Dict[str, Any]], None], timeout_ms: int = 1000):
        """
        持续消费消息

        Args:
            callback: 消息处理回调函数
            timeout_ms: 超时时间(毫秒)
        """
        try:
            for message in self.consumer:
                try:
                    callback(message.value)
                except Exception as e:
                    logger.error(f"消息处理失败: {e}")
        except KeyboardInterrupt:
            logger.info("消费者收到中断信号")
        except Exception as e:
            logger.error(f"Kafka消费异常: {e}")
        finally:
            self.close()

    def close(self):
        """关闭消费者"""
        try:
            self.consumer.close()
            logger.info("Kafka消费者已关闭")
        except Exception as e:
            logger.error(f"Kafka消费者关闭失败: {e}")


def init_kafka_producer(
    bootstrap_servers: List[str],
    topic: str,
    **kwargs
) -> KafkaProducerService:
    """
    初始化Kafka生产者

    Args:
        bootstrap_servers: Kafka服务器列表
        topic: 主题名称
        kwargs: 其他配置参数

    Returns:
        KafkaProducerService实例
    """
    return KafkaProducerService(bootstrap_servers, topic, **kwargs)


def init_kafka_consumer(
    bootstrap_servers: List[str],
    topic: str,
    group_id: str,
    **kwargs
) -> KafkaConsumerService:
    """
    初始化Kafka消费者

    Args:
        bootstrap_servers: Kafka服务器列表
        topic: 主题名称
        group_id: 消费者组ID
        kwargs: 其他配置参数

    Returns:
        KafkaConsumerService实例
    """
    return KafkaConsumerService(bootstrap_servers, topic, group_id, **kwargs)
