"""
Elasticsearch服务
"""
import logging
from typing import List, Dict, Any, Optional
from datetime import datetime, date
from elasticsearch import Elasticsearch, helpers
from models import WarningEvent

logger = logging.getLogger(__name__)


class ESService:
    """Elasticsearch服务客户端"""

    def __init__(self, es_hosts: List[str], es_index: str):
        """
        初始化Elasticsearch服务

        Args:
            es_hosts: ES主机列表
            es_index: 索引名称
        """
        self.es_hosts = es_hosts
        self.es_index = es_index
        self.client = Elasticsearch(es_hosts)

        # 确保索引存在
        self._ensure_index()

        logger.info(f"Elasticsearch服务初始化: hosts={es_hosts}, index={es_index}")

    def _ensure_index(self):
        """确保索引存在，如果不存在则创建"""
        try:
            if not self.client.indices.exists(index=self.es_index):
                # 创建索引并设置映射
                mapping = {
                    "mappings": {
                        "properties": {
                            "event_id": {"type": "keyword"},
                            "type": {"type": "keyword"},
                            "event_description": {"type": "text", "analyzer": "ik_max_word"},
                            "event_time": {"type": "date", "format": "yyyy-MM-dd HH:mm:ss||yyyy-MM-dd"},
                            "pub_time": {"type": "date", "format": "yyyy-MM-dd HH:mm:ss||yyyy-MM-dd"},
                            "news_id": {"type": "keyword"},
                            "title": {"type": "text", "analyzer": "ik_max_word"},
                            "is_related_china": {"type": "integer"},
                            "location": {"type": "keyword"},
                            "coordinates": {
                                "properties": {
                                    "lo": {"type": "float"},
                                    "la": {"type": "float"}
                                }
                            },
                            "is_warning": {"type": "boolean"},
                            "labels": {"type": "keyword"},
                            "emotion": {"type": "keyword"},
                            "hot_words": {"type": "keyword"},
                            "created_at": {"type": "date"}
                        }
                    }
                }
                self.client.indices.create(index=self.es_index, body=mapping)
                logger.info(f"创建ES索引成功: {self.es_index}")
        except Exception as e:
            logger.error(f"确保ES索引存在失败: {e}")

    def index_event(self, event: WarningEvent) -> bool:
        """
        索引单个事件

        Args:
            event: 预警事件

        Returns:
            是否成功
        """
        try:
            # 只索引is_warning为True的事件
            if not event.is_warning:
                logger.debug(f"跳过非预警事件: event_id={event.event_id}")
                return False

            doc = event.model_dump()
            doc["created_at"] = datetime.now().isoformat()

            response = self.client.index(
                index=self.es_index,
                id=event.event_id,
                document=doc
            )

            logger.debug(f"索引事件成功: event_id={event.event_id}, result={response['result']}")
            return response["result"] in ["created", "updated"]

        except Exception as e:
            logger.error(f"索引事件失败: event_id={event.event_id}, error={e}")
            return False

    def bulk_index_events(self, events: List[WarningEvent]) -> int:
        """
        批量索引事件

        Args:
            events: 事件列表

        Returns:
            成功索引的数量
        """
        # 过滤出is_warning为True的事件
        warning_events = [e for e in events if e.is_warning]

        if not warning_events:
            logger.debug("没有需要索引的预警事件")
            return 0

        actions = []
        for event in warning_events:
            doc = event.model_dump()
            doc["created_at"] = datetime.now().isoformat()

            actions.append({
                "_index": self.es_index,
                "_id": event.event_id,
                "_source": doc
            })

        try:
            success, failed = helpers.bulk(
                self.client,
                actions,
                raise_on_error=False
            )
            logger.info(f"批量索引事件: 成功={success}, 失败={failed}")
            return success

        except Exception as e:
            logger.error(f"批量索引事件失败: {e}")
            return 0

    def search_events(
        self,
        date_str: Optional[str] = None,
        event_type: Optional[str] = None,
        location: Optional[str] = None,
        is_related_china: Optional[int] = None,
        page: int = 1,
        size: int = 10
    ) -> Dict[str, Any]:
        """
        搜索事件

        Args:
            date_str: 日期字符串 (YYYY-MM-DD)
            event_type: 事件类型
            location: 地点
            is_related_china: 是否与中国相关
            page: 页码
            size: 每页数量

        Returns:
            搜索结果
        """
        try:
            # 构建查询条件
            must_conditions = [{"term": {"is_warning": True}}]

            if date_str:
                must_conditions.append({
                    "range": {
                        "event_time": {
                            "gte": f"{date_str} 00:00:00",
                            "lte": f"{date_str} 23:59:59"
                        }
                    }
                })

            if event_type:
                must_conditions.append({"term": {"type": event_type}})

            if location:
                must_conditions.append({"term": {"location": location}})

            if is_related_china is not None:
                must_conditions.append({"term": {"is_related_china": is_related_china}})

            query = {
                "bool": {
                    "must": must_conditions
                }
            }

            # 执行搜索
            from_offset = (page - 1) * size
            response = self.client.search(
                index=self.es_index,
                query=query,
                from_=from_offset,
                size=size,
                sort=[{"event_time": {"order": "desc"}}]
            )

            # 解析结果
            total = response["hits"]["total"]["value"]
            events = []
            for hit in response["hits"]["hits"]:
                events.append(hit["_source"])

            return {
                "total": total,
                "page": page,
                "size": size,
                "events": events
            }

        except Exception as e:
            logger.error(f"搜索事件失败: {e}")
            return {
                "total": 0,
                "page": page,
                "size": size,
                "events": []
            }

    def get_today_events(self, page: int = 1, size: int = 10) -> Dict[str, Any]:
        """
        获取今日预警事件

        Args:
            page: 页码
            size: 每页数量

        Returns:
            搜索结果
        """
        today = date.today().strftime("%Y-%m-%d")
        return self.search_events(date_str=today, page=page, size=size)

    def delete_event(self, event_id: str) -> bool:
        """
        删除事件

        Args:
            event_id: 事件ID

        Returns:
            是否成功
        """
        try:
            response = self.client.delete(
                index=self.es_index,
                id=event_id
            )
            logger.info(f"删除事件成功: event_id={event_id}")
            return response["result"] == "deleted"
        except Exception as e:
            logger.error(f"删除事件失败: event_id={event_id}, error={e}")
            return False

    def ping(self) -> bool:
        """
        测试连接

        Returns:
            是否连接成功
        """
        try:
            return self.client.ping()
        except Exception as e:
            logger.error(f"ES连接测试失败: {e}")
            return False


def init_es_service(es_hosts: List[str], es_index: str) -> ESService:
    """
    初始化ES服务

    Args:
        es_hosts: ES主机列表
        es_index: 索引名称

    Returns:
        ESService实例
    """
    return ESService(es_hosts, es_index)
