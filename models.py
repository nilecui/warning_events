"""
数据模型定义
"""
from pydantic import BaseModel, Field
from typing import List, Optional, Dict
from datetime import datetime


class KafkaNewsInput(BaseModel):
    """Kafka输入的新闻数据结构"""
    content: str = Field(..., description="新闻内容")
    entity_extra_info: List = Field(default_factory=list, description="实体额外信息")
    entity_match: List = Field(default_factory=list, description="实体匹配")
    language: str = Field(..., description="语言")
    paragraph_id: str = Field(..., description="段落ID")
    project_name: str = Field(..., description="项目名称")
    pub_time: str = Field(..., description="发布时间")
    title: str = Field(..., description="标题")
    title_id: str = Field(..., description="标题ID")
    version: str = Field(default="1.0.0", description="版本号")


class Coordinates(BaseModel):
    """坐标信息"""
    lo: Optional[float] = Field(None, description="经度")
    la: Optional[float] = Field(None, description="纬度")


class WarningEvent(BaseModel):
    """预警事件输出数据结构"""
    event_id: str = Field(..., description="事件ID")
    type: str = Field(..., description="事件类型")
    event_description: str = Field(..., description="事件描述")
    event_time: str = Field(..., description="事件时间")
    pub_time: str = Field(..., description="发布时间")
    news_id: List[str] = Field(default_factory=list, description="新闻ID列表")
    title: str = Field(..., description="标题")
    is_related_china: int = Field(..., description="是否与中国相关 0:否 1:是")
    location: Optional[str] = Field(None, description="地点")
    coordinates: Optional[Coordinates] = Field(None, description="坐标")
    is_warning: bool = Field(default=False, description="是否为未来事件警告")
    labels: Optional[List[str]] = Field(default_factory=list, description="标签")
    emotion: Optional[str] = Field(None, description="情感")
    hot_words: Optional[List[str]] = Field(default_factory=list, description="热词")


class EventQueryParams(BaseModel):
    """事件查询参数"""
    date: Optional[str] = Field(None, description="查询日期 格式: YYYY-MM-DD")
    event_type: Optional[str] = Field(None, description="事件类型")
    location: Optional[str] = Field(None, description="地点")
    is_related_china: Optional[int] = Field(None, description="是否与中国相关")
    page: int = Field(default=1, ge=1, description="页码")
    size: int = Field(default=10, ge=1, le=100, description="每页数量")


class EventQueryResponse(BaseModel):
    """事件查询响应"""
    total: int = Field(..., description="总数")
    page: int = Field(..., description="当前页")
    size: int = Field(..., description="每页数量")
    events: List[WarningEvent] = Field(default_factory=list, description="事件列表")


class TimeStandardizationRequest(BaseModel):
    """时间标准化请求"""
    text: str = Field(..., description="包含时间信息的文本")
    reference_time: Optional[str] = Field(None, description="参考时间")


class TimeStandardizationResponse(BaseModel):
    """时间标准化响应"""
    standardized_time: Optional[str] = Field(None, description="标准化后的时间")
    success: bool = Field(default=False, description="是否成功")
    error: Optional[str] = Field(None, description="错误信息")
