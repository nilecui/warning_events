#!/bin/bash
# 启动Celery Beat定时调度器

echo "启动Celery Beat..."
# 确保celery_tasks模块被加载
celery -A celery_tasks beat --loglevel=info
