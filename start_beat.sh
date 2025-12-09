#!/bin/bash
# 启动Celery Beat定时调度器

echo "启动Celery Beat..."
celery -A celery_app beat --loglevel=info
