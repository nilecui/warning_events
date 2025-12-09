#!/bin/bash
# 启动Celery Worker

echo "启动Celery Worker..."
celery -A celery_app worker --loglevel=info --concurrency=4
