#!/bin/bash
# 启动Celery Beat定时调度器

# 获取脚本所在目录
SCRIPT_DIR="$( cd "$( dirname "${BASH_SOURCE[0]}" )" && pwd )"

# 设置Python路径
export PYTHONPATH="${SCRIPT_DIR}:${PYTHONPATH}"

echo "启动Celery Beat..."
echo "工作目录: ${SCRIPT_DIR}"
echo "PYTHONPATH: ${PYTHONPATH}"

# 切换到项目目录
cd "${SCRIPT_DIR}"

# 启动Celery Beat
celery -A celery_tasks beat --loglevel=info
