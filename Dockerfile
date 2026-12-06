FROM python:3.11-slim

WORKDIR /app

ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1 \
    PYTHONPATH=/app/src \
    LAB_WAL_DB=/tmp/lab_rig_index.db \
    LAB_SNAPSHOT_DIR=/tmp/lab_gen_snapshots \
    LAB_POLICY_FILE=/app/configs/lab_policy.json

COPY pyproject.toml requirements.txt README.md ./
COPY configs ./configs
COPY docs ./docs
COPY sample_data ./sample_data
COPY src ./src
COPY tests ./tests

EXPOSE 8000

CMD ["python3", "-m", "lab_rig_index.server", "--host", "0.0.0.0", "--port", "8000"]
