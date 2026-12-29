FROM python:3.12-slim

ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1

WORKDIR /workspace

COPY starter/README.md /workspace/README.md
COPY starter/SEED.txt /workspace/SEED.txt
COPY starter/sample.json /workspace/sample.json
COPY starter/engine.py /workspace/engine.py
COPY starter/test_base.py /workspace/test_base.py

CMD ["python3", "-m", "unittest", "test_base.py", "-v"]
