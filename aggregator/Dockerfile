FROM python:3.12-slim
WORKDIR /app
COPY aggregator/requirements.txt ./
RUN pip install --no-cache-dir -r requirements.txt && pip check && \
    useradd --create-home appuser && chown appuser:appuser /app
COPY aggregator/aggregator.py ./
COPY LICENSE NOTICE.md THIRD_PARTY_NOTICES.md /usr/share/doc/foresight-next-ai-tools/
COPY licenses/ /usr/share/doc/foresight-next-ai-tools/licenses/
COPY scripts/package-notices.py /usr/share/doc/foresight-next-ai-tools/
RUN python3 /usr/share/doc/foresight-next-ai-tools/package-notices.py
USER appuser
CMD ["python", "-u", "aggregator.py"]
