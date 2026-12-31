FROM python:3.12-slim

WORKDIR /app
ENV PYTHONUNBUFFERED=1

COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

COPY app.py config.py errors.py protocol.py upstream.py service.py metrics.py ./

ENV HOST=0.0.0.0
ENV PORT=8787
EXPOSE 8787

CMD ["python", "app.py"]
