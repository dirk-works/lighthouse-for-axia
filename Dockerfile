FROM python:3.12-alpine

WORKDIR /app

# Install FastAPI, Uvicorn with WebSockets support, and Pydantic
RUN pip install --no-cache-dir fastapi "uvicorn[standard]" pydantic

COPY app.py .

RUN mkdir -p /data

ENV DATA_DIR="/data" \
    PORT="8180"

EXPOSE 8180

CMD ["uvicorn", "app:app", "--host", "0.0.0.0", "--port", "8180"]