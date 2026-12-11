FROM python:3.11-slim
WORKDIR /app
COPY demo_ui/requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt
COPY client_proxy/smart_client.py ./smart_client.py
COPY demo_ui/app.py ./app.py
COPY demo_ui/index.html ./index.html
CMD ["python", "app.py"]
