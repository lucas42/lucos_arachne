FROM python:3.15.3-slim
ARG VERSION
ENV VERSION=$VERSION

WORKDIR /app

COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

COPY server.py probe_parameters.py ./

CMD ["python", "-u", "server.py"]
