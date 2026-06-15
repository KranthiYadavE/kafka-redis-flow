FROM docker:27-cli

RUN apk add --no-cache python3 py3-pip
WORKDIR /app
COPY requirements.txt .
RUN pip3 install --no-cache-dir -r requirements.txt --break-system-packages
COPY autoscaler.py .

CMD ["python3", "autoscaler.py"]
