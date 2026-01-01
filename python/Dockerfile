FROM --platform=linux/amd64 ubuntu:22.04

# Minimal Python + GStreamer (no compilation needed)
RUN apt-get update && apt-get install -y \
    python3 \
    python3-gi \
    gstreamer1.0-tools \
    gstreamer1.0-plugins-base \
    gstreamer1.0-plugins-good \
    gstreamer1.0-plugins-bad \
    gir1.2-gst-rtsp-server-1.0 \
    && rm -rf /var/lib/apt/lists/*

WORKDIR /app
COPY broker.py .

EXPOSE 11000 12000

CMD ["python3", "-u", "broker.py"]
