FROM --platform=linux/amd64 ubuntu:24.04

# Install dependencies
RUN apt-get update && \
DEBIAN_FRONTEND=noninteractive apt-get install -y \
libgstrtspserver-1.0-0=1.24.2-1 \
gstreamer1.0-plugins-base=1.24.2-1ubuntu0.3 \
gstreamer1.0-plugins-good=1.24.2-1ubuntu1.2 \
gcc \
libgstreamer1.0-dev=1.24.2-1ubuntu0.1 \
libglib2.0-dev=2.80.0-6ubuntu3.5 \
libgstrtspserver-1.0-dev=1.24.2-1 \
ca-certificates \
curl && \
apt-get clean              

COPY rtsp_server.c /rtsp_server.c
RUN gcc rtsp_server.c -o rtsp_srv $(pkg-config --cflags --libs gstreamer-1.0 gstreamer-rtsp-server-1.0 gstreamer-app-1.0 gio-2.0)

COPY run.sh /run.sh
RUN chmod +x /run.sh

EXPOSE 11000
EXPOSE 12000

CMD ["/run.sh"]
