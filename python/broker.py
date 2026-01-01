#!/usr/bin/env python3
"""
GStreamer RTSP Broker - Python Implementation
Receives MPEG-TS over TCP (port 11000) and serves RTSP H.264 (port 12000)
"""

import gi
gi.require_version('Gst', '1.0')
gi.require_version('GstRtspServer', '1.0')
from gi.repository import Gst, GstRtspServer, GLib
import socket
import threading
import queue

# Configuration
TCP_PORT = 11000
RTSP_PORT = '12000'
RTSP_PATH = '/stream1'
BUFFER_QUEUE_SIZE = 100


class TCPtoRTSPBroker:
    def __init__(self):
        Gst.init(None)
        self.buffer_queue = queue.Queue(maxsize=BUFFER_QUEUE_SIZE)
        self.appsrc = None
        self.media_ready = threading.Event()
        
        # Create RTSP server
        self.server = GstRtspServer.RTSPServer.new()
        self.server.set_service(RTSP_PORT)
        
        mounts = self.server.get_mount_points()
        factory = GstRtspServer.RTSPMediaFactory.new()
        
        # Pipeline: appsrc -> TS demux -> H.264 parse -> RTP payload
        factory.set_launch(
            '( appsrc name=src is-live=true format=time ! '
            'tsdemux name=demux '
            'demux. ! queue ! h264parse config-interval=1 ! '
            'rtph264pay name=pay0 pt=96 )'
        )
        
        factory.set_shared(True)
        factory.connect('media-configure', self.on_media_configure)
        mounts.add_factory(RTSP_PATH, factory)
        
        self.server.attach(None)
        
        print(f"╔══════════════════════════════════════════════════════════════╗")
        print(f"║ GStreamer RTSP Broker Started                                ║")
        print(f"╠══════════════════════════════════════════════════════════════╣")
        print(f"║ TCP Input:   0.0.0.0:{TCP_PORT:<44} ║")
        print(f"║ RTSP Output: rtsp://0.0.0.0:{RTSP_PORT}{RTSP_PATH:<30} ║")
        print(f"╚══════════════════════════════════════════════════════════════╝")
    
    def on_media_configure(self, factory, media):
        """Called when RTSP client connects"""
        element = media.get_element()
        self.appsrc = element.get_by_name('src')
        
        if self.appsrc:
            caps = Gst.Caps.from_string('video/mpegts,systemstream=true')
            self.appsrc.set_property('caps', caps)
            self.appsrc.set_property('format', Gst.Format.TIME)
            self.media_ready.set()
            print("RTSP client connected")
            
            media.connect('unprepared', self.on_media_unprepared)
    
    def on_media_unprepared(self, media):
        """Called when RTSP client disconnects"""
        print("RTSP client disconnected")
        self.media_ready.clear()
        self.appsrc = None
        
        # Drain queue
        count = 0
        while not self.buffer_queue.empty():
            try:
                self.buffer_queue.get_nowait()
                count += 1
            except queue.Empty:
                break
        print(f"Drained {count} buffers from queue")
    
    def tcp_listener(self):
        """Thread that listens for TCP connections and feeds data to queue"""
        server_socket = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        server_socket.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        server_socket.bind(('0.0.0.0', TCP_PORT))
        server_socket.listen(1)
        
        while True:
            print(f"Waiting for FFmpeg on TCP port {TCP_PORT}...")
            client_socket, client_addr = server_socket.accept()
            
            print(f"╔════════════════════════════════════════════════════════════╗")
            print(f"║ FFmpeg Connection Established                              ║")
            print(f"╠════════════════════════════════════════════════════════════╣")
            print(f"║ Client IP:   {client_addr[0]:<45} ║")
            print(f"║ Client Port: {client_addr[1]:<45} ║")
            print(f"╚════════════════════════════════════════════════════════════╝")
            
            try:
                while True:
                    data = client_socket.recv(4096)
                    if not data:
                        break
                    
                    # Add to queue, drop oldest if full
                    if self.buffer_queue.full():
                        try:
                            self.buffer_queue.get_nowait()
                        except queue.Empty:
                            pass
                    
                    try:
                        self.buffer_queue.put_nowait(data)
                    except queue.Full:
                        pass
            
            except Exception as e:
                print(f"TCP error: {e}")
            finally:
                client_socket.close()
                print("FFmpeg disconnected")
    
    def feeder_thread(self):
        """Thread that feeds data from queue to appsrc"""
        while True:
            try:
                data = self.buffer_queue.get(timeout=0.1)
            except queue.Empty:
                continue
            
            # Wait for media to be ready
            if not self.media_ready.is_set() or not self.appsrc:
                continue
            
            buffer = Gst.Buffer.new_allocate(None, len(data), None)
            buffer.fill(0, data)
            
            ret = self.appsrc.emit('push-buffer', buffer)
            if ret == Gst.FlowReturn.FLUSHING:
                self.media_ready.wait(timeout=1)
    
    def run(self):
        # Start TCP listener thread
        tcp_thread = threading.Thread(target=self.tcp_listener, daemon=True)
        tcp_thread.start()
        
        # Start feeder thread
        feeder = threading.Thread(target=self.feeder_thread, daemon=True)
        feeder.start()
        
        # Run GLib main loop
        loop = GLib.MainLoop()
        try:
            loop.run()
        except KeyboardInterrupt:
            print("\nShutting down...")
            loop.quit()


if __name__ == '__main__':
    broker = TCPtoRTSPBroker()
    broker.run()
