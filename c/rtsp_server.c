#include <gst/gst.h>
#include <gst/rtsp-server/rtsp-server.h>
#include <gst/app/gstappsrc.h>
#include <gio/gio.h>

#define RTSP_PORT "12000"
#define TCP_INPUT_PORT 11000
#define QUEUE_MAX_BUFFERS 100

typedef struct {
    GstRTSPMedia *media;  /* Store media, not appsrc */
    GAsyncQueue *queue;
    GMutex       lock;
    GCond        cond;
    gboolean     media_ready;
    gboolean     eos;
    gboolean     tcp_eos;  /* TCP disconnected flag */
    gboolean     pushing;  /* TRUE when feeder thread is pushing a buffer */
} AppData;
/* ---------- RTSP CALLBACKS ---------- */
static void media_unprepared(GstRTSPMediaFactory *factory,
                             GstRTSPMedia *media,
                             gpointer user_data)
{
    AppData *data = user_data;

    g_print("RTSP media unprepared callback\n");
    
    g_mutex_lock(&data->lock);
    
    // Guard against callback being invoked when already cleaned up
    if (!data->media_ready && data->media == NULL) {
        g_print("Already cleaned up, ignoring callback\n");
        g_mutex_unlock(&data->lock);
        return;
    }
    
    // Mark as not ready first to stop feeder thread from taking new references
    data->media_ready = FALSE;
    data->eos = TRUE;
    
    // Wait for any in-progress push to complete
    while (data->pushing) {
        g_mutex_unlock(&data->lock);
        g_usleep(1000);  // 1ms
        g_mutex_lock(&data->lock);
    }
    
    // Clear media pointer - no unreffing needed
    data->media = NULL;
    
    // Drain queue to prevent stale buffers
    GstBuffer *drain_buf;
    int count = 0;
    while ((drain_buf = g_async_queue_try_pop(data->queue)) != NULL) {
        gst_buffer_unref(drain_buf);
        count++;
    }
    g_mutex_unlock(&data->lock);
    
    g_print("RTSP client disconnected, drained %d buffers from callback\n", count);
}

static void media_configure(GstRTSPMediaFactory *factory,
                            GstRTSPMedia *media,
                            gpointer user_data)
{
    AppData *data = user_data;
    GstElement *pipeline = gst_rtsp_media_get_element(media);

    GstElement *appsrc =
        gst_bin_get_by_name_recurse_up(GST_BIN(pipeline), "mysrc");

    GstCaps *caps = gst_caps_new_simple("video/mpegts",
                                    "systemstream", G_TYPE_BOOLEAN, TRUE,
                                    NULL);

    g_object_set(appsrc,
                 "caps", caps,
                 "format", GST_FORMAT_TIME,
                 "is-live", TRUE,
                 "do-timestamp", FALSE,
                 "block", TRUE,
                 NULL);

    gst_caps_unref(caps);
    gst_object_unref(appsrc);  /* release appsrc ref */
    gst_object_unref(pipeline);

    g_mutex_lock(&data->lock);
    data->media = gst_object_ref(media);  /* keep media ref instead */
    data->media_ready = TRUE;
    data->eos = FALSE;
    g_cond_broadcast(&data->cond);
    g_mutex_unlock(&data->lock);
    g_signal_connect(media, "unprepared",
                     G_CALLBACK(media_unprepared), data);

    g_print("RTSP client connected\n");
}

/* ---------- TCP RECEIVER THREAD ---------- */

static gpointer tcp_receiver_thread(gpointer user_data)
{
    AppData *data = user_data;
    GError *error = NULL;

    GSocket *server =
        g_socket_new(G_SOCKET_FAMILY_IPV4,
                      G_SOCKET_TYPE_STREAM,
                      G_SOCKET_PROTOCOL_TCP,
                      &error);

    GSocketAddress *addr =
        g_inet_socket_address_new_from_string("0.0.0.0", TCP_INPUT_PORT);

    g_socket_bind(server, addr, TRUE, &error);
    g_socket_listen(server, &error);

    // Accept connections in a loop
    while (TRUE) {
        g_print("Waiting for FFmpeg on TCP port %d...\n", TCP_INPUT_PORT);

        GSocket *client = g_socket_accept(server, NULL, &error);
        if (!client) {
            g_warning("Failed to accept connection: %s", error ? error->message : "unknown");
            if (error) g_error_free(error);
            continue;
        }
        
        // Log connection details
        GSocketAddress *client_addr = g_socket_get_remote_address(client, NULL);
        if (client_addr && G_IS_INET_SOCKET_ADDRESS(client_addr)) {
            GInetAddress *inet_addr = g_inet_socket_address_get_address(
                G_INET_SOCKET_ADDRESS(client_addr));
            guint16 port = g_inet_socket_address_get_port(
                G_INET_SOCKET_ADDRESS(client_addr));
            gchar *ip_str = g_inet_address_to_string(inet_addr);
            
            g_print("╔════════════════════════════════════════════════════════════╗\n");
            g_print("║ FFmpeg Connection Established                              ║\n");
            g_print("╠════════════════════════════════════════════════════════════╣\n");
            g_print("║ Client IP:   %-45s ║\n", ip_str);
            g_print("║ Client Port: %-45d ║\n", port);
            g_print("║ Server Port: %-45d ║\n", TCP_INPUT_PORT);
            g_print("╚════════════════════════════════════════════════════════════╝\n");
            
            g_free(ip_str);
            g_object_unref(client_addr);
        } else {
            g_print("FFmpeg connected (unable to retrieve client address)\n");
        }

        // Reset EOS flag for new connection
        g_mutex_lock(&data->lock);
        data->tcp_eos = FALSE;
        g_mutex_unlock(&data->lock);

        guint8 buf[4096];

        // Receive data from this client
        while (TRUE) {
            gssize len = g_socket_receive(client,
                                          (gchar *)buf,
                                          sizeof(buf),
                                          NULL,
                                          &error);
            if (len <= 0)
                break;

            GstBuffer *buffer = gst_buffer_new_allocate(NULL, len, NULL);
            gst_buffer_fill(buffer, 0, buf, len);

            if (g_async_queue_length(data->queue) > QUEUE_MAX_BUFFERS) {
                GstBuffer *old = g_async_queue_try_pop(data->queue);
                if (old)
                    gst_buffer_unref(old);
            }
            if (buffer != NULL)
                g_async_queue_push(data->queue, buffer);
        }

        g_print("FFmpeg disconnected → EOS\n");
        g_mutex_lock(&data->lock);
        data->tcp_eos = TRUE;
        g_mutex_unlock(&data->lock);

        // Close this client and wait for next connection
        g_socket_close(client, NULL);
        g_object_unref(client);
    }

    return NULL;
}

/* ---------- APPSRC FEEDER THREAD ---------- */

static gpointer appsrc_feeder_thread(gpointer user_data)
{
    AppData *data = user_data;

    // Wait until media is ready
    g_mutex_lock(&data->lock);
    while (!data->media_ready) {
        g_cond_wait(&data->cond, &data->lock);
    }
    g_mutex_unlock(&data->lock);

    while (TRUE) {
        GstBuffer *buffer = g_async_queue_timeout_pop(data->queue, 100000); // 100ms timeout

        // Get fresh appsrc reference from media
        g_mutex_lock(&data->lock);
        gboolean ready = data->media_ready;
        gboolean eos_sent = data->eos;
        gboolean tcp_disconnected = data->tcp_eos;
        
        // Get appsrc from media if ready
        GstElement *appsrc = NULL;
        if (ready && data->media) {
            GstElement *pipeline = gst_rtsp_media_get_element(data->media);
            if (pipeline) {
                appsrc = gst_bin_get_by_name_recurse_up(GST_BIN(pipeline), "mysrc");
                gst_object_unref(pipeline);
            }
        }
        g_mutex_unlock(&data->lock);

        // If not ready or no appsrc, discard buffer and drain queue
        if (!ready || !appsrc) {
            if (buffer) gst_buffer_unref(buffer);
            if (appsrc) gst_object_unref(appsrc);
            
            // Drain remaining buffers from queue
            while ((buffer = g_async_queue_try_pop(data->queue)) != NULL) {
                gst_buffer_unref(buffer);
            }
            
            // Wait for new media to be ready
            g_mutex_lock(&data->lock);
            while (!data->media_ready) {
                g_cond_wait(&data->cond, &data->lock);
            }
            g_mutex_unlock(&data->lock);
            continue;
        }

        // Check if TCP disconnected and queue is empty
        if (tcp_disconnected && !buffer) {
            if (!eos_sent) {
                g_print("Sending EOS to appsrc\n");
                gst_app_src_end_of_stream(GST_APP_SRC(appsrc));
                g_mutex_lock(&data->lock);
                data->eos = TRUE;
                g_mutex_unlock(&data->lock);
            }
            gst_object_unref(appsrc);
            g_usleep(100000);  // 100ms
            continue;
        }

        if (!buffer) {
            // Timeout, no data available - continue waiting
            gst_object_unref(appsrc);
            continue;
        }

        // Set pushing flag FIRST, then check if still ready (atomic check-and-set)
        g_mutex_lock(&data->lock);
        data->pushing = TRUE;
        
        // Now check if media is still ready
        if (!data->media_ready || !data->media) {
            data->pushing = FALSE;
            g_mutex_unlock(&data->lock);
            gst_buffer_unref(buffer);
            gst_object_unref(appsrc);
            continue;
        }
        g_mutex_unlock(&data->lock);
        
        // Push without holding lock to avoid deadlock
        GstFlowReturn ret = gst_app_src_push_buffer(GST_APP_SRC(appsrc), buffer);
        
        // Clear pushing flag
        g_mutex_lock(&data->lock);
        data->pushing = FALSE;
        g_mutex_unlock(&data->lock);
        
        // Always unref our local reference
        gst_object_unref(appsrc);
        
        if (ret != GST_FLOW_OK) {
            // Note: gst_app_src_push_buffer takes ownership of buffer even on failure
            // Do NOT unref here - it causes double-free
            
            if (ret == GST_FLOW_FLUSHING || ret == GST_FLOW_NOT_LINKED) {
                // Client disconnected - let media_unprepared callback handle cleanup
                g_print("Client disconnected (flow: %d), letting callback handle cleanup...\n", ret);
                // Just sleep briefly and continue - the callback will clean up
                g_usleep(100000);  // 100ms
                continue;
            } else {
                g_warning("Failed to push buffer: %d", ret);
            }
        }
    }

    return NULL;
}
/* ---------- MAIN ---------- */

int main(int argc, char *argv[])
{
    gst_init(&argc, &argv);

    AppData data = {0};
    data.queue = g_async_queue_new();
    g_mutex_init(&data.lock);
    data.tcp_eos = FALSE;    data.pushing = FALSE;    g_cond_init(&data.cond);
    data.media_ready = FALSE;

    GstRTSPServer *server = gst_rtsp_server_new();
    gst_rtsp_server_set_service(server, RTSP_PORT);

    GstRTSPMountPoints *mounts =
        gst_rtsp_server_get_mount_points(server);

    GstRTSPMediaFactory *factory =
        gst_rtsp_media_factory_new();

    gst_rtsp_media_factory_set_launch(factory,
        "( appsrc name=mysrc is-live=true format=time ! "
        "tsdemux name=demux demux. ! queue ! h264parse config-interval=1 ! "
        "rtph264pay name=pay0 pt=96 )");

    gst_rtsp_media_factory_set_shared(factory, TRUE);

    g_signal_connect(factory, "media-configure",
                     G_CALLBACK(media_configure), &data);
    /*g_signal_connect(factory, "media-unprepared",
                     G_CALLBACK(media_unprepared), &data);*/

    gst_rtsp_mount_points_add_factory(mounts, "/stream1", factory);
    g_object_unref(mounts);

    gst_rtsp_server_attach(server, NULL);

    g_print("RTSP server running at rtsp://127.0.0.1:%s/stream1\n", RTSP_PORT);

    g_thread_new("tcp-recv", tcp_receiver_thread, &data);
    g_thread_new("appsrc-feed", appsrc_feeder_thread, &data);

    GMainLoop *loop = g_main_loop_new(NULL, FALSE);
    g_main_loop_run(loop);

    return 0;
}

