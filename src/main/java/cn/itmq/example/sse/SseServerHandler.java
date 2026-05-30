package cn.itmq.example.sse;

import io.netty.buffer.ByteBuf;
import io.netty.buffer.Unpooled;
import io.netty.channel.Channel;
import io.netty.channel.ChannelFutureListener;
import io.netty.channel.ChannelHandlerContext;
import io.netty.channel.SimpleChannelInboundHandler;
import io.netty.handler.codec.http.*;
import io.netty.util.AttributeKey;
import io.netty.util.CharsetUtil;
import io.netty.util.ReferenceCountUtil;

import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.TimeUnit;

public class SseServerHandler extends SimpleChannelInboundHandler<FullHttpRequest> {
    public static final ConcurrentHashMap<String, Channel>sseChannels=new ConcurrentHashMap<>();
    private static final AttributeKey<String>CONN_ID_KEY=AttributeKey.valueOf("connect_id");
    // 【核心修复 1】为心跳定时任务分配 AttributeKey，以便在连接断开时精准取消
    private static final AttributeKey<ScheduledFuture<?>> HEARTBEAT_FUTURE_KEY = AttributeKey.valueOf("heartbeatFuture");
    @Override
    protected void channelRead0(ChannelHandlerContext ctx, FullHttpRequest req) throws Exception {
        if ("/sse".equals(req.uri())) {

            // 1. 跨域 OPTIONS 预检请求放行
            if (HttpMethod.OPTIONS.equals(req.method())) {
                HttpResponse res = new DefaultHttpResponse(HttpVersion.HTTP_1_1, HttpResponseStatus.OK);
                res.headers().set(HttpHeaderNames.ACCESS_CONTROL_ALLOW_ORIGIN, "*");
                res.headers().set(HttpHeaderNames.ACCESS_CONTROL_ALLOW_METHODS, "GET, OPTIONS");
                res.headers().set(HttpHeaderNames.ACCESS_CONTROL_ALLOW_HEADERS, "Content-Type");
                ctx.writeAndFlush(res).addListener(ChannelFutureListener.CLOSE);
                return;
            }

            // 2. 严格动词约束
            if (!HttpMethod.GET.equals(req.method())) {
                HttpResponse res = new DefaultHttpResponse(HttpVersion.HTTP_1_1, HttpResponseStatus.METHOD_NOT_ALLOWED);
                ctx.writeAndFlush(res).addListener(ChannelFutureListener.CLOSE);
                return;
            }

            // 3. 构造标准 SSE 响应头 (Chunked 是流式推送的灵魂)
            HttpResponse response = new DefaultHttpResponse(HttpVersion.HTTP_1_1, HttpResponseStatus.OK);
            response.headers().set(HttpHeaderNames.CONTENT_TYPE, "text/event-stream; charset=UTF-8");
            response.headers().set(HttpHeaderNames.CACHE_CONTROL, "no-cache");
            response.headers().set(HttpHeaderNames.CONNECTION, HttpHeaderValues.KEEP_ALIVE);
            response.headers().set(HttpHeaderNames.TRANSFER_ENCODING, HttpHeaderValues.CHUNKED);
            response.headers().set(HttpHeaderNames.ACCESS_CONTROL_ALLOW_ORIGIN, "*");
            ctx.writeAndFlush(response);

            // 4. 注册连接映射表
            String connId = ctx.channel().id().asShortText();
            ctx.channel().attr(CONN_ID_KEY).set(connId);
            sseChannels.put(connId, ctx.channel());

            // 5. 【核心修复】启动心跳定时器，并将其引用保存到 Channel 属性中
            ScheduledFuture<?> heartbeatTask = ctx.executor().scheduleAtFixedRate(() -> {
                if (!ctx.channel().isActive()) {
                    return; // 活跃度双重校验
                }

                ByteBuf buf = Unpooled.copiedBuffer(": heartbeat\n\n", CharsetUtil.UTF_8);
                DefaultHttpContent content = new DefaultHttpContent(buf);

                // 【核心修复 2】心跳同样需要防泄漏监听器，绝不能只用 CLOSE_ON_FAILURE
                ctx.writeAndFlush(content).addListener(future -> {
                    if (!future.isSuccess()) {
                        System.err.println("SSE 心跳写入失败，回收内存并断链");
                        ReferenceCountUtil.release(content);
                        ctx.close();
                    }
                });
            }, 15, 15, TimeUnit.SECONDS);

            // 绑定到 Channel，防止任务游离成为野指针
            ctx.channel().attr(HEARTBEAT_FUTURE_KEY).set(heartbeatTask);

            // 通知前端连接建立
            pushSseEvent(connId, "connection_established", "SSE 信道初始化完毕");

        } else {
            // 非目标 URI，引用计数 +1 后放行给下一个 Handler
            ctx.fireChannelRead(req.retain());
        }
    }

    /**
     * 外部系统调用的推送 API (支持 Event Type 规范)
     */
    public static void pushSseEvent(String connId, String eventName, String dataMsg) {
        Channel channel = sseChannels.get(connId);
        if (channel == null || !channel.isActive()) {
            return;
        }

        channel.eventLoop().execute(() -> {
            // 分配前存活校验
            if (!channel.isActive()) {
                return;
            }

            StringBuilder sb = new StringBuilder();
            if (eventName != null && !eventName.isEmpty()) {
                sb.append("event: ").append(eventName).append("\n");
            }
            sb.append("data: ").append(dataMsg).append("\n\n");

            ByteBuf buf = Unpooled.copiedBuffer(sb.toString(), CharsetUtil.UTF_8);
            DefaultHttpContent content = new DefaultHttpContent(buf);

            // 写入失败必须手动 release 堆外内存
            channel.writeAndFlush(content).addListener(future -> {
                if (!future.isSuccess()) {
                    System.err.println("SSE 推送落败，强制主动回收堆外内存！");
                    ReferenceCountUtil.release(content);
                    channel.close();
                }
            });
        });
    }

    @Override
    public void handlerRemoved(ChannelHandlerContext ctx) {
        Channel channel = ctx.channel();

        // 1. 清理连接映射
        String connId = channel.attr(CONN_ID_KEY).get();
        if (connId != null) {
            sseChannels.remove(connId);
        }

        // 2. 【核心修复 1】拔除定时器炸弹，彻底释放对 ChannelHandlerContext 的强引用
        ScheduledFuture<?> future = channel.attr(HEARTBEAT_FUTURE_KEY).get();
        if (future != null && !future.isCancelled()) {
            // 传 false 表示允许当前正在执行的心跳任务执行完毕，但不调度下一次
            future.cancel(false);
        }
    }
}
