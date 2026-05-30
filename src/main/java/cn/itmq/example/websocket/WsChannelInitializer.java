package cn.itmq.example.websocket;

import io.netty.channel.*;
import io.netty.channel.socket.SocketChannel;
import io.netty.handler.codec.http.HttpObjectAggregator;
import io.netty.handler.codec.http.HttpServerCodec;
import io.netty.handler.codec.http.websocketx.PingWebSocketFrame;
import io.netty.handler.codec.http.websocketx.TextWebSocketFrame;
import io.netty.handler.codec.http.websocketx.WebSocketServerProtocolHandler;
import io.netty.handler.timeout.IdleState;
import io.netty.handler.timeout.IdleStateEvent;
import io.netty.handler.timeout.IdleStateHandler;
import io.netty.util.AttributeKey;

import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.TimeUnit;

public class WsChannelInitializer extends ChannelInitializer<SocketChannel> {
    @Override
    protected void initChannel(SocketChannel socketChannel) throws Exception {
        ChannelPipeline pipeline=socketChannel.pipeline();

        // HTTP 编解码与聚合器
        pipeline.addLast(new HttpServerCodec());
        pipeline.addLast(new HttpObjectAggregator(65536));

        // 【心跳核心配置】60秒未读断开防僵尸，20秒未写则主动下发 Ping 帧保活
        pipeline.addLast(new IdleStateHandler(60, 20, 0, TimeUnit.SECONDS));

        // WS 协议握手器，内置自动响应客户端 Ping/Pong 和 Close 帧的功能
        pipeline.addLast(new WebSocketServerProtocolHandler("/ws", null, true, 65536));

        // 自定义业务处理器
        pipeline.addLast(new WsServerHandler());
    }
}
class WsServerHandler extends SimpleChannelInboundHandler<TextWebSocketFrame>{
    public static final ConcurrentHashMap<String, Channel>userChannels=new ConcurrentHashMap<>();
    private static final AttributeKey<String>USER_ID_KEY=AttributeKey.valueOf("userID");

    @Override
    protected void channelRead0(ChannelHandlerContext channelHandlerContext, TextWebSocketFrame msg) throws Exception {
        String text=msg.text();
        Channel channel= channelHandlerContext.channel();
        // 模拟认证流程 (生产环境必须为 JWT/OAuth Token 鉴权)
        if (text.startsWith("AUTH:")) {
            String userId = text.split(":")[1];

            // 【修正：异地登录顶号逻辑】
            // put 方法会返回该 Key 之前绑定的旧 Value (旧连接)
            Channel oldChannel = userChannels.put(userId, channel);
            if (oldChannel != null && oldChannel.isActive()) {
                System.out.println("用户 [" + userId + "] 触发顶号，下发踢出通知并断开旧连接");
                // 发送 KICK 通知，并添加 CLOSE 监听器：等待发完立刻关闭！
                oldChannel.writeAndFlush(new TextWebSocketFrame("KICK: 您已在其他设备登录"))
                        .addListener(ChannelFutureListener.CLOSE);
            }

            // 在当前新连接上打上属性烙印
            channel.attr(USER_ID_KEY).set(userId);
            channel.writeAndFlush(new TextWebSocketFrame("认证成功: " + userId));

        } else {
            // 普通消息处理
            String userId = channel.attr(USER_ID_KEY).get();
            if (userId == null) {
                // 越权防御：未认证的连接发来业务消息，直接掐断
                channelHandlerContext.close();
                return;
            }
            // 正常回显
            channel.writeAndFlush(new TextWebSocketFrame("服务器收到: " + text));
        }
    }
    @Override
    public void userEventTriggered(ChannelHandlerContext ctx, Object evt) throws Exception {
        if (evt instanceof IdleStateEvent) {
            IdleStateEvent event = (IdleStateEvent) evt;

            if (event.state() == IdleState.READER_IDLE) {
                // 60 秒未收到客户端任何数据，判定为死连接，直接挥刀
                System.out.println("WS 读超时，强制清理僵尸连接: " + ctx.channel().id());
                ctx.close();
            } else if (event.state() == IdleState.WRITER_IDLE) {
                // 20 秒未向客户端写入数据，主动下发 Ping 帧维持中间网络节点活跃
                // Netty 底层会自动将 PingWebSocketFrame 编码为 0x9 控制帧
                ctx.writeAndFlush(new PingWebSocketFrame()).addListener(ChannelFutureListener.CLOSE_ON_FAILURE);
            }
        } else {
            super.userEventTriggered(ctx, evt);
        }
    }

    @Override
    public void handlerRemoved(ChannelHandlerContext ctx) {
        // 当连接断开（或被主动踢下线时），Netty 会回调此方法
        String userId = ctx.channel().attr(USER_ID_KEY).get();
        if (userId != null) {
            // 【致命 Bug 终极修复：防御式删除】
            // 绝不能无脑 remove(userId)，因为如果是顶号触发的关闭，Map 里已经是新连接了！
            // 使用 remove(key, value)，仅当 Map 中的当前 Channel 就是准备死掉的 Channel 时，才执行移除！
            userChannels.remove(userId, ctx.channel());
        }
    }

    // 供外部 Spring Boot 调用的统一安全推送入口
    public static void sendToUser(String userId, String message) {
        Channel channel = userChannels.get(userId);
        if (channel != null && channel.isActive()) {
            // 黄金法则：把写操作掷回对应的 EventLoop 线程中执行
            channel.eventLoop().execute(() -> {
                // 异步任务排队期间连接可能已经断开，必须二次确认
                if (channel.isActive()) {
                    channel.writeAndFlush(new TextWebSocketFrame(message))
                            .addListener(ChannelFutureListener.CLOSE_ON_FAILURE);
                }
            });
        }
    }
}