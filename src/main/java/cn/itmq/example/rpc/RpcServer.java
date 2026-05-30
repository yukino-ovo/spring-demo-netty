package cn.itmq.example.rpc;

import io.netty.bootstrap.ServerBootstrap;
import io.netty.buffer.ByteBufAllocator;
import io.netty.buffer.PooledByteBufAllocator;
import io.netty.channel.*;
import io.netty.channel.nio.NioEventLoopGroup;
import io.netty.channel.socket.SocketChannel;
import io.netty.channel.socket.nio.NioServerSocketChannel;
import io.netty.handler.codec.DecoderException;
import io.netty.handler.codec.LengthFieldBasedFrameDecoder;
import io.netty.handler.codec.LengthFieldPrepender;
import io.netty.handler.codec.http.HttpExpectationFailedEvent;
import io.netty.handler.codec.string.StringDecoder;
import io.netty.handler.codec.string.StringEncoder;
import io.netty.handler.timeout.IdleStateEvent;
import io.netty.handler.timeout.IdleStateHandler;
import io.netty.util.CharsetUtil;

import javax.swing.plaf.nimbus.NimbusStyle;
import java.io.IOException;
import java.util.concurrent.*;
import java.util.function.BooleanSupplier;

public class RpcServer {
    public static void main(String[] args) {
        //Boss线程组，负责管理新的连接，1个线程就够用了
        EventLoopGroup bossGroup=new NioEventLoopGroup(1);
        //Worker线程组：负责具体连接的io的读写操作。不写数量就是cpu核心数*2
        EventLoopGroup workerGroup=new NioEventLoopGroup();

        try{
            //netty启动的核心类，复杂组装所有的组件启动
            ServerBootstrap b=new ServerBootstrap();
            //组装线程组
            b.group(bossGroup,workerGroup)
                    //使用nio模式
                    .channel(NioServerSocketChannel.class)
                    //开启tcp底层心跳机制
                    .childOption(ChannelOption.SO_KEEPALIVE,true)
                    //降低延迟
                    .childOption(ChannelOption.TCP_NODELAY,true)
                    //降低gc
                    .childOption(ChannelOption.ALLOCATOR, PooledByteBufAllocator.DEFAULT)
                    //开始给请求安排流水线处理，每个都会进入此处初始化
                    .childHandler(new ChannelInitializer<SocketChannel>() {
                        @Override
                        protected void initChannel(SocketChannel socketChannel) throws Exception {
                            //管道，也就是所谓的流水线。此处的主要目的就是给流水线增加核心处理器
                            ChannelPipeline pipeline=socketChannel.pipeline();
                            // 1. 读写空闲检测：300秒没有读写动作，触发 IdleStateEvent 抛给后续 Handler
                            pipeline.addLast(new IdleStateHandler(300, 300, 0, TimeUnit.SECONDS));
                            //发送的时候添加上长度标识，接受跳过就可以了。
                            // 2. 防粘包/拆包解码器：最大帧65536字节，长度字段占据前4个字节，自动跳过长度头
                            pipeline.addLast(new LengthFieldBasedFrameDecoder(65536, 0, 4, 0, 4));
                            // 3. 长度字段附加器：发包时自动在报文前加上4字节的长度标识
                            pipeline.addLast(new LengthFieldPrepender(4));

                            // 4. 字符串编解码器：生产中应替换为 Protobuf / Kryo / Hessian 等高效二进制序列化方案
                            pipeline.addLast(new StringDecoder(CharsetUtil.UTF_8));
                            pipeline.addLast(new StringEncoder(CharsetUtil.UTF_8));

                            // 5. 自定义核心业务处理器
                            pipeline.addLast(new RpcServerHandler());
                        }
                    });
            ChannelFuture f=b.bind(8080).sync();
            System.out.println("rpc running port=8080");
            f.channel().closeFuture().sync();
        } catch (InterruptedException e) {
            throw new RuntimeException(e);
        } finally {
            workerGroup.shutdownGracefully();
            bossGroup.shutdownGracefully();
        }
    }
}
class RpcServerHandler extends SimpleChannelInboundHandler<String>{
    //业务专用线程池，不让io线程执行耗时的任务。io线程指的就是worker线程。
    private static final ThreadPoolExecutor BUSINESS_POOL=new ThreadPoolExecutor(
            16,32,60L,TimeUnit.SECONDS,
            new ArrayBlockingQueue<>(10000),
            new ThreadPoolExecutor.AbortPolicy()
    );
    @Override
    protected void channelRead0(ChannelHandlerContext channelHandlerContext, String s) throws Exception {
        try{
            BUSINESS_POOL.execute(()->{
                try{
                    String response="rpc 任务处理完成：["+s+"]";
                    channelHandlerContext.writeAndFlush(response).addListener(ChannelFutureListener.CLOSE_ON_FAILURE);
                }catch (Exception e){
                    System.out.println("异常发生"+e.getMessage());
                }
            });
        }catch (RejectedExecutionException e){
            System.err.println("业务线程池已满，触发 RPC 限流降级");
            channelHandlerContext.writeAndFlush("ERROR: Server Busy").addListener(ChannelFutureListener.CLOSE_ON_FAILURE);
        }
    }
    @Override
    public void userEventTriggered(ChannelHandlerContext ctx, Object evt) throws Exception {
        // 捕获 IdleStateHandler 抛出的事件
        if (evt instanceof IdleStateEvent) {
            System.out.println("RPC 连接长时间闲置，主动断开以释放 FD 资源: " + ctx.channel().id());
            ctx.close(); // 斩断僵尸连接
        } else {
            // 如果不是空闲事件，继续向后传递
            super.userEventTriggered(ctx, evt);
        }
    }

    @Override
    public void exceptionCaught(ChannelHandlerContext ctx, Throwable cause) {
        // 【异常细分】区分是否是可恢复的错误
        if (cause instanceof IOException) {
            // IO 异常（如客户端强退 Conn reset by peer），无须过多抢救，直接关闭
            System.err.println("网络 IO 异常断开: " + cause.getMessage());
        } else if (cause instanceof DecoderException) {
            // 报文解码异常（如遇到恶意攻击发乱码），记录后断开
            System.err.println("非法协议报文攻击，解码失败: " + cause.getMessage());
        } else {
            // 其他未知异常
            System.err.println("RPC 通道发生未知异常: " + cause.getMessage());
        }
        ctx.close();
    }
}
