/*
 * JBoss, Home of Professional Open Source.
 * Copyright 2014 Red Hat, Inc., and individual contributors
 * as indicated by the @author tags.
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 *  Unless required by applicable law or agreed to in writing, software
 *  distributed under the License is distributed on an "AS IS" BASIS,
 *  WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 *  See the License for the specific language governing permissions and
 *  limitations under the License.
 */
package io.undertow.websockets.core.protocol;

import io.netty.buffer.Unpooled;
import io.undertow.testutils.DefaultServer;
import io.undertow.testutils.HttpOneOnly;
import io.undertow.util.NetworkUtils;
import io.undertow.websockets.WebSocketConnectionCallback;
import io.undertow.websockets.WebSocketProtocolHandshakeHandler;
import io.undertow.websockets.core.AbstractReceiveListener;
import io.undertow.websockets.core.BufferedBinaryMessage;
import io.undertow.websockets.core.BufferedTextMessage;
import io.undertow.websockets.core.CloseMessage;
import io.undertow.websockets.core.StreamSourceFrameChannel;
import io.undertow.websockets.core.WebSocketCallback;
import io.undertow.websockets.core.WebSocketChannel;
import io.undertow.websockets.core.WebSocketMessages;
import io.undertow.websockets.core.WebSockets;
import io.undertow.websockets.spi.WebSocketHttpExchange;
import io.undertow.websockets.utils.FrameChecker;
import io.undertow.websockets.utils.WebSocketTestClient;
import io.netty.handler.codec.http.websocketx.BinaryWebSocketFrame;
import io.netty.handler.codec.http.websocketx.CloseWebSocketFrame;
import io.netty.handler.codec.http.websocketx.TextWebSocketFrame;
import io.netty.handler.codec.http.websocketx.WebSocketVersion;
import io.netty.util.CharsetUtil;
import org.junit.Assert;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.xnio.FutureResult;
import org.xnio.Pooled;

import java.io.DataInputStream;
import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.net.Socket;
import java.net.URI;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.util.Base64;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;

/**
 * @author <a href="mailto:nmaurer@redhat.com">Norman Maurer</a>
 */
@RunWith(DefaultServer.class)
@HttpOneOnly
public class AbstractWebSocketServerTest {

    @Test
    public void testText() throws Exception {
        if (getVersion() == WebSocketVersion.V00) {
            // ignore 00 tests for now
            return;
        }
        final AtomicBoolean connected = new AtomicBoolean(false);
        DefaultServer.setRootHandler(new WebSocketProtocolHandshakeHandler(new WebSocketConnectionCallback() {
            @Override
            public void onConnect(final WebSocketHttpExchange exchange, final WebSocketChannel channel) {
                connected.set(true);
                channel.getReceiveSetter().set(new AbstractReceiveListener() {
                    @Override
                    protected void onFullTextMessage(WebSocketChannel channel, BufferedTextMessage message) throws IOException {
                        String string = message.getData();

                        if (string.equals("hello")) {
                            WebSockets.sendText("world", channel, null);
                        } else {
                            WebSockets.sendText(string, channel, null);
                        }
                    }
                });
                channel.resumeReceives();
            }
        }));

        final FutureResult<?> latch = new FutureResult();
        WebSocketTestClient client = new WebSocketTestClient(getVersion(), new URI("ws://" + NetworkUtils.formatPossibleIpv6Address(DefaultServer.getHostAddress("default")) + ":" + DefaultServer.getHostPort("default") + "/"));
        client.connect();
        client.send(new TextWebSocketFrame(Unpooled.copiedBuffer("hello", CharsetUtil.US_ASCII)), new FrameChecker(TextWebSocketFrame.class, "world".getBytes(CharsetUtil.US_ASCII), latch));
        latch.getIoFuture().get();
        client.destroy();
    }

    @Test
    public void testBinary() throws Exception {
        if (getVersion() == WebSocketVersion.V00) {
            // ignore 00 tests for now
            return;
        }
        final AtomicBoolean connected = new AtomicBoolean(false);
        DefaultServer.setRootHandler(new WebSocketProtocolHandshakeHandler(new WebSocketConnectionCallback() {
            @Override
            public void onConnect(final WebSocketHttpExchange exchange, final WebSocketChannel channel) {
                connected.set(true);
                channel.getReceiveSetter().set(new AbstractReceiveListener() {

                    @Override
                    protected void onFullBinaryMessage(WebSocketChannel channel, BufferedBinaryMessage message) throws IOException {
                        final Pooled<ByteBuffer[]> data = message.getData();
                        WebSockets.sendBinary(data.getResource(), channel, new WebSocketCallback<Void>() {
                            @Override
                            public void complete(WebSocketChannel channel, Void context) {
                                data.close();
                            }

                            @Override
                            public void onError(WebSocketChannel channel, Void context, Throwable throwable) {
                                data.close();
                            }
                        });
                    }
                });
                channel.resumeReceives();
            }
        }));

        final FutureResult latch = new FutureResult();
        final byte[] payload = "payload".getBytes();

        WebSocketTestClient client = new WebSocketTestClient(getVersion(), new URI("ws://" + NetworkUtils.formatPossibleIpv6Address(DefaultServer.getHostAddress("default")) + ":" + DefaultServer.getHostPort("default") + "/"));
        client.connect();
        client.send(new BinaryWebSocketFrame(Unpooled.wrappedBuffer(payload)), new FrameChecker(BinaryWebSocketFrame.class, payload, latch));
        latch.getIoFuture().get();

        client.destroy();
    }

    @Test
    public void testCloseFrame() throws Exception {
        if (getVersion() == WebSocketVersion.V00) {
            // ignore 00 tests for now
            return;
        }
        final AtomicBoolean connected = new AtomicBoolean(false);
        DefaultServer.setRootHandler(new WebSocketProtocolHandshakeHandler(new WebSocketConnectionCallback() {
            @Override
            public void onConnect(final WebSocketHttpExchange exchange, final WebSocketChannel channel) {
                connected.set(true);
                channel.getReceiveSetter().set(new AbstractReceiveListener() {
                    @Override
                    protected void onFullCloseMessage(WebSocketChannel channel, BufferedBinaryMessage message) throws IOException {
                        message.getData().close();
                        channel.sendClose();
                    }
                });
                channel.resumeReceives();
            }
        }));

        final AtomicBoolean receivedResponse = new AtomicBoolean(false);

        final FutureResult latch = new FutureResult();
        WebSocketTestClient client = new WebSocketTestClient(getVersion(), new URI("ws://" + NetworkUtils.formatPossibleIpv6Address(DefaultServer.getHostAddress("default")) + ":" + DefaultServer.getHostPort("default") + "/"));
        client.connect();
        client.send(new CloseWebSocketFrame(), new FrameChecker(CloseWebSocketFrame.class, new byte[0], latch));
        latch.getIoFuture().get();
        Assert.assertFalse(receivedResponse.get());
        client.destroy();
    }

    @Test
    public void testCloseOnPeerGone() throws Exception {
        if (getVersion() == WebSocketVersion.V00) {
            // ignore 00 tests for now
            return;
        }
        final AtomicBoolean connected = new AtomicBoolean(false);
        final FutureResult<CloseMessage> latch = new FutureResult();
        DefaultServer.setRootHandler(new WebSocketProtocolHandshakeHandler(new WebSocketConnectionCallback() {
            @Override
            public void onConnect(final WebSocketHttpExchange exchange, final WebSocketChannel channel) {
                connected.set(true);
                channel.getReceiveSetter().set(new AbstractReceiveListener() {

                    @Override
                    protected void onFullTextMessage(WebSocketChannel channel, BufferedTextMessage message) {
                        Assert.fail();
                    }

                    @Override
                    protected void onCloseMessage(CloseMessage msg, WebSocketChannel channel) {
                        latch.setResult(msg);
                    }

                    @Override
                    protected void onError(WebSocketChannel channel, Throwable t) {
                        Assert.fail();
                    }
                });
                channel.resumeReceives();
            }
        }));

        WebSocketTestClient client = new WebSocketTestClient(getVersion(),
                new URI("ws://" + NetworkUtils.formatPossibleIpv6Address(DefaultServer.getHostAddress("default")) + ":"
                        + DefaultServer.getHostPort("default") + "/"));
        client.connect();
        client.destroy(true);
        latch.getIoFuture().await(5000, TimeUnit.MILLISECONDS);
        final CloseMessage msg = latch.getIoFuture().get();
        Assert.assertNotNull(msg);
        Assert.assertEquals(WebSocketMessages.MESSAGES.messageCloseWebSocket(), msg.getReason());
    }

    /**
     * Verifies that an oversized inbound text frame causes the server to close the connection
     * with status code {@link CloseMessage#MSG_TOO_BIG} (1009).
     *
     * <p>The frame header is sent first, without payload bytes. The server receive path signals
     * after {@code BufferedTextMessage.read()} returns from registering its asynchronous read
     * listener, so bytes written afterwards flow through the inner listener. Those bytes must
     * still be counted against the configured limit; otherwise the cap is silently bypassed and
     * the entire payload is buffered.
     */
    @Test
    public void testTextMessageExceedsMaxBufferSize() throws Exception {
        if (getVersion() == WebSocketVersion.V00) {
            // V00 (Hixie-76) uses a different framing scheme entirely - no opcodes, no
            // masking, text framed as 0x00 ... 0xFF. The raw-byte helpers below speak RFC 6455
            // framing (v07+), so this test does not apply to V00.
            return;
        }
        final int maxTextBufferSize = 1024;
        final int payloadSize = 4 * 1024;
        final CountDownLatch asyncReadRegistered = new CountDownLatch(1);

        DefaultServer.setRootHandler(new WebSocketProtocolHandshakeHandler(new WebSocketConnectionCallback() {
            @Override
            public void onConnect(WebSocketHttpExchange exchange, WebSocketChannel channel) {
                channel.getReceiveSetter().set(new AbstractReceiveListener() {
                    @Override
                    protected long getMaxTextBufferSize() {
                        return maxTextBufferSize;
                    }

                    @Override
                    protected void onText(WebSocketChannel webSocketChannel, StreamSourceFrameChannel messageChannel)
                            throws IOException {
                        final BufferedTextMessage message = new BufferedTextMessage(maxTextBufferSize, true);
                        message.read(messageChannel, new WebSocketCallback<BufferedTextMessage>() {
                            @Override
                            public void complete(WebSocketChannel ch, BufferedTextMessage context) {
                                Assert.fail("oversized text message was buffered to completion, length="
                                        + context.getData().length());
                            }

                            @Override
                            public void onError(WebSocketChannel ch, BufferedTextMessage context, Throwable throwable) {
                                handleReadError(ch, throwable);
                            }
                        });
                        asyncReadRegistered.countDown();
                    }

                    private void handleReadError(WebSocketChannel channel, Throwable throwable) {
                        onError(channel, throwable);
                    }
                });
                channel.resumeReceives();
            }
        }));

        try (Socket socket = openRawWebSocket(getVersion())) {
            OutputStream out = socket.getOutputStream();
            writeDataFrameHeader(out, OPCODE_TEXT, payloadSize);
            out.flush();

            Assert.assertTrue("server did not register the asynchronous text read listener",
                    asyncReadRegistered.await(5, TimeUnit.SECONDS));

            try {
                out.write(new byte[payloadSize]);
                out.flush();
            } catch (IOException ignored) {
                // The server may close mid-stream once it detects the overflow.
            }

            int closeCode = readServerCloseCode(socket.getInputStream());
            Assert.assertEquals("server should close with MSG_TOO_BIG when text buffer overflows",
                    CloseMessage.MSG_TOO_BIG, closeCode);
        }
    }

    // --- Helpers for raw-socket WebSocket (RFC 6455) handshake and framing ---
    //
    // The shared WebSocketTestClient is a Netty-based client that sends each WebSocket frame
    // in a single write. To exercise the server-side asynchronous read path we need to control
    // the gap between the frame header and the payload at the byte level, which the Netty
    // client does not expose. These helpers do the bare minimum: HTTP upgrade handshake, then
    // raw bytes on a java.net.Socket.

    private static final int OPCODE_TEXT = 0x1;
    private static final int OPCODE_CLOSE = 0x8;
    private static final String WEBSOCKET_GUID = "258EAFA5-E914-47DA-95CA-C5AB0DC85B11";

    private static Socket openRawWebSocket(WebSocketVersion version) throws IOException {
        String host = DefaultServer.getHostAddress("default");
        int port = DefaultServer.getHostPort("default");
        Socket socket = new Socket(host, port);
        socket.setTcpNoDelay(true);
        socket.setSoTimeout(5000);
        try {
            String key = Base64.getEncoder().encodeToString("0123456789abcdef".getBytes(StandardCharsets.UTF_8));
            String request = "GET / HTTP/1.1\r\n"
                    + "Host: " + host + ":" + port + "\r\n"
                    + "Upgrade: websocket\r\n"
                    + "Connection: Upgrade\r\n"
                    + "Sec-WebSocket-Key: " + key + "\r\n"
                    + "Sec-WebSocket-Version: " + version.toHttpHeaderValue() + "\r\n"
                    + "\r\n";
            socket.getOutputStream().write(request.getBytes(StandardCharsets.US_ASCII));
            socket.getOutputStream().flush();

            String response = readHttpResponseHead(socket.getInputStream());
            if (!response.startsWith("HTTP/1.1 101")) {
                throw new IOException("Unexpected handshake response: " + response);
            }
            String expectedAccept = computeWebSocketAccept(key);
            if (!response.toLowerCase().contains("sec-websocket-accept: " + expectedAccept.toLowerCase())) {
                throw new IOException("Missing or invalid Sec-WebSocket-Accept header: " + response);
            }
            return socket;
        } catch (IOException | RuntimeException e) {
            socket.close();
            throw e;
        }
    }

    private static String readHttpResponseHead(InputStream in) throws IOException {
        StringBuilder builder = new StringBuilder();
        int prev = -1;
        int crlfPairsMatched = 0;
        while (true) {
            int val = in.read();
            if (val == -1) {
                throw new IOException("Connection closed during handshake");
            }
            builder.append((char) val);
            if (prev == '\r' && val == '\n') {
                if (++crlfPairsMatched == 2) {
                    return builder.toString();
                }
            } else if (val != '\r') {
                crlfPairsMatched = 0;
            }
            prev = val;
        }
    }

    private static String computeWebSocketAccept(String clientKey) {
        try {
            MessageDigest sha1 = MessageDigest.getInstance("SHA-1");
            byte[] digest = sha1.digest((clientKey + WEBSOCKET_GUID).getBytes(StandardCharsets.US_ASCII));
            return Base64.getEncoder().encodeToString(digest);
        } catch (Exception e) {
            throw new RuntimeException(e);
        }
    }

    /**
     * Writes a client-to-server WebSocket data frame header with FIN set, the minimal payload
     * length encoding and a zero mask. The caller streams exactly {@code payloadSize} bytes of
     * payload afterwards; because the mask is zero, payload bytes on the wire equal the unmasked
     * bytes.
     */
    private static void writeDataFrameHeader(OutputStream out, int opcode, int payloadSize) throws IOException {
        ByteBuffer header = ByteBuffer.allocate(2 + 8 + 4);
        header.put((byte) (0x80 | (opcode & 0x0F))); // FIN + opcode
        if (payloadSize <= 125) {
            header.put((byte) (0x80 | payloadSize));
        } else if (payloadSize <= 0xFFFF) {
            header.put((byte) (0x80 | 126));
            header.putShort((short) payloadSize);
        } else {
            header.put((byte) (0x80 | 127));
            header.putLong(payloadSize);
        }
        header.put(new byte[] {0, 0, 0, 0}); // zero mask
        out.write(header.array(), 0, header.position());
    }

    /** Reads inbound frames until a close frame arrives, then returns the close status code. */
    private static int readServerCloseCode(InputStream in) throws IOException {
        DataInputStream input = new DataInputStream(in);
        while (true) {
            int b1;
            try {
                b1 = input.readUnsignedByte();
            } catch (IOException e) {
                throw new IOException("Connection closed before close frame was received", e);
            }
            int opcode = b1 & 0x0F;
            int b2 = input.readUnsignedByte();
            int len = b2 & 0x7F;
            long payloadLen;
            if (len == 126) {
                payloadLen = input.readUnsignedShort();
            } else if (len == 127) {
                payloadLen = input.readLong();
            } else {
                payloadLen = len;
            }

            if (opcode == OPCODE_CLOSE) {
                if (payloadLen < 2) {
                    throw new IOException("Close frame missing status code");
                }
                int code = input.readUnsignedShort();
                skipFully(input, payloadLen - 2);
                return code;
            }
            skipFully(input, payloadLen);
        }
    }

    private static void skipFully(DataInputStream input, long n) throws IOException {
        long remaining = n;
        while (remaining > 0) {
            long skipped = input.skip(remaining);
            if (skipped <= 0) {
                throw new IOException("Stream closed while skipping frame payload");
            }
            remaining -= skipped;
        }
    }

    protected WebSocketVersion getVersion() {
        return WebSocketVersion.V00;
    }
}
