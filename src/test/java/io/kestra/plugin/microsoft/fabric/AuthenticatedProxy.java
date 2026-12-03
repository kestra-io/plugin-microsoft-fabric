package io.kestra.plugin.microsoft.fabric;

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.net.InetAddress;
import java.net.ServerSocket;
import java.net.Socket;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Base64;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.CopyOnWriteArrayList;

/**
 * In-process forward proxy bound to localhost: answers 407 until it receives the expected Basic
 * Proxy-Authorization, forwards authenticated plain-HTTP requests and refuses CONNECT tunnels.
 */
public class AuthenticatedProxy implements AutoCloseable {

    private static final Set<String> HOP_HEADERS = Set.of("host", "content-length", "connection", "proxy-authorization", "proxy-connection", "expect", "upgrade", "http2-settings", "transfer-encoding");

    private final ServerSocket server;
    private final String expectedAuthorization;
    private final HttpClient upstream = HttpClient.newHttpClient();
    private final List<String> authenticated = new CopyOnWriteArrayList<>();
    private final List<String> challenged = new CopyOnWriteArrayList<>();

    public AuthenticatedProxy(String username, String password) throws IOException {
        this.expectedAuthorization = "Basic " + Base64.getEncoder()
            .encodeToString((username + ":" + password).getBytes(StandardCharsets.UTF_8));
        this.server = new ServerSocket(0, 50, InetAddress.getLoopbackAddress());
        Thread.ofVirtual().name("test-proxy-accept").start(this::acceptLoop);
    }

    public int port() {
        return server.getLocalPort();
    }

    /** "METHOD target" of every request that carried the right credentials. */
    public List<String> authenticatedRequests() {
        return authenticated;
    }

    /** "METHOD target" of every request answered with 407. */
    public List<String> challengedRequests() {
        return challenged;
    }

    @Override
    public void close() throws IOException {
        server.close();
    }

    private void acceptLoop() {
        while (!server.isClosed()) {
            try {
                var socket = server.accept();
                Thread.ofVirtual().name("test-proxy-conn").start(() -> handle(socket));
            } catch (IOException e) {
                return;
            }
        }
    }

    private void handle(Socket socket) {
        try (socket) {
            var in = socket.getInputStream();
            var out = socket.getOutputStream();
            var rejectedConnect = false;
            while (true) {
                if (rejectedConnect) {
                    // like Squid: the client starts TLS on the rejected tunnel and gets an HTML error page back
                    in.read(new byte[8192]);
                    var page = "<html><body><h1>400 Bad Request</h1></body></html>".getBytes(StandardCharsets.UTF_8);
                    write(out, 400, "Bad Request", List.of("Content-Type: text/html", "Connection: close"), page);
                    return;
                }

                var requestLine = readLine(in);
                if (requestLine == null || requestLine.isBlank()) {
                    return;
                }

                var headers = new LinkedHashMap<String, String>();
                String line;
                while ((line = readLine(in)) != null && !line.isEmpty()) {
                    var idx = line.indexOf(':');
                    headers.put(line.substring(0, idx).trim().toLowerCase(Locale.ROOT), line.substring(idx + 1).trim());
                }
                var length = Integer.parseInt(headers.getOrDefault("content-length", "0"));
                var body = in.readNBytes(length);

                var parts = requestLine.split(" ");
                var label = parts[0] + " " + parts[1];

                if (!expectedAuthorization.equals(headers.get("proxy-authorization"))) {
                    challenged.add(label);
                    write(out, 407, "Proxy Authentication Required", List.of("Proxy-Authenticate: Basic realm=\"test\""), new byte[0]);
                    rejectedConnect = "CONNECT".equals(parts[0]);
                    continue;
                }

                authenticated.add(label);
                if ("CONNECT".equals(parts[0])) {
                    write(out, 403, "Forbidden", List.of(), new byte[0]);
                    continue;
                }
                forward(out, parts[0], parts[1], headers, body);
            }
        } catch (Exception ignored) {
            // connection torn down by the client
        }
    }

    private void forward(OutputStream out, String method, String target, Map<String, String> headers, byte[] body) throws Exception {
        var builder = HttpRequest.newBuilder(URI.create(target))
            .method(method, body.length == 0 ? HttpRequest.BodyPublishers.noBody() : HttpRequest.BodyPublishers.ofByteArray(body));
        headers.forEach((name, value) -> {
            if (!HOP_HEADERS.contains(name)) {
                builder.header(name, value);
            }
        });

        var response = upstream.send(builder.build(), HttpResponse.BodyHandlers.ofByteArray());
        var responseHeaders = new ArrayList<String>();
        response.headers().firstValue("Content-Type").ifPresent(v -> responseHeaders.add("Content-Type: " + v));
        response.headers().firstValue("Location").ifPresent(v -> responseHeaders.add("Location: " + v));
        write(out, response.statusCode(), "Proxied", responseHeaders, response.body());
    }

    private static void write(OutputStream out, int status, String reason, List<String> headers, byte[] body) throws IOException {
        var head = new StringBuilder("HTTP/1.1 ").append(status).append(' ').append(reason).append("\r\n");
        headers.forEach(h -> head.append(h).append("\r\n"));
        head.append("Content-Length: ").append(body.length).append("\r\n\r\n");
        out.write(head.toString().getBytes(StandardCharsets.UTF_8));
        out.write(body);
        out.flush();
    }

    private static String readLine(InputStream in) throws IOException {
        var buffer = new ByteArrayOutputStream();
        int b;
        while ((b = in.read()) != -1) {
            if (b == '\n') {
                break;
            }
            if (b != '\r') {
                buffer.write(b);
            }
        }
        return b == -1 && buffer.size() == 0 ? null : buffer.toString(StandardCharsets.UTF_8);
    }
}
