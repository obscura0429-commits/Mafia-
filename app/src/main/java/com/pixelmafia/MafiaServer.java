package com.pixelmafia;

import java.io.*;
import java.net.*;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.util.*;
import java.util.concurrent.*;

/** Встроенный сервер: раздаёт игру по HTTP и пересылает сообщения между телефонами (WebSocket). Только JDK. */
public class MafiaServer {
    public interface Page { byte[] get() throws IOException; default byte[] cover() throws IOException { return null; } }
    private static final String GUID = "258EAFA5-E914-47DA-95CA-C5AB0DC85B11";
    private static final int DISC = 41234;
    private final int port; private final Page page;
    private ServerSocket ss; private DatagramSocket lis; private volatile boolean run;
    private final Map<String, Room> rooms = new ConcurrentHashMap<>();
    private final Set<Client> clients = ConcurrentHashMap.newKeySet();
    private final Map<String, Long> found = new ConcurrentHashMap<>();
    private int nid = 0;

    static class Room { Client host; volatile String info; final Map<Integer, Client> peers = new ConcurrentHashMap<>(); int pc; }

    class Client {
        final Socket sk; final InputStream in; final OutputStream out; String role, room; int pid;
        Client(Socket s, InputStream i) throws IOException { sk = s; in = i; out = s.getOutputStream(); }
        synchronized void raw(byte[] b) { try { out.write(b); out.flush(); } catch (IOException e) { close(); } }
        void send(String json) {
            byte[] b = json.getBytes(StandardCharsets.UTF_8); ByteArrayOutputStream h = new ByteArrayOutputStream(); int n = b.length;
            h.write(0x81);
            if (n < 126) h.write(n); else if (n < 65536) { h.write(126); h.write(n >> 8); h.write(n & 255); }
            else { h.write(127); for (int i = 0; i < 4; i++) h.write(0); h.write(n >>> 24); h.write((n >> 16) & 255); h.write((n >> 8) & 255); h.write(n & 255); }
            h.write(b, 0, b.length); raw(h.toByteArray());
        }
        void close() { try { sk.close(); } catch (Exception e) { } }
    }

    public MafiaServer(int port, Page page) { this.port = port; this.page = page; }

    public void start() throws IOException {
        ss = new ServerSocket(); ss.setReuseAddress(true); ss.bind(new InetSocketAddress(port)); run = true;
        Thread t = new Thread(() -> { while (run) { try { final Socket s = ss.accept(); Thread h = new Thread(() -> handle(s)); h.setDaemon(true); h.start(); } catch (IOException e) { if (!run) break; } } });
        t.setDaemon(true); t.start(); discovery();
    }

    public void stop() {
        run = false;
        try { ss.close(); } catch (Exception e) { }
        try { if (lis != null) lis.close(); } catch (Exception e) { }
        for (Client c : clients) c.close();
    }

    /** Список «ip:порт» серверов, найденных по UDP-маячку в сети. */
    public String[] hosts() {
        long now = System.currentTimeMillis(); List<String> r = new ArrayList<>();
        for (Map.Entry<String, Long> e : found.entrySet()) { if (now - e.getValue() > 8000) found.remove(e.getKey()); else r.add(e.getKey()); }
        return r.toArray(new String[0]);
    }

    private void discovery() {
        Thread b = new Thread(() -> {
            try (DatagramSocket s = new DatagramSocket()) {
                s.setBroadcast(true); byte[] msg = ("PXMAFIA:" + port).getBytes();
                while (run) {
                    if (!rooms.isEmpty()) {
                        Set<String> to = new LinkedHashSet<>(); to.add("255.255.255.255");
                        try { for (NetworkInterface ni : Collections.list(NetworkInterface.getNetworkInterfaces()))
                            for (InterfaceAddress ia : ni.getInterfaceAddresses()) if (ia.getBroadcast() != null) to.add(ia.getBroadcast().getHostAddress()); } catch (Exception e) { }
                        for (String a : to) try { s.send(new DatagramPacket(msg, msg.length, InetAddress.getByName(a), DISC)); } catch (Exception e) { }
                    }
                    Thread.sleep(2000);
                }
            } catch (Exception e) { }
        });
        b.setDaemon(true); b.start();
        Thread l = new Thread(() -> {
            try {
                lis = new DatagramSocket(null); lis.setReuseAddress(true); lis.bind(new InetSocketAddress(DISC)); byte[] buf = new byte[64];
                while (run) {
                    DatagramPacket p = new DatagramPacket(buf, buf.length); lis.receive(p);
                    String m = new String(p.getData(), 0, p.getLength());
                    if (m.startsWith("PXMAFIA:")) found.put(p.getAddress().getHostAddress() + ":" + m.substring(8).trim(), System.currentTimeMillis());
                }
            } catch (Exception e) { }
        });
        l.setDaemon(true); l.start();
    }

    private String readHead(InputStream in) throws IOException {
        ByteArrayOutputStream o = new ByteArrayOutputStream(); int state = 0, c;
        while (o.size() < 16384 && (c = in.read()) >= 0) {
            o.write(c); state = (c == '\r' && (state == 0 || state == 2)) ? state + 1 : (c == '\n' && (state == 1 || state == 3)) ? state + 1 : 0;
            if (state == 4) return new String(o.toByteArray(), StandardCharsets.ISO_8859_1);
        }
        return null;
    }

    private void handle(Socket s) {
        Client c = null;
        try {
            s.setTcpNoDelay(true); s.setSoTimeout(10000);
            InputStream in = new BufferedInputStream(s.getInputStream()); String head = readHead(in); if (head == null) return;
            String[] ln = head.split("\r\n"); String path = ln[0].split(" ")[1]; Map<String, String> hd = new HashMap<>();
            for (int i = 1; i < ln.length; i++) { int k = ln[i].indexOf(':'); if (k > 0) hd.put(ln[i].substring(0, k).trim().toLowerCase(), ln[i].substring(k + 1).trim()); }
            OutputStream out = s.getOutputStream();
            if ("websocket".equalsIgnoreCase(hd.get("upgrade")) && path.startsWith("/ws")) {
                String acc = Base64.getEncoder().encodeToString(MessageDigest.getInstance("SHA-1").digest((hd.get("sec-websocket-key") + GUID).getBytes()));
                out.write(("HTTP/1.1 101 Switching Protocols\r\nUpgrade: websocket\r\nConnection: Upgrade\r\nSec-WebSocket-Accept: " + acc + "\r\n\r\n").getBytes()); out.flush();
                s.setSoTimeout(0); c = new Client(s, in); clients.add(c); wsLoop(c);
            } else {
                String p = path.split("\\?")[0]; byte[] body; String st = "200 OK", ct = "text/html; charset=utf-8";
                if (p.equals("/") || p.equals("/index.html")) body = page.get();
                else if (p.equals("/cover.jpg") && page.cover() != null) { body = page.cover(); ct = "image/jpeg"; }
                else { body = "not found".getBytes(); st = "404 Not Found"; ct = "text/plain"; }
                out.write(("HTTP/1.1 " + st + "\r\nContent-Type: " + ct + "\r\nContent-Length: " + body.length + "\r\nCache-Control: no-store\r\nConnection: close\r\n\r\n").getBytes());
                out.write(body); out.flush();
            }
        } catch (Exception e) {
        } finally { if (c != null) { clients.remove(c); drop(c); } try { s.close(); } catch (Exception e) { } }
    }

    private void wsLoop(Client c) throws IOException {
        DataInputStream d = new DataInputStream(c.in); ByteArrayOutputStream buf = new ByteArrayOutputStream();
        while (run) {
            int b0 = d.read(); if (b0 < 0) break; int b1 = d.readUnsignedByte(); int op = b0 & 15; boolean fin = (b0 & 128) != 0, mask = (b1 & 128) != 0; long n = b1 & 127;
            if (n == 126) n = d.readUnsignedShort(); else if (n == 127) n = d.readLong();
            if (n > (1 << 20)) break;
            byte[] mk = new byte[4]; if (mask) d.readFully(mk); byte[] p = new byte[(int) n]; d.readFully(p); if (mask) for (int i = 0; i < p.length; i++) p[i] ^= mk[i & 3];
            if (op == 8) break;
            if (op == 9) { byte[] f = new byte[2 + Math.min(p.length, 125)]; f[0] = (byte) 0x8A; f[1] = (byte) (f.length - 2); System.arraycopy(p, 0, f, 2, f.length - 2); c.raw(f); }
            else if (op <= 2) { buf.write(p); if (fin) { String m = new String(buf.toByteArray(), StandardCharsets.UTF_8); buf.reset(); onMsg(c, m); } }
        }
    }

    private void drop(Client c) {
        if ("host".equals(c.role)) { Room r = rooms.remove(c.room); if (r != null) for (Client p : r.peers.values()) p.send("{\"t\":\"hostgone\"}"); }
        else if ("peer".equals(c.role)) { Room r = rooms.get(c.room); if (r != null && r.peers.remove(c.pid) != null) r.host.send("{\"t\":\"gone\",\"pid\":" + c.pid + "}"); }
        c.role = null;
    }

    private synchronized void onMsg(Client c, String raw) {
        Map<String, Object> m = parse(raw); if (m == null) return; String t = str(m.get("t"));
        if (t.equals("host") && c.role == null && rooms.size() < 30) {
            String id = String.valueOf(++nid); c.role = "host"; c.room = id; Room r = new Room(); r.host = c; rooms.put(id, r); c.send("{\"t\":\"hosting\",\"id\":" + q(id) + "}");
        } else if (t.equals("info") && "host".equals(c.role)) {
            String nm = str(m.get("name")); if (nm.length() > 14) nm = nm.substring(0, 14);
            rooms.get(c.room).info = "{\"id\":" + q(c.room) + ",\"name\":" + q(nm) + ",\"n\":" + num(m.get("n")) + ",\"max\":" + num(m.get("max")) + ",\"lock\":" + Boolean.TRUE.equals(m.get("lock")) + ",\"open\":" + Boolean.TRUE.equals(m.get("open")) + "}";
        } else if (t.equals("list")) {
            StringBuilder sb = new StringBuilder("{\"t\":\"rooms\",\"rooms\":["); boolean f = true;
            for (Room r : rooms.values()) if (r.info != null) { if (!f) sb.append(','); sb.append(r.info); f = false; }
            c.send(sb.append("]}").toString());
        } else if (t.equals("join") && c.role == null) {
            Room r = rooms.get(str(m.get("room"))); if (r == null) { c.send("{\"t\":\"kicked\"}"); return; }
            c.role = "peer"; c.room = str(m.get("room")); c.pid = ++r.pc; r.peers.put(c.pid, c); r.host.send("{\"t\":\"peer\",\"pid\":" + c.pid + "}");
        } else if (t.equals("data")) {
            String d = str(m.get("d"));
            if ("peer".equals(c.role)) { Room r = rooms.get(c.room); if (r != null) r.host.send("{\"t\":\"data\",\"pid\":" + c.pid + ",\"d\":" + q(d) + "}"); }
            else if ("host".equals(c.role)) { Client p = rooms.get(c.room).peers.get(num(m.get("pid"))); if (p != null) p.send("{\"t\":\"data\",\"d\":" + q(d) + "}"); }
        } else if (t.equals("kick") && "host".equals(c.role)) {
            Client p = rooms.get(c.room).peers.remove(num(m.get("pid"))); if (p != null) { p.send("{\"t\":\"kicked\"}"); p.role = null; }
        } else if (t.equals("leave") && "peer".equals(c.role)) drop(c);
    }

    // ---- мини-JSON (плоские объекты) ----
    static String str(Object o) { return o == null ? "" : o.toString(); }
    static int num(Object o) { return o instanceof Number ? ((Number) o).intValue() : 0; }
    static String q(String s) {
        StringBuilder b = new StringBuilder("\"");
        for (char ch : s.toCharArray()) { switch (ch) { case '"': b.append("\\\""); break; case '\\': b.append("\\\\"); break; case '\n': b.append("\\n"); break; case '\r': b.append("\\r"); break; case '\t': b.append("\\t"); break;
            default: if (ch < 32) b.append(String.format("\\u%04x", (int) ch)); else b.append(ch); } }
        return b.append('"').toString();
    }
    static Map<String, Object> parse(String s) {
        try {
            Map<String, Object> m = new HashMap<>(); int[] i = {0}; ws(s, i); if (s.charAt(i[0]++) != '{') return null;
            while (true) {
                ws(s, i); if (s.charAt(i[0]) == '}') break; String k = rs(s, i); ws(s, i); i[0]++; ws(s, i); char c = s.charAt(i[0]);
                if (c == '"') m.put(k, rs(s, i)); else { int j = i[0]; while ("},".indexOf(s.charAt(j)) < 0) j++; String v = s.substring(i[0], j).trim(); i[0] = j;
                    if (v.equals("true")) m.put(k, Boolean.TRUE); else if (v.equals("false")) m.put(k, Boolean.FALSE); else if (!v.equals("null")) m.put(k, Double.valueOf(v)); }
                ws(s, i); if (s.charAt(i[0]) == ',') i[0]++;
            }
            return m;
        } catch (Exception e) { return null; }
    }
    static void ws(String s, int[] i) { while (i[0] < s.length() && Character.isWhitespace(s.charAt(i[0]))) i[0]++; }
    static String rs(String s, int[] i) {
        StringBuilder b = new StringBuilder(); i[0]++;
        while (true) { char c = s.charAt(i[0]++); if (c == '"') break;
            if (c == '\\') { char e = s.charAt(i[0]++); switch (e) { case 'n': b.append('\n'); break; case 'r': b.append('\r'); break; case 't': b.append('\t'); break; case 'b': b.append('\b'); break; case 'f': b.append('\f'); break;
                case 'u': b.append((char) Integer.parseInt(s.substring(i[0], i[0] + 4), 16)); i[0] += 4; break; default: b.append(e); } } else b.append(c); }
        return b.toString();
    }

    /** Для проверки на компьютере: java MafiaServer.java 8099 index.html */
    public static void main(String[] a) throws Exception {
        final byte[] html = java.nio.file.Files.readAllBytes(java.nio.file.Paths.get(a[1]));
        new MafiaServer(Integer.parseInt(a[0]), () -> html).start(); System.out.println("server on " + a[0]); Thread.sleep(Long.MAX_VALUE);
    }
}
