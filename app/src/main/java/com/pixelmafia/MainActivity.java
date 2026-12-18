package com.pixelmafia;

import android.app.Activity;
import android.app.AlertDialog;
import android.content.Context;
import android.net.wifi.DhcpInfo;
import android.net.wifi.WifiManager;
import android.os.Bundle;
import android.view.View;
import android.view.WindowManager;
import android.webkit.*;
import android.widget.EditText;
import android.widget.Toast;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.InputStream;
import java.util.LinkedHashSet;

public class MainActivity extends Activity {
    static final int PORT = 8080;
    WebView wv; MafiaServer srv; WifiManager wm; WifiManager.MulticastLock ml; int port = PORT; long backAt = 0;

    byte[] asset(String name) throws IOException {
        try (InputStream in = getAssets().open(name)) {
            ByteArrayOutputStream o = new ByteArrayOutputStream(); byte[] t = new byte[8192]; int n;
            while ((n = in.read(t)) > 0) o.write(t, 0, n);
            return o.toByteArray();
        }
    }

    static String ip(int i) { return (i & 255) + "." + ((i >> 8) & 255) + "." + ((i >> 16) & 255) + "." + ((i >> 24) & 255); }

    class Bridge {
        @JavascriptInterface public int port() { return port; }
        @JavascriptInterface public String servers() {
            LinkedHashSet<String> s = new LinkedHashSet<>();
            try { DhcpInfo d = wm.getDhcpInfo(); if (d != null && d.gateway != 0) s.add(ip(d.gateway) + ":" + PORT); } catch (Exception e) { }
            if (srv != null) for (String h : srv.hosts()) s.add(h);
            s.add("192.168.43.1:" + PORT);
            StringBuilder b = new StringBuilder("["); boolean f = true;
            for (String x : s) { if (!f) b.append(','); b.append('"').append(x).append('"'); f = false; }
            return b.append(']').toString();
        }
    }

    @Override protected void onCreate(Bundle b) {
        super.onCreate(b);
        getWindow().addFlags(WindowManager.LayoutParams.FLAG_KEEP_SCREEN_ON);
        wm = (WifiManager) getApplicationContext().getSystemService(Context.WIFI_SERVICE);
        try { ml = wm.createMulticastLock("pxmafia"); ml.setReferenceCounted(false); ml.acquire(); } catch (Exception e) { }
        for (int p = PORT; p < PORT + 10 && srv == null; p++) {
            try { MafiaServer s = new MafiaServer(p, new MafiaServer.Page() {
                public byte[] get() throws IOException { return asset("index.html"); }
                public byte[] cover() throws IOException { return asset("cover.jpg"); }
            }); s.start(); srv = s; port = p; } catch (IOException e) { }
        }
        if (srv == null) Toast.makeText(this, "Не удалось запустить сервер: порт занят", Toast.LENGTH_LONG).show();
        wv = new WebView(this);
        WebSettings st = wv.getSettings();
        st.setJavaScriptEnabled(true); st.setDomStorageEnabled(true); st.setMediaPlaybackRequiresUserGesture(false);
        st.setAllowFileAccess(false); st.setCacheMode(WebSettings.LOAD_NO_CACHE);
        wv.addJavascriptInterface(new Bridge(), "Android");
        wv.setWebViewClient(new WebViewClient());
        wv.setWebChromeClient(new WebChromeClient() {
            @Override public boolean onJsAlert(WebView v, String u, String m, final JsResult r) {
                new AlertDialog.Builder(MainActivity.this).setMessage(m).setPositiveButton("OK", (d, w) -> r.confirm()).setOnCancelListener(d -> r.cancel()).show(); return true; }
            @Override public boolean onJsConfirm(WebView v, String u, String m, final JsResult r) {
                new AlertDialog.Builder(MainActivity.this).setMessage(m).setPositiveButton("OK", (d, w) -> r.confirm()).setNegativeButton("Отмена", (d, w) -> r.cancel()).setOnCancelListener(d -> r.cancel()).show(); return true; }
            @Override public boolean onJsPrompt(WebView v, String u, String m, String def, final JsPromptResult r) {
                final EditText e = new EditText(MainActivity.this); e.setText(def);
                new AlertDialog.Builder(MainActivity.this).setMessage(m).setView(e).setPositiveButton("OK", (d, w) -> r.confirm(e.getText().toString())).setNegativeButton("Отмена", (d, w) -> r.cancel()).setOnCancelListener(d -> r.cancel()).show(); return true; }
        });
        setContentView(wv);
        wv.loadUrl("http://127.0.0.1:" + port + "/");
    }

    @Override public void onWindowFocusChanged(boolean f) {
        super.onWindowFocusChanged(f);
        if (f) getWindow().getDecorView().setSystemUiVisibility(View.SYSTEM_UI_FLAG_IMMERSIVE_STICKY | View.SYSTEM_UI_FLAG_FULLSCREEN | View.SYSTEM_UI_FLAG_HIDE_NAVIGATION | View.SYSTEM_UI_FLAG_LAYOUT_STABLE);
    }

    @Override public void onBackPressed() {
        long n = System.currentTimeMillis();
        if (n - backAt < 2000) { finish(); return; }
        backAt = n; Toast.makeText(this, "Нажми «назад» ещё раз, чтобы выйти (сервер остановится)", Toast.LENGTH_SHORT).show();
    }

    @Override protected void onDestroy() {
        super.onDestroy();
        if (srv != null) srv.stop();
        try { if (ml != null && ml.isHeld()) ml.release(); } catch (Exception e) { }
        if (wv != null) wv.destroy();
    }
}
