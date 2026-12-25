package com.picapico.audioshare;

import android.annotation.SuppressLint;
import android.app.Notification;
import android.app.NotificationChannel;
import android.app.NotificationManager;
import android.app.PendingIntent;
import android.content.Context;
import android.content.Intent;
import android.content.SharedPreferences;
import android.content.pm.PackageManager;
import android.media.AudioManager;
import android.net.LocalServerSocket;
import android.net.LocalSocket;
import android.os.Binder;
import android.os.Build;
import android.os.Handler;
import android.os.IBinder;
import android.os.Looper;
import android.util.Log;
import android.widget.Toast;

import androidx.annotation.Nullable;
import androidx.core.app.NotificationCompat;
import androidx.core.content.ContextCompat;

import com.phicomm.speaker.player.light.PlayerVisualizer;
import com.picapico.audioshare.musiche.HttpServer;
import com.picapico.audioshare.musiche.notification.NotificationService;

import java.io.Closeable;
import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.net.DatagramPacket;
import java.net.DatagramSocket;
import java.net.InetSocketAddress;
import java.net.ServerSocket;
import java.net.Socket;
import java.util.Timer;
import java.util.TimerTask;

public class TcpService extends NotificationService {
    private static final String TAG = "AudioShareService";
    private static final String HEAD = "picapico-audio-share";
    public  static final String CHANNEL_ID = "com.picapico.audio_share";
    public static int NOTIFICATION_ID = 1;
    private final IBinder binder = new TcpBinder();
    private MessageListener mListener;
    private LocalServerSocket localServerSocket = null;
    private ServerSocket serverSocket = null;
    private AudioManager mAudioManager = null;
    private int maxAudioVolume = 15;
    private WakeLockManager mWakeLockManager;
    private final Handler mHandler = new Handler(Looper.getMainLooper());
    private HttpServer httpServer;
    private SharedPreferences mSharedPreferences;
    private final AudioMixer mMixer = new AudioMixer();
    private int lastPCVolume = 1;
    private int listenPort = 8088;
    private int httpPort = 8088;
    private String mVersionName = "";

    @Override
    public void onCreate() {
        super.onCreate();
        mWakeLockManager = new WakeLockManager(this);
        Log.i(TAG, "Service on created");
        mMixer.setOnActiveChangedListener(active -> {
            if (active) {
                initNotification();
                mWakeLockManager.acquireWakeLock();
                PlayerVisualizer.startBase(0);
            } else {
                PlayerVisualizer.stopBase();
                mWakeLockManager.releaseWakeLock();
                stopForeground(true);
            }
            if (mListener != null) {
                mListener.onMessage();
            }
        });
        new Thread(this::startLocalServer).start();
        new Thread(this::startServer).start();
        mSharedPreferences = getSharedPreferences("app", Context.MODE_PRIVATE);
        if (mSharedPreferences.getBoolean("http-server", true)) {
            this.startHttpServer();
        }
        this.startBroadcastTimer();
    }

    @Override
    public int onStartCommand(Intent intent, int flags, int startId) {
        Log.i(TAG, "Service on start command");
        return START_STICKY;
    }

    @Override
    public void onTaskRemoved(Intent rootIntent) {
        super.onTaskRemoved(rootIntent);
        Log.i(TAG, "Service on task removed");
    }

    @Override
    public void onDestroy() {
        super.onDestroy();
        stopForeground(true);
        mMixer.stopAll();
        Log.i(TAG, "Service on destroy");
        try {
            if (localServerSocket != null) {
                localServerSocket.close();
                localServerSocket = null;
            }
        } catch (IOException e) {
            Log.e(TAG, "close local server error: " + e);
        }
        try {
            if (serverSocket != null) {
                serverSocket.close();
                serverSocket = null;
            }
        } catch (IOException e) {
            Log.e(TAG, "close tcp server error: " + e);
        }
        if (httpServer != null) httpServer.stop();
    }

    private byte readHead(InputStream stream) throws IOException {
        int bufferLength = HEAD.length();
        byte[] buffer = new byte[bufferLength];
        int offset = 0;
        int bytesRead;
        while (offset < bufferLength &&
                (bytesRead = stream.read(buffer, offset, bufferLength - offset)) != -1) {
            offset += bytesRead;
        }
        if (new String(buffer).equalsIgnoreCase(HEAD)) {
            while ((bytesRead = stream.read(buffer, 0, 1)) != -1) {
                if (bytesRead >= 1) return buffer[0];
            }
        }
        return 0;
    }

    private int readInt(InputStream stream) throws IOException {
        byte[] buffer = new byte[4];
        int offset = 0;
        int bytesRead = 0;
        while (offset < 4 &&
                (bytesRead = stream.read(buffer, offset, 4 - offset)) != -1) {
            offset += bytesRead;
        }
        if (bytesRead < 0) {
            throw new IOException("read stream eol.");
        }
        return parseInt(buffer);
    }

    private void processControlStream(byte command, InputStream stream) {
        if (command == 2) {
            try {
                int volume = readInt(stream);
                lastPCVolume = maxAudioVolume * volume / 100;
                setVolume(lastPCVolume);
            } catch (IOException e) {
                Log.e(TAG, "read volume error: " + e);
            }
        } else if (command == 3) {
            PlayerVisualizer.updateTimeMillis();
        } else if (command == 4) {
            // 单个客户端的停止请求不再中断其他客户端的播放
            Log.i(TAG, "ignore stop command, active clients: " + mMixer.isPlaying());
        }
    }

    private void setVolume(int volume) {
        mHandler.post(() -> {
            try {
                Log.i(TAG, "set music volume " + volume);
                mAudioManager.setStreamVolume(
                        AudioManager.STREAM_MUSIC,
                        volume,
                        AudioManager.FLAG_SHOW_UI);
            } catch (Exception ignored) {
            }
        });
    }

    private void processSocketClient(Closeable socket) throws IOException {
        InputStream stream;
        OutputStream outputStream;
        if (socket instanceof LocalSocket) {
            stream = ((LocalSocket) socket).getInputStream();
            outputStream = ((LocalSocket) socket).getOutputStream();
        } else if (socket instanceof Socket) {
            stream = ((Socket) socket).getInputStream();
            outputStream = ((Socket) socket).getOutputStream();
        } else {
            return;
        }
        byte command = readHead(stream);
        Log.i(TAG, "client connected: " + command);
        if (command == 1) {
            int sampleRate = readInt(stream);
            int channel = readInt(stream);
            if (httpServer != null) {
                try {
                    httpServer.getAudioPlayer().pause();
                } catch (Exception ignored) {
                }
            }
            mMixer.startClient(socket, stream, outputStream, sampleRate, channel);
        } else {
            processControlStream(command, stream);
            socket.close();
        }
    }

    private void startLocalServer() {
        Log.i(TAG, "prepare start local server");
        try {
            localServerSocket = new LocalServerSocket(HEAD);
            while (localServerSocket != null) {
                LocalSocket clientSocket = null;
                try {
                    clientSocket = localServerSocket.accept();
                    Log.i(TAG, "local server client accept");
                    processSocketClient(clientSocket);
                } catch (Exception e) {
                    if (clientSocket != null) {
                        try {
                            clientSocket.close();
                        } catch (Exception ignored) {
                        }
                    }
                    Log.e(TAG, "process local client error: " + e);
                }
            }
        } catch (Exception e) {
            Log.e(TAG, "start local server error: " + e);
        } finally {
            try {
                if (localServerSocket != null) {
                    localServerSocket.close();
                }
            } catch (IOException e) {
                Log.e(TAG, "close local server error: " + e);
            }
        }
    }

    private void startHttpServer() {
        if (httpServer != null) return;
        Log.i(TAG, "prepare http start server");
        int port = NetworkUtils.getFreePort(Build.MANUFACTURER.equalsIgnoreCase("phicomm") ? 8090 : 8080);
        this.setHttpPort(port);
        httpServer = new HttpServer(getApplicationContext(), port).start();
        httpServer.getAudioPlayer().setMediaMetaChangedListener(new com.picapico.audioshare.musiche.player.AudioPlayer.OnMediaMetaChangedListener() {
            @Override
            public void onMediaMetaChanged(boolean playing, int position) {
                setMetaData(playing, position);
            }

            @Override
            public void onMediaMetaChanged(String title, String artist, String album, String artwork, boolean lover, boolean playing, int position, int duration) {
                setMetaData(title, artist, album, artwork, lover, playing, position, duration);
            }
        });
        this.setMediaSessionCallback(httpServer.getAudioPlayer().getNotificationCallback());
        httpServer.setSharedPreferences(getSharedPreferences("config", Context.MODE_PRIVATE));
        httpServer.setAssetManager(getAssets());
        httpServer.setVersionName(mVersionName);
    }

    private void startServer() {
        Log.i(TAG, "prepare tcp start server");
        try {
            int port = NetworkUtils.getFreePort();
            serverSocket = new ServerSocket(port);
            serverSocket.setReceiveBufferSize(64 * 1024);
            if (mListener != null) {
                mListener.onMessage();
            }
            setListenPort(port);
            while (serverSocket != null && !serverSocket.isClosed()) {
                Socket clientSocket = null;
                try {
                    clientSocket = serverSocket.accept();
                    clientSocket.setTcpNoDelay(true);
                    clientSocket.setReceiveBufferSize(32 * 1024);
                    processSocketClient(clientSocket);
                } catch (Exception e) {
                    if (clientSocket != null) {
                        try {
                            clientSocket.close();
                        } catch (Exception ignored) {
                        }
                    }
                    Log.e(TAG, "accept tcp server error: " + e);
                }
            }
        } catch (Exception e) {
            Log.e(TAG, "start tcp server error: " + e);
        } finally {
            try {
                if (serverSocket != null) {
                    serverSocket.close();
                }
            } catch (IOException e) {
                Log.e(TAG, "close tcp server error: " + e);
            }
        }
    }

    public boolean getPlaying() {
        return mMixer.isPlaying();
    }

    private synchronized void setListenPort(int listenPort) {
        this.listenPort = listenPort;
    }

    public synchronized int getListenPort() {
        return listenPort;
    }

    private synchronized void setHttpPort(int httpPort) {
        this.httpPort = httpPort;
    }

    public synchronized int getHttpPort() {
        return httpPort;
    }

    public synchronized boolean getHttpRunning() {
        return mSharedPreferences.getBoolean("http-server", true) && httpServer != null;
    }

    @SuppressLint("ApplySharedPref")
    public synchronized void setHttpRunning(boolean running) {
        if (running) {
            mSharedPreferences.edit().putBoolean("http-server", true).apply();
            startHttpServer();
        } else {
            String message = getResources().getString(R.string.musiche_closed) + ", " + getResources().getString(R.string.effective_after_restart);
            Toast.makeText(this, message, Toast.LENGTH_SHORT).show();
            final Intent intent = getPackageManager().getLaunchIntentForPackage(getPackageName());
            if (intent != null) {
                startActivity(intent);
            }
            mSharedPreferences.edit().putBoolean("http-server", false).commit();
            android.os.Process.killProcess(android.os.Process.myPid());
        }
        if (mListener != null) {
            mListener.onMessage();
        }
    }

    public void setMessageListener(MessageListener listener) {
        mListener = listener;
    }

    public void setAudioManager(AudioManager audioManager) {
        mAudioManager = audioManager;
        maxAudioVolume = mAudioManager.getStreamMaxVolume(AudioManager.STREAM_MUSIC);
        if (httpServer != null) httpServer.setAudioManager(audioManager);
    }

    public void setVersionName(String versionName) {
        mVersionName = versionName;
        if (httpServer != null) httpServer.setVersionName(versionName);
    }

    private void createNotificationChannel() {
        if (android.os.Build.VERSION.SDK_INT >= android.os.Build.VERSION_CODES.O) {
            NotificationChannel serviceChannel = new NotificationChannel(
                    CHANNEL_ID,
                    getResources().getString(R.string.app_name),
                    NotificationManager.IMPORTANCE_LOW
            );
            serviceChannel.enableLights(false);
            serviceChannel.enableVibration(false);
            NotificationManager manager = getSystemService(NotificationManager.class);
            if (manager != null) manager.createNotificationChannel(serviceChannel);
        }
    }

    private void initNotification() {
        createNotificationChannel();
        int flag = PendingIntent.FLAG_UPDATE_CURRENT;
        if (Build.VERSION.SDK_INT >= Build.VERSION_CODES.S) {
            flag = PendingIntent.FLAG_IMMUTABLE;
        }
        Intent infoIntent = new Intent(this, BootReceiver.class);
        PendingIntent pendingInfo = PendingIntent.getActivity(this, 0, infoIntent, flag);
        Notification mNotification = new NotificationCompat.Builder(this, CHANNEL_ID)
                .setContentIntent(pendingInfo)
                .setSmallIcon(R.mipmap.ic_launcher)
                .setVisibility(NotificationCompat.VISIBILITY_PUBLIC)
                .setPriority(NotificationCompat.PRIORITY_MAX)
                .setContentTitle(getResources().getString(R.string.app_name))
                .setContentText(getResources().getString(R.string.app_name))
                .build();
        if (ContextCompat.checkSelfPermission(
                this, android.Manifest.permission.WAKE_LOCK) ==
                PackageManager.PERMISSION_GRANTED) {
            startForeground(NOTIFICATION_ID, mNotification);
        }
    }

    private void startBroadcastTimer() {
        Timer timer = new Timer();
        timer.schedule(new TimerTask() {
            @Override
            public void run() {
                if (getPlaying()) {
                    if (lastPCVolume > 0 && mAudioManager != null
                            && mAudioManager.getStreamVolume(AudioManager.STREAM_MUSIC) == 0) {
                        setVolume(lastPCVolume);
                    }
                    return;
                }
                try (DatagramSocket socket = new DatagramSocket(0)) {
                    socket.setBroadcast(true);
                    String message = HEAD + "@" + getListenPort() + "@" + getHttpPort();
                    byte[] data = message.getBytes();
                    for (int i = 58261; i < 58270; i++) {
                        socket.send(new DatagramPacket(data, data.length,
                                new InetSocketAddress(NetworkUtils.BROADCAST_ADDRESS, i)));
                    }
                    Log.i(TAG, "send broadcast " + socket.getLocalPort());
                } catch (Exception e) {
                    Log.e(TAG, "send broadcast error ", e);
                }
            }
        }, 0, 1000L * 10);
    }

    private int parseInt(byte[] data) {
        return (data[0] & 0xFF) |
                ((data[1] & 0xFF) << 8) |
                ((data[2] & 0xFF) << 16) |
                ((data[3] & 0xFF) << 24);
    }

    public class TcpBinder extends Binder {
        TcpService getService() {
            return TcpService.this;
        }
    }

    public interface MessageListener {
        void onMessage();
    }

    @Nullable
    @Override
    public IBinder onBind(Intent intent) {
        Log.i(TAG, "Service on bind");
        return binder;
    }
}
