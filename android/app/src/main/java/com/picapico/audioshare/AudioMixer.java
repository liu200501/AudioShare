package com.picapico.audioshare;

import android.media.AudioFormat;
import android.util.Log;

import java.io.Closeable;
import java.io.DataInputStream;
import java.io.InputStream;
import java.io.OutputStream;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.concurrent.locks.LockSupport;

public class AudioMixer {
    private static final String TAG = "AudioShareMixer";
    private static final int CHUNK_MS = 10;
    private static final int RING_CHUNKS = 8;
    private static final int PREROLL_CHUNKS = 2;
    private static final int UNDERRUN_TOLERANCE = 1;

    public interface OnActiveChangedListener {
        void onActiveChanged(boolean active);
    }

    private static class Client {
        final Closeable socket;
        final InputStream input;
        final OutputStream output;
        final int sampleRate;
        final int channelMask;
        final int channels;
        final int frameBytes;
        final int framesPerChunk;
        final byte[] ring;
        final Object writeLock = new Object();
        int writeIndex = 0;
        int readIndex = 0;
        int readyFrames = 0;
        final byte[] partial = new byte[8];
        int partialLength = 0;
        volatile boolean active = true;
        int[] samples;
        byte[] raw;

        Client(Closeable socket, InputStream input, OutputStream output, int sampleRate, int channelMask) {
            this.socket = socket;
            this.input = input;
            this.output = output;
            this.sampleRate = sampleRate;
            this.channelMask = channelMask;
            this.channels = (channelMask == AudioFormat.CHANNEL_IN_MONO || channelMask == AudioFormat.CHANNEL_OUT_MONO) ? 1 : 2;
            this.frameBytes = channels * 2;
            int framesPerChunk = (int) ((long) sampleRate * CHUNK_MS / 1000);
            this.framesPerChunk = Math.max(1, framesPerChunk);
            this.ring = new byte[this.framesPerChunk * RING_CHUNKS * frameBytes];
            this.raw = new byte[this.framesPerChunk * frameBytes];
            this.samples = new int[this.framesPerChunk * channels];
        }
    }

    private final Object mClientLock = new Object();
    private final List<Client> mClients = new ArrayList<>();
    private final Object mPlayLock = new Object();
    private volatile boolean mRunning = false;
    private Thread mMixThread;
    private int mOutputSampleRate = 0;
    private int mOutputChannelMask = 0;
    private OnActiveChangedListener mActiveListener;
    private volatile int mTotalLevel = 0;
    private int mUnderrunCount = 0;
    private int mOverrunCount = 0;
    private boolean mPrerolled = false;
    private int mUnderrunRun = 0;
    private final byte[] mLastChunk = new byte[8192];
    private int mLastChunkLength = 0;

    public void setOnActiveChangedListener(OnActiveChangedListener listener) {
        mActiveListener = listener;
    }

    public boolean isPlaying() {
        synchronized (mClientLock) {
            for (Client client : mClients) {
                if (client.active) return true;
            }
            return false;
        }
    }

    public int getSampleRate() {
        return mOutputSampleRate;
    }

    public int getChannelMask() {
        return mOutputChannelMask;
    }

    public int getTotalLevel() {
        return mTotalLevel;
    }

    public void startClient(Closeable socket, InputStream input, OutputStream output, int sampleRate, int channelMask) {
        Client client = new Client(socket, input, output, sampleRate, channelMask);
        synchronized (mClientLock) {
            mClients.add(client);
        }
        new Thread(() -> readLoop(client), "AudioMixer-Reader").start();
        ensureStarted();
        new Thread(() -> {
            try {
                output.write(new byte[1]);
                output.flush();
            } catch (Exception e) {
                Log.w(TAG, "handshake failed: " + e);
                removeClient(client);
            }
        }, "AudioMixer-Handshake").start();
    }

    public void stopClient(Closeable socket) {
        Client target = null;
        synchronized (mClientLock) {
            for (Client client : mClients) {
                if (client.socket == socket) {
                    target = client;
                    break;
                }
            }
        }
        if (target != null) removeClient(target);
    }

    public void stopAll() {
        List<Client> clients;
        synchronized (mClientLock) {
            clients = new ArrayList<>(mClients);
            mClients.clear();
        }
        for (Client client : clients) {
            client.active = false;
            closeQuietly(client.socket);
        }
    }

    private void removeClient(Client client) {
        client.active = false;
        boolean removed;
        synchronized (mClientLock) {
            removed = mClients.remove(client);
        }
        closeQuietly(client.socket);
        if (removed) {
            Log.i(TAG, "client removed, remain: " + mClients.size());
        }
        stopIfIdle();
    }

    private void closeQuietly(Closeable closeable) {
        if (closeable == null) return;
        try {
            closeable.close();
        } catch (Exception ignored) {
        }
    }

    private void ensureStarted() {
        boolean started = false;
        synchronized (mPlayLock) {
            if (!mRunning) {
                mRunning = true;
                mOutputSampleRate = 0;
                mOutputChannelMask = 0;
                mMixThread = new Thread(this::mixLoop, "AudioMixer-Mix");
                mMixThread.start();
                started = true;
            }
        }
        if (started && mActiveListener != null) mActiveListener.onActiveChanged(true);
    }

    private void stopIfIdle() {
        boolean stopped = false;
        synchronized (mPlayLock) {
            synchronized (mClientLock) {
                if (mClients.size() > 0) return;
            }
            if (mRunning) {
                mRunning = false;
                Thread thread = mMixThread;
                mMixThread = null;
                if (thread != null) thread.interrupt();
                stopped = true;
            }
        }
        if (stopped && mActiveListener != null) mActiveListener.onActiveChanged(false);
    }

    private void readLoop(Client client) {
        DataInputStream stream = new DataInputStream(client.input);
        byte[] lengthBuffer = new byte[4];
        byte[] chunk = new byte[8192];
        try {
            while (client.active) {
                stream.readFully(lengthBuffer, 0, 4);
                int dataLength = parseInt(lengthBuffer);
                if (dataLength == 0) {
                    continue;
                }
                if (dataLength < 0 || dataLength > 1024 * 1024) {
                    Log.w(TAG, "invalid data length: " + dataLength);
                    break;
                }
                byte[] data;
                if (dataLength <= chunk.length) {
                    stream.readFully(chunk, 0, dataLength);
                    data = chunk;
                } else {
                    data = new byte[dataLength];
                    stream.readFully(data, 0, dataLength);
                }
                pushData(client, data, dataLength);
            }
        } catch (Exception e) {
            if (client.active) Log.i(TAG, "client stream ended: " + e.getMessage());
        } finally {
            removeClient(client);
        }
    }

    private void pushData(Client client, byte[] data, int length) {
        int frameBytes = client.frameBytes;
        int ringFrames = client.framesPerChunk * RING_CHUNKS;
        int offset = 0;
        if (client.partialLength > 0) {
            int need = frameBytes - client.partialLength;
            int copy = Math.min(need, length);
            System.arraycopy(data, 0, client.partial, client.partialLength, copy);
            client.partialLength += copy;
            offset = copy;
            if (client.partialLength < frameBytes) return;
            synchronized (client.writeLock) {
                int space = ringFrames - client.readyFrames;
                if (space > 0) {
                    System.arraycopy(client.partial, 0, client.ring, client.writeIndex * frameBytes, frameBytes);
                    client.writeIndex = (client.writeIndex + 1) % ringFrames;
                    client.readyFrames++;
                } else {
                    Log.w(TAG, "client ring overflow, drop 1 frame");
                }
            }
            client.partialLength = 0;
        }
        int frames = (length - offset) / frameBytes;
        if (frames > 0) {
            int bytes = frames * frameBytes;
            synchronized (client.writeLock) {
                int space = ringFrames - client.readyFrames;
                int toWrite = Math.min(frames, space);
                int srcOffset = offset;
                for (int i = 0; i < toWrite; i++) {
                    System.arraycopy(data, srcOffset, client.ring, client.writeIndex * frameBytes, frameBytes);
                    client.writeIndex = (client.writeIndex + 1) % ringFrames;
                    srcOffset += frameBytes;
                }
                client.readyFrames += toWrite;
                if (toWrite < frames) {
                    mOverrunCount++;
                    Log.w(TAG, "client ring overflow, drop " + (frames - toWrite) + " frames");
                }
            }
            offset += bytes;
        }
        int tail = length - offset;
        if (tail > 0) {
            System.arraycopy(data, offset, client.partial, 0, tail);
            client.partialLength = tail;
        }
    }

    private void mixLoop() {
        android.media.AudioTrack track = null;
        byte[] mixBuffer = null;
        int mixFrames = 0;
        int mixChannels = 2;
        int[] accum = new int[8192];
        long nextTick = System.nanoTime();
        long nextStats = System.nanoTime() + 5_000_000_000L;
        try {
            while (mRunning) {
                int sampleRate = 0;
                int channelMask = 0;
                synchronized (mClientLock) {
                    for (Client client : mClients) {
                        if (!client.active) continue;
                        if (sampleRate == 0 || client.sampleRate > sampleRate) {
                            sampleRate = client.sampleRate;
                            channelMask = client.channelMask;
                        }
                    }
                }
                if (sampleRate == 0) {
                    LockSupport.parkNanos(5_000_000L);
                    nextTick = System.nanoTime();
                    continue;
                }
                if (track == null || sampleRate != mOutputSampleRate || channelMask != mOutputChannelMask) {
                    if (track != null) {
                        try {
                            track.stop();
                            track.release();
                        } catch (Exception ignored) {
                        }
                        track = null;
                    }
                    mOutputSampleRate = sampleRate;
                    mOutputChannelMask = channelMask;
                    mixChannels = (channelMask == AudioFormat.CHANNEL_IN_MONO || channelMask == AudioFormat.CHANNEL_OUT_MONO) ? 1 : 2;
                    mixFrames = (int) ((long) sampleRate * CHUNK_MS / 1000);
                    if (mixFrames <= 0) mixFrames = 1;
                    int bufferSize = mixFrames * mixChannels * 2 * 4;
                    track = createAudioTrack(sampleRate, channelMask, bufferSize);
                    if (track == null) {
                        Log.e(TAG, "create AudioTrack failed");
                        break;
                    }
                    track.play();
                    mixBuffer = new byte[mixFrames * mixChannels * 2];
                    if (accum.length < mixFrames * mixChannels) accum = new int[mixFrames * mixChannels];
                    mPrerolled = false;
                    mUnderrunRun = 0;
                    nextTick = System.nanoTime();
                }
                if (!mPrerolled) {
                    if (bufferedFrames(mixFrames) < mixFrames * PREROLL_CHUNKS) {
                        LockSupport.parkNanos(2_000_000L);
                        continue;
                    }
                    mPrerolled = true;
                    nextTick = System.nanoTime();
                }
                int totalSamples = mixFrames * mixChannels;
                Arrays.fill(accum, 0, totalSamples, 0);
                int activeCount = 0;
                boolean underrun = false;
                synchronized (mClientLock) {
                    for (Client client : mClients) {
                        if (!client.active) continue;
                        activeCount++;
                        int got = mixClient(client, accum, mixFrames, mixChannels);
                        if (got == 0) {
                            underrun = true;
                        }
                    }
                }
                int bytes = totalSamples * 2;
                if (underrun) {
                    mUnderrunRun++;
                    if (mUnderrunRun <= UNDERRUN_TOLERANCE) {
                        if (mLastChunkLength == bytes) {
                            System.arraycopy(mLastChunk, 0, mixBuffer, 0, bytes);
                        } else {
                            Arrays.fill(mixBuffer, 0, bytes, (byte) 0);
                        }
                    } else {
                        mUnderrunCount++;
                        Arrays.fill(mixBuffer, 0, bytes, (byte) 0);
                        if (mUnderrunRun > 20) {
                            mPrerolled = false;
                            mUnderrunRun = 0;
                        }
                    }
                } else {
                    mUnderrunRun = 0;
                    int peak = 0;
                    for (int i = 0; i < totalSamples; i++) {
                        int value = accum[i];
                        if (value > 32767) value = 32767;
                        else if (value < -32768) value = -32768;
                        int abs = value < 0 ? -value : value;
                        if (abs > peak) peak = abs;
                        mixBuffer[i * 2] = (byte) (value & 0xFF);
                        mixBuffer[i * 2 + 1] = (byte) ((value >> 8) & 0xFF);
                    }
                    mTotalLevel = activeCount > 0 ? peak * 100 / 32768 : 0;
                    if (bytes == mLastChunkLength) {
                        System.arraycopy(mixBuffer, 0, mLastChunk, 0, bytes);
                    }
                }
                track.write(mixBuffer, 0, bytes);
                nextTick += 10_000_000L;
                long wait = nextTick - System.nanoTime();
                if (wait > 0) {
                    LockSupport.parkNanos(wait);
                } else if (wait < -200_000_000L) {
                    nextTick = System.nanoTime();
                }
                if (System.nanoTime() >= nextStats) {
                    nextStats = System.nanoTime() + 5_000_000_000L;
                    Log.i(TAG, "mix stats: clients=" + activeCount + " peak=" + mTotalLevel + " underrun=" + mUnderrunCount + " overrun=" + mOverrunCount + " run=" + mUnderrunRun + " buf=" + bufferedFrames(mixFrames));
                }
            }
        } catch (Exception e) {
            Log.e(TAG, "mix loop error: " + e);
        } finally {
            if (track != null) {
                try {
                    track.stop();
                    track.release();
                } catch (Exception ignored) {
                }
            }
            mTotalLevel = 0;
        }
    }

    private int bufferedFrames(int mixFrames) {
        int min = Integer.MAX_VALUE;
        synchronized (mClientLock) {
            for (Client client : mClients) {
                if (!client.active) continue;
                synchronized (client.writeLock) {
                    if (client.readyFrames < min) min = client.readyFrames;
                }
            }
        }
        return min == Integer.MAX_VALUE ? mixFrames * PREROLL_CHUNKS : min;
    }

    private int mixClient(Client client, int[] accum, int mixFrames, int mixChannels) {
        int outFrames = mixFrames;
        if (client.sampleRate != mOutputSampleRate) {
            outFrames = (int) Math.round((double) mixFrames * client.sampleRate / mOutputSampleRate);
        }
        int ringFrames = client.framesPerChunk * RING_CHUNKS;
        int takeFrames;
        synchronized (client.writeLock) {
            takeFrames = Math.min(client.readyFrames, outFrames);
            if (takeFrames <= 0) return 0;
            int firstPart = Math.min(takeFrames, ringFrames - client.readIndex);
            int firstBytes = firstPart * client.frameBytes;
            System.arraycopy(client.ring, client.readIndex * client.frameBytes, client.raw, 0, firstBytes);
            if (firstPart < takeFrames) {
                int secondBytes = (takeFrames - firstPart) * client.frameBytes;
                System.arraycopy(client.ring, 0, client.raw, firstBytes, secondBytes);
            }
            client.readIndex = (client.readIndex + takeFrames) % ringFrames;
            client.readyFrames -= takeFrames;
        }
        int sampleCount = takeFrames * client.channels;
        if (client.samples.length < sampleCount) {
            client.samples = new int[sampleCount];
        }
        byte[] raw = client.raw;
        int[] samples = client.samples;
        for (int i = 0; i < sampleCount; i++) {
            int lo = raw[i * 2] & 0xFF;
            int hi = raw[i * 2 + 1];
            samples[i] = (short) ((hi << 8) | lo);
        }
        for (int f = 0; f < mixFrames; f++) {
            int srcFrame;
            if (takeFrames == mixFrames) {
                srcFrame = f;
            } else {
                srcFrame = (int) ((long) f * takeFrames / mixFrames);
                if (srcFrame >= takeFrames) srcFrame = takeFrames - 1;
            }
            int srcBase = srcFrame * client.channels;
            int dstBase = f * mixChannels;
            if (mixChannels == 1) {
                int sum = 0;
                for (int c = 0; c < client.channels; c++) sum += samples[srcBase + c];
                accum[dstBase] += sum / client.channels;
            } else if (client.channels == 1) {
                int value = samples[srcBase];
                accum[dstBase] += value;
                accum[dstBase + 1] += value;
            } else {
                accum[dstBase] += samples[srcBase];
                accum[dstBase + 1] += samples[srcBase + 1];
            }
        }
        return takeFrames;
    }

    private android.media.AudioTrack createAudioTrack(int sampleRate, int channelMask, int bufferSizeInBytes) {
        try {
            AudioFormat audioFormat = new AudioFormat.Builder()
                    .setChannelMask(channelMask)
                    .setEncoding(AudioFormat.ENCODING_PCM_16BIT)
                    .setSampleRate(sampleRate)
                    .build();
            android.media.AudioAttributes.Builder audioAttributes = new android.media.AudioAttributes.Builder()
                    .setLegacyStreamType(android.media.AudioManager.STREAM_MUSIC)
                    .setUsage(android.media.AudioAttributes.USAGE_MEDIA)
                    .setContentType(android.media.AudioAttributes.CONTENT_TYPE_MUSIC);
            if (android.os.Build.VERSION.SDK_INT >= android.os.Build.VERSION_CODES.N) {
                audioAttributes.setFlags(android.media.AudioAttributes.FLAG_LOW_LATENCY);
            }
            return new android.media.AudioTrack(
                    audioAttributes.build(),
                    audioFormat,
                    bufferSizeInBytes,
                    android.media.AudioTrack.MODE_STREAM,
                    android.media.AudioManager.AUDIO_SESSION_ID_GENERATE);
        } catch (Exception e) {
            Log.e(TAG, "create AudioTrack error: " + e);
            return null;
        }
    }

    private static int parseInt(byte[] data) {
        return (data[0] & 0xFF) |
                ((data[1] & 0xFF) << 8) |
                ((data[2] & 0xFF) << 16) |
                ((data[3] & 0xFF) << 24);
    }
}
