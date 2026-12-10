package com.example.ble;

import android.bluetooth.BluetoothDevice;
import android.bluetooth.BluetoothGatt;
import android.bluetooth.BluetoothGattCallback;
import android.bluetooth.BluetoothGattCharacteristic;
import android.bluetooth.BluetoothGattDescriptor;
import android.bluetooth.BluetoothGattService;
import android.bluetooth.BluetoothProfile;
import android.bluetooth.BluetoothStatusCodes;
import android.content.Context;
import android.os.Build;
import android.util.Log;

import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.Executor;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.ScheduledThreadPoolExecutor;
import java.util.concurrent.ThreadFactory;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;

/**
 * A thread-safe, reconnecting channel over a single {@link BluetoothGatt} connection.
 *
 * <h3>Threading model</h3>
 * <ul>
 *   <li>All mutable state (queue, current op, gatt, timers, state machine) is confined to one
 *       private single-thread scheduler (the "channel thread"). No locks are needed and every
 *       {@code BluetoothGatt} method is invoked from that thread, never from a Binder thread
 *       and never from the caller's thread.</li>
 *   <li>Binder callbacks ({@link BluetoothGattCallback}) only copy their arguments and post to
 *       the channel thread. The one exception is characteristic notifications, which are copied
 *       and forwarded straight to the callback executor for minimum latency.</li>
 *   <li>Results, notifications and state changes are delivered on the caller-supplied
 *       {@code callbackExecutor}. Pass a <em>serial</em> executor to keep notification order.</li>
 *   <li>Public methods are non-blocking and callable from any thread.</li>
 * </ul>
 *
 * <h3>Lifecycle</h3>
 * {@code IDLE -> CONNECTING -> HANDSHAKING (MTU, discovery) -> READY}. A link loss moves to
 * {@code BACKOFF} (if the failure is transient and retries remain) and then back to
 * {@code CONNECTING}. {@link #disconnect()} returns to {@code IDLE} (reusable);
 * {@link #close()} is terminal and idempotent. Every {@code BluetoothGatt} is closed exactly
 * when its link ends, so a reconnect never leaks the previous object.
 *
 * <h3>Operations</h3>
 * Operations are admitted into a bounded FIFO and run strictly one at a time; the response is
 * correlated with the in-flight operation by characteristic/descriptor identity. Each op has a
 * timeout; since Android offers no way to cancel a stuck request, a timeout tears the link down
 * (and the reconnect policy may bring it back). Operations are never retried automatically
 * (writes are not idempotent); the {@link GattException#isTransient()} flag lets callers decide.
 *
 * <h3>Known limitations</h3>
 * Characteristics are matched by (service UUID, characteristic UUID, instance id); services with
 * duplicate UUIDs are addressed by the first match. {@code onCharacteristicWrite} is assumed to
 * fire for write-without-response (true for AOSP stacks).
 */
public final class BluetoothGattChannel implements AutoCloseable {

    private static final String TAG = "BluetoothGattChannel";
    private static final UUID CCCD_UUID = UUID.fromString("00002902-0000-1000-8000-00805f9b34fb");
    private static final int DEFAULT_MTU = 23;
    private static final int ATT_HEADER = 3;
    private static final int MAX_ATTR_LEN = 512;

    /** Channel state. */
    public enum State { IDLE, CONNECTING, HANDSHAKING, READY, BACKOFF, DISCONNECTING, CLOSING, CLOSED }

    /** CCCD mode for {@link #setNotification}. */
    public enum NotifyMode { NOTIFICATION, INDICATION, DISABLE }

    /** Asynchronous result of one operation; invoked on the callback executor. */
    public interface Callback<T> {
        void onSuccess(T result);
        void onError(GattException error);
    }

    /** Channel-level events; invoked on the callback executor. */
    public interface Listener {
        /** @param cause why the channel left READY/left a state unexpectedly, else null */
        default void onStateChanged(State state, GattException cause) {}
        default void onMtuChanged(int mtu) {}
        /** @param value private copy owned by the receiver */
        default void onNotification(UUID service, UUID characteristic, byte[] value) {}
    }

    /** Immutable configuration. */
    public static final class Config {
        final int requestedMtu;
        final long opTimeoutMs, connectTimeoutMs, handshakeTimeoutMs, disconnectGraceMs, discoveryDelayMs;
        final int maxQueuedOps;
        final ReconnectPolicy reconnectPolicy;

        private Config(Builder b) {
            requestedMtu = b.requestedMtu; opTimeoutMs = b.opTimeoutMs;
            connectTimeoutMs = b.connectTimeoutMs; handshakeTimeoutMs = b.handshakeTimeoutMs;
            disconnectGraceMs = b.disconnectGraceMs; discoveryDelayMs = b.discoveryDelayMs;
            maxQueuedOps = b.maxQueuedOps; reconnectPolicy = b.reconnectPolicy;
        }

        public static final class Builder {
            private int requestedMtu = 247;
            private long opTimeoutMs = 10_000, connectTimeoutMs = 30_000, handshakeTimeoutMs = 15_000;
            private long disconnectGraceMs = 2_000, discoveryDelayMs = 0;
            private int maxQueuedOps = 64;
            private ReconnectPolicy reconnectPolicy = ReconnectPolicy.exponential(5, 500, 30_000);

            /** Desired MTU (23..517); 23 skips negotiation. Failure is non-fatal. */
            public Builder requestedMtu(int v) { requestedMtu = Math.max(DEFAULT_MTU, Math.min(517, v)); return this; }
            public Builder opTimeoutMs(long v) { opTimeoutMs = positive(v); return this; }
            public Builder connectTimeoutMs(long v) { connectTimeoutMs = positive(v); return this; }
            public Builder handshakeTimeoutMs(long v) { handshakeTimeoutMs = positive(v); return this; }
            public Builder disconnectGraceMs(long v) { disconnectGraceMs = positive(v); return this; }
            /** Delay before discoverServices(); some peripherals need it right after connecting/bonding. */
            public Builder discoveryDelayMs(long v) { discoveryDelayMs = Math.max(0, v); return this; }
            /** Max operations in flight + queued; beyond this calls fail with QUEUE_FULL. */
            public Builder maxQueuedOps(int v) { if (v < 1) throw new IllegalArgumentException(); maxQueuedOps = v; return this; }
            public Builder reconnectPolicy(ReconnectPolicy p) { reconnectPolicy = p; return this; }
            public Config build() { return new Config(this); }
            private static long positive(long v) { if (v <= 0) throw new IllegalArgumentException(); return v; }
        }
    }

    // ---------------------------------------------------------------- internals

    private enum OpType { READ, WRITE, NOTIFY, MTU }

    private static final class Op {
        final OpType type;
        final UUID service, characteristic;
        final byte[] data;
        final boolean withResponse;
        final NotifyMode mode;
        final int mtu;
        final Callback<Object> callback;
        final AtomicBoolean completed = new AtomicBoolean();
        BluetoothGattCharacteristic target; // resolved at start time, used for correlation

        Op(OpType type, UUID service, UUID characteristic, byte[] data, boolean withResponse,
           NotifyMode mode, int mtu, Callback<Object> callback) {
            this.type = type; this.service = service; this.characteristic = characteristic;
            this.data = data; this.withResponse = withResponse; this.mode = mode;
            this.mtu = mtu; this.callback = callback;
        }
    }

    private final Context appContext;
    private final BluetoothDevice device;
    private final Config cfg;
    private final Executor callbackExecutor;
    private final Listener listener;
    private final ScheduledThreadPoolExecutor loop;
    private final GattCb gattCb = new GattCb();

    // Cross-thread visible
    private volatile State state = State.IDLE;
    private volatile int mtu = DEFAULT_MTU;
    private volatile BluetoothGatt gatt;
    private volatile boolean eventsEnabled = true;
    private volatile boolean accepting = true;
    private volatile List<BluetoothGattService> services = Collections.emptyList();
    private final AtomicInteger admitted = new AtomicInteger();
    private final AtomicBoolean closeRequested = new AtomicBoolean();

    // Channel-thread confined
    private final ArrayDeque<Op> queue = new ArrayDeque<>();
    private Op current;
    private boolean userWantsConnection;
    private boolean awaitingMtu;
    private int attempt;
    private ScheduledFuture<?> opTimer, phaseTimer, reconnectTimer;

    /**
     * @param context any context; the application context is retained, never the argument
     * @param callbackExecutor executor for all results/events (should be serial)
     * @param listener optional channel listener
     */
    public BluetoothGattChannel(Context context, BluetoothDevice device, Config config,
                                Executor callbackExecutor, Listener listener) {
        if (context == null || device == null || config == null || callbackExecutor == null)
            throw new NullPointerException();
        this.appContext = context.getApplicationContext();
        this.device = device;
        this.cfg = config;
        this.callbackExecutor = callbackExecutor;
        this.listener = listener;
        final String name = "gatt-channel-" + device.getAddress();
        this.loop = new ScheduledThreadPoolExecutor(1, new ThreadFactory() {
            @Override public Thread newThread(Runnable r) {
                Thread t = new Thread(r, name);
                t.setDaemon(true);
                return t;
            }
        });
        loop.setRemoveOnCancelPolicy(true);                       // cancelled timers don't pile up
        loop.setExecuteExistingDelayedTasksAfterShutdownPolicy(false);
    }

    // ---------------------------------------------------------------- public API

    public State getState() { return state; }
    public boolean isReady() { return state == State.READY; }
    /** Negotiated ATT MTU (23 until negotiated; reset to 23 on link loss). */
    public int getMtu() { return mtu; }
    /** Largest value that fits one write-without-response / notification: MTU - 3. */
    public int getMaxPayloadSize() { return mtu - ATT_HEADER; }
    /** Snapshot of discovered services; empty until READY. Elements are framework objects: read-only use. */
    public List<BluetoothGattService> getServices() { return services; }

    /** Starts connecting (no-op unless IDLE). Progress is reported through {@link Listener}. */
    public void connect() {
        post(new Runnable() { @Override public void run() {
            if (state != State.IDLE) return;
            userWantsConnection = true;
            attempt = 0;
            startConnect();
        }});
    }

    /** Gracefully disconnects; pending operations fail with DISCONNECTED. The channel can be reused. */
    public void disconnect() {
        post(new Runnable() { @Override public void run() {
            userWantsConnection = false;
            cancel(reconnectTimer);
            switch (state) {
                case IDLE: case DISCONNECTING: case CLOSING: case CLOSED: return;
                case BACKOFF:
                    failAll(GattException.disconnected(GattException.STATUS_NONE));
                    setState(State.IDLE, null);
                    return;
                default:
                    beginDisconnect(State.DISCONNECTING);
            }
        }});
    }

    /**
     * Terminal, idempotent, non-blocking shutdown. Pending ops fail with CHANNEL_CLOSED, the
     * {@code BluetoothGatt} is closed, timers and the channel thread are released, and no
     * callbacks are delivered after the final {@code CLOSED} state event.
     */
    @Override public void close() {
        if (!closeRequested.compareAndSet(false, true)) return;
        accepting = false;
        post(new Runnable() { @Override public void run() {
            userWantsConnection = false;
            cancel(reconnectTimer);
            failAll(GattException.closed());
            if (gatt != null && state != State.CLOSED) {
                beginDisconnect(State.CLOSING);
            } else {
                finalizeClose();
            }
        }});
    }

    /** Reads a characteristic. */
    public void read(UUID service, UUID characteristic, Callback<byte[]> cb) {
        if (!valid(service, characteristic, cb)) return;
        submit(new Op(OpType.READ, service, characteristic, null, false, null, 0, erase(cb)), cb);
    }

    /** Writes a characteristic (max 512 bytes; without response additionally limited to MTU-3). */
    public void write(UUID service, UUID characteristic, byte[] value, boolean withResponse, Callback<Void> cb) {
        if (!valid(service, characteristic, cb)) return;
        if (value == null || value.length > MAX_ATTR_LEN) {
            deliverError(cb, GattException.invalid("value null or > 512 bytes"));
            return;
        }
        submit(new Op(OpType.WRITE, service, characteristic, value.clone(), withResponse, null, 0, erase(cb)), cb);
    }

    /** Enables/disables notifications or indications by writing the CCCD. */
    public void setNotification(UUID service, UUID characteristic, NotifyMode mode, Callback<Void> cb) {
        if (!valid(service, characteristic, cb)) return;
        if (mode == null) { deliverError(cb, GattException.invalid("mode")); return; }
        submit(new Op(OpType.NOTIFY, service, characteristic, null, false, mode, 0, erase(cb)), cb);
    }

    /** Requests a new MTU; the callback receives the MTU the peer granted. */
    public void requestMtu(int requested, Callback<Integer> cb) {
        if (requested < DEFAULT_MTU || requested > 517) { deliverError(cb, GattException.invalid("mtu 23..517")); return; }
        submit(new Op(OpType.MTU, null, null, null, false, null, requested, erase(cb)), cb);
    }

    // ---------------------------------------------------------------- admission

    @SuppressWarnings("unchecked")
    private static Callback<Object> erase(Callback<?> cb) { return (Callback<Object>) cb; }

    private boolean valid(UUID s, UUID c, Callback<?> cb) {
        if (s == null || c == null) { deliverError(cb, GattException.invalid("uuid null")); return false; }
        return true;
    }

    private void submit(final Op op, Callback<?> cb) {
        if (!accepting) { deliverError(cb, GattException.closed()); return; }
        if (!tryAdmit()) { deliverError(cb, GattException.queueFull()); return; }
        try {
            loop.execute(new Runnable() { @Override public void run() { enqueue(op); } });
        } catch (RejectedExecutionException e) {
            complete(op, null, GattException.closed());
        }
    }

    private boolean tryAdmit() {
        for (;;) {
            int n = admitted.get();
            if (n >= cfg.maxQueuedOps) return false;
            if (admitted.compareAndSet(n, n + 1)) return true;
        }
    }

    // ---------------------------------------------------------------- channel thread: connection

    private void post(Runnable r) {
        try { loop.execute(r); } catch (RejectedExecutionException ignored) { /* closed */ }
    }

    private void setState(State s, GattException cause) {
        if (state == s && cause == null) return;
        state = s;
        final State fs = s; final GattException fc = cause;
        dispatchEvent(new Runnable() { @Override public void run() { listener.onStateChanged(fs, fc); } });
    }

    private void startConnect() {
        setState(State.CONNECTING, null);
        try {
            // API 23+ overload with explicit transport; callbacks arrive on a Binder thread.
            BluetoothGatt g = device.connectGatt(appContext, false, gattCb, BluetoothDevice.TRANSPORT_LE);
            if (g == null) { onLinkDown(GattException.startFailed("connectGatt", null)); return; }
            gatt = g;
            armPhaseTimer(cfg.connectTimeoutMs, "connect");
        } catch (RuntimeException e) { // e.g. SecurityException without BLUETOOTH_CONNECT
            onLinkDown(GattException.startFailed("connectGatt", e));
        }
    }

    private void beginHandshake(final BluetoothGatt g) {
        setState(State.HANDSHAKING, null);
        armPhaseTimer(cfg.handshakeTimeoutMs, "handshake");
        try {
            if (cfg.requestedMtu > DEFAULT_MTU && g.requestMtu(cfg.requestedMtu)) {
                awaitingMtu = true;
                return;
            }
        } catch (RuntimeException e) {
            Log.w(TAG, "requestMtu failed; continuing with default MTU", e);
        }
        discover(g);
    }

    private void discover(final BluetoothGatt g) {
        awaitingMtu = false;
        Runnable r = new Runnable() { @Override public void run() {
            if (g != gatt || state != State.HANDSHAKING) return;
            try {
                if (!g.discoverServices()) onLinkDown(GattException.startFailed("discoverServices", null));
            } catch (RuntimeException e) {
                onLinkDown(GattException.startFailed("discoverServices", e));
            }
        }};
        if (cfg.discoveryDelayMs > 0) loop.schedule(r, cfg.discoveryDelayMs, TimeUnit.MILLISECONDS);
        else r.run();
    }

    private void enterReady(BluetoothGatt g) {
        cancel(phaseTimer);
        attempt = 0;
        List<BluetoothGattService> s = g.getServices();
        services = Collections.unmodifiableList(new ArrayList<>(s));
        setState(State.READY, null);
        pump();
    }

    /** Graceful local disconnect; completion (or the grace timer) funnels into onLinkDown. */
    private void beginDisconnect(State next) {
        setState(next, null);
        BluetoothGatt g = gatt;
        if (g == null) { onLinkDown(null); return; }
        failAll(next == State.CLOSING ? GattException.closed() : GattException.disconnected(GattException.STATUS_NONE));
        try { g.disconnect(); } catch (RuntimeException e) { Log.w(TAG, "disconnect failed", e); }
        armPhaseTimer(cfg.disconnectGraceMs, "disconnect");
    }

    /**
     * Single exit point for "the link is gone": releases the Gatt, fails pending work and decides
     * between IDLE, BACKOFF (retry) and CLOSED.
     *
     * @param cause null when the teardown was requested locally
     */
    private void onLinkDown(GattException cause) {
        cancel(opTimer); cancel(phaseTimer);
        closeGatt();
        mtu = DEFAULT_MTU;
        awaitingMtu = false;
        services = Collections.emptyList();
        failAll(state == State.CLOSING ? GattException.closed()
                : cause != null ? cause : GattException.disconnected(GattException.STATUS_NONE));

        if (state == State.CLOSING || closeRequested.get()) { finalizeClose(); return; }
        if (!userWantsConnection || cause == null) { setState(State.IDLE, null); return; }

        if (cause.isTransient() && attempt < cfg.reconnectPolicy.maxRetries()) {
            long delay = cfg.reconnectPolicy.delayMillis(attempt++);
            setState(State.BACKOFF, cause);
            reconnectTimer = loop.schedule(new Runnable() { @Override public void run() {
                if (state == State.BACKOFF && userWantsConnection) startConnect();
            }}, delay, TimeUnit.MILLISECONDS);
        } else {
            userWantsConnection = false; // give up; caller may connect() again
            setState(State.IDLE, cause);
        }
    }

    private void closeGatt() {
        BluetoothGatt g = gatt;
        gatt = null; // makes any late callback from g stale
        if (g != null) {
            try { g.close(); } catch (RuntimeException e) { Log.w(TAG, "close failed", e); }
        }
    }

    private void finalizeClose() {
        cancel(opTimer); cancel(phaseTimer); cancel(reconnectTimer);
        closeGatt();
        failAll(GattException.closed());
        state = State.CLOSED;
        // The CLOSED event is the last thing delivered; it mutes the listener after running.
        try {
            callbackExecutor.execute(new Runnable() { @Override public void run() {
                try { if (listener != null) listener.onStateChanged(State.CLOSED, null); }
                catch (RuntimeException e) { Log.e(TAG, "listener threw", e); }
                finally { eventsEnabled = false; }
            }});
        } catch (RejectedExecutionException e) { eventsEnabled = false; }
        loop.shutdown();
    }

    private static void cancel(ScheduledFuture<?> f) { if (f != null) f.cancel(false); }

    private void armPhaseTimer(long ms, final String what) {
        cancel(phaseTimer);
        final BluetoothGatt g = gatt;
        phaseTimer = loop.schedule(new Runnable() { @Override public void run() {
            if (g != gatt) return;
            onLinkDown(state == State.DISCONNECTING || state == State.CLOSING ? null : GattException.timeout(what));
        }}, ms, TimeUnit.MILLISECONDS);
    }

    // ---------------------------------------------------------------- channel thread: operations

    private void enqueue(Op op) {
        switch (state) {
            case CLOSING: case CLOSED: complete(op, null, GattException.closed()); return;
            case IDLE: case DISCONNECTING: complete(op, null, GattException.notConnected()); return;
            default: queue.addLast(op); pump();
        }
    }

    private void pump() {
        while (state == State.READY && current == null) {
            Op op = queue.pollFirst();
            if (op == null) return;
            if (op.completed.get()) continue;
            current = op;
            try {
                startOp(op);
                armOpTimer(op);
            } catch (GattException e) {
                current = null;
                complete(op, null, e);
            } catch (RuntimeException e) {
                current = null;
                complete(op, null, GattException.startFailed(op.type.name(), e));
            }
        }
    }

    private void startOp(Op op) throws GattException {
        BluetoothGatt g = gatt;
        if (g == null) throw GattException.notConnected();
        boolean ok;
        switch (op.type) {
            case MTU:
                ok = g.requestMtu(op.mtu);
                break;
            case READ: {
                BluetoothGattCharacteristic c = find(g, op);
                if ((c.getProperties() & BluetoothGattCharacteristic.PROPERTY_READ) == 0)
                    throw GattException.invalid("characteristic not readable");
                op.target = c;
                ok = g.readCharacteristic(c);
                break;
            }
            case WRITE: {
                BluetoothGattCharacteristic c = find(g, op);
                int need = op.withResponse ? BluetoothGattCharacteristic.PROPERTY_WRITE
                                           : BluetoothGattCharacteristic.PROPERTY_WRITE_NO_RESPONSE;
                if ((c.getProperties() & need) == 0) throw GattException.invalid("write type not supported");
                if (!op.withResponse && op.data.length > mtu - ATT_HEADER)
                    throw GattException.invalid("payload exceeds MTU-3 for write without response");
                op.target = c;
                ok = writeCharacteristic(g, c, op.data, op.withResponse
                        ? BluetoothGattCharacteristic.WRITE_TYPE_DEFAULT
                        : BluetoothGattCharacteristic.WRITE_TYPE_NO_RESPONSE);
                break;
            }
            case NOTIFY: {
                BluetoothGattCharacteristic c = find(g, op);
                BluetoothGattDescriptor cccd = c.getDescriptor(CCCD_UUID);
                if (cccd == null) throw GattException.invalid("no CCCD");
                byte[] v;
                switch (op.mode) {
                    case NOTIFICATION:
                        if ((c.getProperties() & BluetoothGattCharacteristic.PROPERTY_NOTIFY) == 0)
                            throw GattException.invalid("notify not supported");
                        v = BluetoothGattDescriptor.ENABLE_NOTIFICATION_VALUE; break;
                    case INDICATION:
                        if ((c.getProperties() & BluetoothGattCharacteristic.PROPERTY_INDICATE) == 0)
                            throw GattException.invalid("indicate not supported");
                        v = BluetoothGattDescriptor.ENABLE_INDICATION_VALUE; break;
                    default:
                        v = BluetoothGattDescriptor.DISABLE_NOTIFICATION_VALUE;
                }
                boolean enable = op.mode != NotifyMode.DISABLE;
                if (!g.setCharacteristicNotification(c, enable)) throw GattException.startFailed("setCharacteristicNotification", null);
                op.target = c;
                ok = writeDescriptor(g, cccd, v);
                if (!ok && enable) g.setCharacteristicNotification(c, false); // roll back local flag
                break;
            }
            default: throw new AssertionError();
        }
        if (!ok) throw GattException.startFailed(op.type.name(), null);
    }

    private static BluetoothGattCharacteristic find(BluetoothGatt g, Op op) throws GattException {
        BluetoothGattService s = g.getService(op.service);
        if (s == null) throw GattException.missing(GattException.Kind.SERVICE_NOT_FOUND, "service " + op.service);
        BluetoothGattCharacteristic c = s.getCharacteristic(op.characteristic);
        if (c == null) throw GattException.missing(GattException.Kind.CHARACTERISTIC_NOT_FOUND, "characteristic " + op.characteristic);
        return c;
    }

    @SuppressWarnings("deprecation")
    private static boolean writeCharacteristic(BluetoothGatt g, BluetoothGattCharacteristic c, byte[] v, int type) {
        if (Build.VERSION.SDK_INT >= Build.VERSION_CODES.TIRAMISU)
            return g.writeCharacteristic(c, v, type) == BluetoothStatusCodes.SUCCESS;
        c.setWriteType(type);
        c.setValue(v);
        return g.writeCharacteristic(c);
    }

    @SuppressWarnings("deprecation")
    private static boolean writeDescriptor(BluetoothGatt g, BluetoothGattDescriptor d, byte[] v) {
        if (Build.VERSION.SDK_INT >= Build.VERSION_CODES.TIRAMISU)
            return g.writeDescriptor(d, v) == BluetoothStatusCodes.SUCCESS;
        d.setValue(v);
        return g.writeDescriptor(d);
    }

    private void armOpTimer(final Op op) {
        cancel(opTimer);
        opTimer = loop.schedule(new Runnable() { @Override public void run() {
            if (current != op) return;
            current = null;
            complete(op, null, GattException.timeout(op.type.name()));
            // A hung request leaves the stack in an unknown state: recycle the link.
            onLinkDown(GattException.timeout("link recycled after " + op.type.name()));
        }}, cfg.opTimeoutMs, TimeUnit.MILLISECONDS);
    }

    /** Completes the in-flight op if {@code matches}, then starts the next one. */
    private void finishCurrent(Op expected, int status, Object result) {
        if (current == null || current != expected) return; // late/stale/duplicate response
        cancel(opTimer);
        Op op = current;
        current = null;
        if (status == BluetoothGatt.GATT_SUCCESS) complete(op, result, null);
        else {
            if (op.type == OpType.NOTIFY && op.mode != NotifyMode.DISABLE && gatt != null && op.target != null)
                gatt.setCharacteristicNotification(op.target, false); // roll back local flag
            complete(op, null, GattException.gattStatus(status));
        }
        pump();
    }

    private void failAll(GattException cause) {
        cancel(opTimer);
        Op c = current;
        current = null;
        if (c != null) complete(c, null, cause);
        Op op;
        while ((op = queue.pollFirst()) != null) complete(op, null, cause);
    }

    private void complete(final Op op, final Object result, final GattException err) {
        if (!op.completed.compareAndSet(false, true)) return;
        admitted.decrementAndGet();
        if (op.callback == null) return;
        try {
            callbackExecutor.execute(new Runnable() { @Override public void run() {
                try {
                    if (err == null) op.callback.onSuccess(result); else op.callback.onError(err);
                } catch (RuntimeException e) { Log.e(TAG, "callback threw", e); }
            }});
        } catch (RejectedExecutionException ignored) { /* app executor gone */ }
    }

    private void deliverError(final Callback<?> cb, final GattException e) {
        if (cb == null) return;
        try {
            callbackExecutor.execute(new Runnable() { @Override public void run() {
                try { cb.onError(e); } catch (RuntimeException ex) { Log.e(TAG, "callback threw", ex); }
            }});
        } catch (RejectedExecutionException ignored) { }
    }

    private void dispatchEvent(final Runnable r) {
        if (listener == null || !eventsEnabled) return;
        try {
            callbackExecutor.execute(new Runnable() { @Override public void run() {
                if (!eventsEnabled) return; // nothing after CLOSED
                try { r.run(); } catch (RuntimeException e) { Log.e(TAG, "listener threw", e); }
            }});
        } catch (RejectedExecutionException ignored) { }
    }

    private static boolean same(BluetoothGattCharacteristic a, BluetoothGattCharacteristic b) {
        return a != null && b != null
                && a.getUuid().equals(b.getUuid())
                && a.getInstanceId() == b.getInstanceId()
                && a.getService().getUuid().equals(b.getService().getUuid());
    }

    // ---------------------------------------------------------------- Binder callbacks

    /** Package-private for tests (drive callbacks without hardware). */
    BluetoothGattCallback gattCallback() { return gattCb; }

    private final class GattCb extends BluetoothGattCallback {

        @Override public void onConnectionStateChange(final BluetoothGatt g, final int status, final int newState) {
            post(new Runnable() { @Override public void run() {
                if (g != gatt) return; // stale object from an earlier link
                if (status == BluetoothGatt.GATT_SUCCESS && newState == BluetoothProfile.STATE_CONNECTED) {
                    if (state == State.CONNECTING) beginHandshake(g);
                } else if (newState == BluetoothProfile.STATE_DISCONNECTED || status != BluetoothGatt.GATT_SUCCESS) {
                    boolean requested = state == State.DISCONNECTING || state == State.CLOSING;
                    onLinkDown(requested ? null : GattException.disconnected(status));
                }
            }});
        }

        @Override public void onMtuChanged(final BluetoothGatt g, final int newMtu, final int status) {
            post(new Runnable() { @Override public void run() {
                if (g != gatt) return;
                if (status == BluetoothGatt.GATT_SUCCESS) {
                    mtu = newMtu;
                    dispatchEvent(new Runnable() { @Override public void run() { listener.onMtuChanged(newMtu); } });
                }
                if (state == State.HANDSHAKING && awaitingMtu) {
                    discover(g); // MTU failure is non-fatal
                } else if (current != null && current.type == OpType.MTU) {
                    finishCurrent(current, status, newMtu);
                }
            }});
        }

        @Override public void onServicesDiscovered(final BluetoothGatt g, final int status) {
            post(new Runnable() { @Override public void run() {
                if (g != gatt || state != State.HANDSHAKING) return;
                if (status == BluetoothGatt.GATT_SUCCESS) enterReady(g);
                else onLinkDown(GattException.discoveryFailed(status));
            }});
        }

        // API < 33
        @Override @SuppressWarnings("deprecation")
        public void onCharacteristicRead(BluetoothGatt g, BluetoothGattCharacteristic c, int status) {
            byte[] v = c.getValue();
            handleRead(g, c, v == null ? new byte[0] : v.clone(), status);
        }

        // API 33+ (the framework calls only this one there)
        @Override public void onCharacteristicRead(BluetoothGatt g, BluetoothGattCharacteristic c, byte[] value, int status) {
            handleRead(g, c, value == null ? new byte[0] : value.clone(), status);
        }

        private void handleRead(final BluetoothGatt g, final BluetoothGattCharacteristic c, final byte[] v, final int status) {
            post(new Runnable() { @Override public void run() {
                if (g != gatt) return;
                Op op = current;
                if (op != null && op.type == OpType.READ && same(op.target, c)) finishCurrent(op, status, v);
            }});
        }

        @Override public void onCharacteristicWrite(final BluetoothGatt g, final BluetoothGattCharacteristic c, final int status) {
            post(new Runnable() { @Override public void run() {
                if (g != gatt) return;
                Op op = current;
                if (op != null && op.type == OpType.WRITE && same(op.target, c)) finishCurrent(op, status, null);
            }});
        }

        @Override public void onDescriptorWrite(final BluetoothGatt g, final BluetoothGattDescriptor d, final int status) {
            post(new Runnable() { @Override public void run() {
                if (g != gatt) return;
                Op op = current;
                if (op != null && op.type == OpType.NOTIFY && CCCD_UUID.equals(d.getUuid())
                        && same(op.target, d.getCharacteristic())) finishCurrent(op, status, null);
            }});
        }

        // API < 33
        @Override @SuppressWarnings("deprecation")
        public void onCharacteristicChanged(BluetoothGatt g, BluetoothGattCharacteristic c) {
            byte[] v = c.getValue(); // shared buffer: must copy before leaving the Binder thread
            handleNotification(g, c, v == null ? new byte[0] : v.clone());
        }

        // API 33+
        @Override public void onCharacteristicChanged(BluetoothGatt g, BluetoothGattCharacteristic c, byte[] value) {
            handleNotification(g, c, value == null ? new byte[0] : value.clone());
        }

        /** Low-latency path: no hop through the channel thread, one hop to the callback executor. */
        private void handleNotification(BluetoothGatt g, BluetoothGattCharacteristic c, final byte[] v) {
            if (g != gatt || !eventsEnabled || listener == null) return;
            final UUID s = c.getService().getUuid();
            final UUID ch = c.getUuid();
            dispatchEvent(new Runnable() { @Override public void run() { listener.onNotification(s, ch, v); } });
        }
    }
}
