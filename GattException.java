package com.example.ble;

import android.bluetooth.BluetoothGatt;

/**
 * Failure reported by {@link BluetoothGattChannel}. Carries a {@link Kind}, the raw GATT status
 * (or {@link #STATUS_NONE}) and a transient/permanent classification that callers and the
 * channel's reconnect logic use to decide whether retrying can help.
 */
public final class GattException extends Exception {

    /** Category of failure. */
    public enum Kind {
        /** Channel closed (or closing); no further operations are accepted. */
        CHANNEL_CLOSED,
        /** No connection and none being established. */
        NOT_CONNECTED,
        /** Link dropped while the operation was pending or queued. */
        DISCONNECTED,
        /** Back-pressure: too many pending operations. */
        QUEUE_FULL,
        /** The peer (or local stack) did not answer in time. */
        TIMEOUT,
        /** The framework refused to start the request (returned false / threw). */
        START_FAILED,
        /** The peer answered with a non-success ATT/GATT status. */
        GATT_STATUS,
        SERVICE_NOT_FOUND,
        CHARACTERISTIC_NOT_FOUND,
        INVALID_ARGUMENT,
        DISCOVERY_FAILED
    }

    /** Used when no GATT status applies (local failures). */
    public static final int STATUS_NONE = -1;

    private final Kind kind;
    private final int status;
    private final boolean transientFailure;

    GattException(Kind kind, int status, boolean transientFailure, String msg, Throwable cause) {
        super(msg + (status != STATUS_NONE ? " (status=" + status + ")" : ""), cause);
        this.kind = kind;
        this.status = status;
        this.transientFailure = transientFailure;
    }

    public Kind getKind() { return kind; }

    /** Raw {@code BluetoothGatt} status, or {@link #STATUS_NONE}. */
    public int getStatus() { return status; }

    /** True if retrying the same request later may succeed (link flaps, 133, timeouts...). */
    public boolean isTransient() { return transientFailure; }

    /**
     * Classifies a GATT status. Statuses that describe a defect in the request or missing
     * security are permanent; everything else (including undocumented values such as 133
     * {@code GATT_ERROR}, 8 supervision timeout, 19/22 terminate, 62 connection failed) is
     * considered transient.
     */
    static boolean isTransientStatus(int status) {
        switch (status) {
            case BluetoothGatt.GATT_SUCCESS:
            case BluetoothGatt.GATT_READ_NOT_PERMITTED:
            case BluetoothGatt.GATT_WRITE_NOT_PERMITTED:
            case BluetoothGatt.GATT_INSUFFICIENT_AUTHENTICATION:
            case BluetoothGatt.GATT_REQUEST_NOT_SUPPORTED:
            case BluetoothGatt.GATT_INVALID_OFFSET:
            case BluetoothGatt.GATT_INVALID_ATTRIBUTE_LENGTH:
            case BluetoothGatt.GATT_INSUFFICIENT_ENCRYPTION:
                return false;
            default:
                return true;
        }
    }

    static GattException closed() {
        return new GattException(Kind.CHANNEL_CLOSED, STATUS_NONE, false, "Channel closed", null);
    }
    static GattException notConnected() {
        return new GattException(Kind.NOT_CONNECTED, STATUS_NONE, false, "Not connected", null);
    }
    static GattException disconnected(int status) {
        return new GattException(Kind.DISCONNECTED, status, isTransientStatus(status), "Link lost", null);
    }
    static GattException queueFull() {
        return new GattException(Kind.QUEUE_FULL, STATUS_NONE, true, "Operation queue full", null);
    }
    static GattException timeout(String what) {
        return new GattException(Kind.TIMEOUT, STATUS_NONE, true, "Timeout: " + what, null);
    }
    static GattException startFailed(String what, Throwable cause) {
        boolean perm = cause instanceof SecurityException;
        return new GattException(Kind.START_FAILED, STATUS_NONE, !perm, "Could not start " + what, cause);
    }
    static GattException gattStatus(int status) {
        return new GattException(Kind.GATT_STATUS, status, isTransientStatus(status), "GATT error", null);
    }
    static GattException discoveryFailed(int status) {
        return new GattException(Kind.DISCOVERY_FAILED, status, isTransientStatus(status), "Service discovery failed", null);
    }
    static GattException invalid(String msg) {
        return new GattException(Kind.INVALID_ARGUMENT, STATUS_NONE, false, msg, null);
    }
    static GattException missing(Kind kind, String msg) {
        return new GattException(kind, STATUS_NONE, false, msg, null);
    }
}
