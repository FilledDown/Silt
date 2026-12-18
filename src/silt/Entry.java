package silt;

// value == null means the key was deleted
record Entry(byte[] key, byte[] value) {
    boolean deleted() {
        return value == null;
    }
}
