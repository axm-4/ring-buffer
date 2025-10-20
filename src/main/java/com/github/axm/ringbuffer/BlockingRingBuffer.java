package com.github.axm.ringbuffer;

/**
 * A specification for a ring-buffer data structure implementation that blocks writer threads if the buffer is full
 * and blocks the reading threads if the buffer is empty.
 * @param <E> Element type;
 */
public interface BlockingRingBuffer<E> {
    /**
     * Puts an element into the buffer. The method is waiting if there is no available effaceable storage available.
     * @param item An item to put into the buffer.
     */
    void add(E item) throws InterruptedException;

    /**
     * Get capacity of the buffer.
     */
    int getCapacity();

    /**
     * Returns the next available element for reading in the buffer. The method is waiting of there are no
     * elements to read.
     */
    E next() throws InterruptedException;
}
