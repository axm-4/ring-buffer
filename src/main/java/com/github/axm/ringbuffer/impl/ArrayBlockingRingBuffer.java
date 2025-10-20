package com.github.axm.ringbuffer.impl;

import com.github.axm.ringbuffer.BlockingRingBuffer;

import java.util.Arrays;
import java.util.concurrent.locks.Condition;
import java.util.concurrent.locks.Lock;
import java.util.concurrent.locks.ReentrantLock;

/**
 * A fixed size thread-safe array backed implementation of the {@link BlockingRingBuffer}.
 * @param <E> Element type.
 */
public class ArrayBlockingRingBuffer<E> implements BlockingRingBuffer<E> {
    private final Lock lock = new ReentrantLock();
    private final Condition canWrite = lock.newCondition();
    private final Condition canRead = lock.newCondition();
    private final Object[] storage;
    private final int capacity;

    private int readingIndex = 0;
    private int writingIndex = 0;

    public ArrayBlockingRingBuffer(int capacity) {
        if (capacity < 1) {
            throw new IllegalArgumentException();
        }
        this.capacity = capacity;
        this.storage = new Object[capacity + 1];
    }

    @Override
    public void add(E item) throws InterruptedException {
        lock.lock();
        try {
            while ((writingIndex + 1) % storage.length == readingIndex) { // is full
                canWrite.await();
            }
            storage[writingIndex] = item;
            writingIndex = (writingIndex + 1) % storage.length;
            canRead.signal();
        } finally {
            lock.unlock();
        }
    }

    @Override
    public int getCapacity() {
        return this.capacity;
    }

    @Override
    public E next() throws InterruptedException {
        lock.lock();
        try {
            while (readingIndex == writingIndex) { // no data to read yet
                canRead.await();
            }
            E item = (E) storage[readingIndex];
            readingIndex = (readingIndex + 1) % storage.length;
            canWrite.signal();
            return item;
        } finally {
            lock.unlock();
        }
    }

    @Override
    public String toString() {
        return Arrays.toString(this.storage);
    }
}
