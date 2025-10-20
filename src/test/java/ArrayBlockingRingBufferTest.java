import com.github.axm.ringbuffer.impl.ArrayBlockingRingBuffer;
import org.junit.jupiter.api.Test;

import java.time.Duration;
import java.time.temporal.ChronoUnit;
import java.util.concurrent.*;

import static org.junit.jupiter.api.Assertions.assertEquals;

public class ArrayBlockingRingBufferTest {
    @Test
    void testPutAndTakeSingleThread() throws InterruptedException {
        ArrayBlockingRingBuffer<Integer> buffer = new ArrayBlockingRingBuffer<>(3);

        buffer.add(10);
        buffer.add(20);


        int first = buffer.next();
        int second = buffer.next();

        assertEquals(10, first);
        assertEquals(20, second);
    }

    @Test
    void testGetCapacity() {
        ArrayBlockingRingBuffer<Integer> buffer = new ArrayBlockingRingBuffer<>(100);
        assertEquals(100, buffer.getCapacity());
    }

    @Test
    void testConcurrentPutTake() throws InterruptedException, ExecutionException {
        ArrayBlockingRingBuffer<Integer> buffer = new ArrayBlockingRingBuffer<>(100);

        final int totalElements = 1000;
        try (ExecutorService executor = Executors.newFixedThreadPool(2)) {

            // Producer
            Runnable producer = () -> {
                try {
                    for (int i = 0; i < totalElements; i++) {
                        buffer.add(i);
                    }
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                }
            };

            // Consumer
            Callable<Integer> consumer = () -> {
                int sum = 0;
                for (int i = 0; i < totalElements; i++) {
                    sum += buffer.next();
                }
                return sum;
            };

            Future<?> producerFuture = executor.submit(producer);
            Future<Integer> consumerFuture = executor.submit(consumer);

            producerFuture.get();
            int consumedSum = consumerFuture.get();

            // Sum of 0..999 = 499500
            assertEquals(499500, consumedSum);

            executor.shutdownNow();
        }
    }

    @Test
    void testWriteMoreThanCapacity_ThreadIsWaiting() throws InterruptedException {
        final int capacity = 10;
        ArrayBlockingRingBuffer<Integer> buffer = new ArrayBlockingRingBuffer<>(capacity);

        Thread thread = new Thread(() -> {
            try {
                for (int i = 0; i < capacity + 1; i++) {
                    buffer.add(i);
                }
            } catch (InterruptedException e) {
                throw new RuntimeException(e);
            }
        });

        thread.start();

        thread.join(Duration.of(1, ChronoUnit.SECONDS));

        assertEquals(Thread.State.WAITING, thread.getState());
    }
}