import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicInteger;
 
public class Main {
 
    static final int QUEUE_CAPACITY = 20;
    static final int NUM_PRODUCERS  = 3;
    static final int NUM_CONSUMERS  = 5;
    static final int ITEMS_PER_PROD = 10;
    static final int POISON_PILL    = -1;
 
    static BlockingQueue<Integer> queue =
        new LinkedBlockingQueue<>(QUEUE_CAPACITY);
 
    static AtomicInteger totalProduced = new AtomicInteger(0);
    static AtomicInteger totalConsumed = new AtomicInteger(0);
 
    static class Producer implements Runnable {
        private final int id;
        Producer(int id) { this.id = id; }
        @Override
        public void run() {
            try {
                for (int i = 0; i < ITEMS_PER_PROD; i++) {
                    int item = id * 100 + i;
                    queue.put(item);
                    totalProduced.incrementAndGet();
                    System.out.printf("[Producer-%d] Produced: %d  Queue:%d%n",
                        id, item, queue.size());
                    Thread.sleep(50);
                }
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
        }
    }
 
    static class Consumer implements Runnable {
        private final int id;
        Consumer(int id) { this.id = id; }
        @Override
        public void run() {
            try {
                while (true) {
                    int item = queue.take();
                    if (item == POISON_PILL) {
                        queue.put(POISON_PILL);
                        break;
                    }
                    totalConsumed.incrementAndGet();
                    System.out.printf("  [Consumer-%d] Consumed: %d  Queue:%d%n",
                        id, item, queue.size());
                    Thread.sleep(80);
                }
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
        }
    }
 
    public static void main(String[] args) throws Exception {
        System.out.println("=== Producer-Consumer Thread Pool ===");
        System.out.println("Producers: " + NUM_PRODUCERS +
            "  Consumers: " + NUM_CONSUMERS +
            "  Queue: " + QUEUE_CAPACITY);
        System.out.println("-".repeat(55));
 
        ExecutorService pool = Executors.newFixedThreadPool(
            NUM_PRODUCERS + NUM_CONSUMERS);
 
        long start = System.currentTimeMillis();
 
        for (int i = 1; i <= NUM_PRODUCERS; i++)
            pool.submit(new Producer(i));
 
        for (int i = 1; i <= NUM_CONSUMERS; i++)
            pool.submit(new Consumer(i));
 
        pool.shutdown();
        pool.awaitTermination(30, TimeUnit.SECONDS);
        queue.put(POISON_PILL);
 
        long elapsed = System.currentTimeMillis() - start;
        System.out.println("-".repeat(55));
        System.out.println("Total Produced : " + totalProduced.get());
        System.out.println("Total Consumed : " + totalConsumed.get());
        System.out.println("Time Elapsed   : " + elapsed + " ms");
        System.out.println("Status         : " +
            (totalProduced.get()==totalConsumed.get() ? "SUCCESS":"MISMATCH"));
    }
}