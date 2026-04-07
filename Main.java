import java.io.*;
import java.util.*;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicInteger;

public class PriyaProject {

    static final int QUEUE_CAPACITY = 20;
    static final int NUM_CONSUMERS = 5;
    static final Task POISON_PILL = new Task("END", -1, "NONE", -1, "");

    static BlockingQueue<Task> queue = new LinkedBlockingQueue<>(QUEUE_CAPACITY);
    static AtomicInteger totalProduced = new AtomicInteger(0);
    static AtomicInteger totalConsumed = new AtomicInteger(0);

    static class Task {
        String taskID;
        int producerID;
        String priority;
        int dataValue;
        String timestamp;

        Task(String t, int p, String pr, int d, String ts) {
            taskID = t;
            producerID = p;
            priority = pr;
            dataValue = d;
            timestamp = ts;
        }
    }

    static class Producer implements Runnable {
        private final List<Task> tasks;

        Producer(List<Task> tasks) {
            this.tasks = tasks;
        }

        @Override
        public void run() {
            try {
                for (Task task : tasks) {
                    queue.put(task);
                    totalProduced.incrementAndGet();
                    System.out.printf("[Producer-%d] Produced: %s (%s) Queue:%d%n",
                            task.producerID, task.taskID, task.priority, queue.size());
                    Thread.sleep(50);
                }
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
        }
    }

    static class Consumer implements Runnable {
        private final int id;

        Consumer(int id) {
            this.id = id;
        }

        @Override
        public void run() {
            try {
                while (true) {
                    Task task = queue.take();
                    if (task == POISON_PILL) {
                        queue.put(POISON_PILL);
                        break;
                    }
                    totalConsumed.incrementAndGet();
                    System.out.printf("  [Consumer-%d] Processed: %s | Value:%d | Priority:%s%n",
                            id, task.taskID, task.dataValue, task.priority);
                    Thread.sleep(80);
                }
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
        }
    }

    static Map<Integer, List<Task>> loadData(String filePath) throws Exception {
        Map<Integer, List<Task>> map = new HashMap<>();
        try (BufferedReader br = new BufferedReader(new FileReader(filePath))) {
            String line = br.readLine();
            while ((line = br.readLine()) != null) {
                String[] parts = line.split(",");
                String taskID = parts[0];
                int producerID = Integer.parseInt(parts[1]);
                String priority = parts[2];
                int dataValue = Integer.parseInt(parts[3]);
                String timestamp = parts[4];
                Task task = new Task(taskID, producerID, priority, dataValue, timestamp);
                map.computeIfAbsent(producerID, k -> new ArrayList<>()).add(task);
            }
        }
        return map;
    }

    public static void main(String[] args) throws Exception {
        System.out.println("=== Producer-Consumer using Dataset ===");
        String filePath = "producer_consumer_dataset.csv";
        Map<Integer, List<Task>> data = loadData(filePath);

        ExecutorService pool = Executors.newFixedThreadPool(data.size() + NUM_CONSUMERS);
        List<Future<?>> producerFutures = new ArrayList<>();

        long start = System.currentTimeMillis();

        for (Map.Entry<Integer, List<Task>> entry : data.entrySet()) {
            producerFutures.add(pool.submit(new Producer(entry.getValue())));
        }
        for (int i = 1; i <= NUM_CONSUMERS; i++) {
            pool.submit(new Consumer(i));
        }

        for (Future<?> future : producerFutures) {
            future.get();
        }

        for (int i = 0; i < NUM_CONSUMERS; i++) {
            queue.put(POISON_PILL);
        }

        pool.shutdown();
        pool.awaitTermination(60, TimeUnit.SECONDS);

        long elapsed = System.currentTimeMillis() - start;
        System.out.println("----------------------------------------");
        System.out.println("Total Produced : " + totalProduced.get());
        System.out.println("Total Consumed : " + totalConsumed.get());
        System.out.println("Time Elapsed   : " + elapsed + " ms");
        System.out.println("Status         : " +
                (totalProduced.get() == totalConsumed.get() ? "SUCCESS" : "MISMATCH"));
    }
}
