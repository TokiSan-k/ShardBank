package io.shardbank.bench;

import io.shardbank.client.RequestFailedException;
import io.shardbank.client.ShardBankClient;
import io.shardbank.core.op.Balance;
import io.shardbank.core.types.message.ClientReply;
import io.shardbank.core.types.message.ConsistencyLevel;
import io.shardbank.core.types.message.Outcome;

import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.atomic.AtomicReference;
import java.util.concurrent.atomic.LongAdder;

/**
 * Every account's balances, read through the client like any other request: before the run
 * and after it, while nothing else is sending. Three checks use it:
 * <ul>
 *   <li>the balances really are bench-sized - nodes seed only an empty database, so a config
 *       saying 100000 over a data dir from a demo run still serves 10 (ARCHITECTURE 4);</li>
 *   <li>savings did not drain during the run (ROADMAP 7.2's guard);</li>
 *   <li>I1, through {@link MoneyTally}.</li>
 * </ul>
 * LINEARIZABLE reads, so each answer is the leader's executed state. Not one atomic snapshot -
 * only quiet: correct because the bench, the only client, sends nothing while it scans.
 *
 * <p>A read is idempotent, so one that goes unanswered is asked again ({@link #ATTEMPTS} in
 * all) before the scan gives up: one slow moment should not throw a whole run away.
 *
 * @param savings  the sum of every account's savings
 * @param checking the sum of every account's checking
 */
record BalanceScan(int accounts, long savings, long checking) {

    /** Tries per read before the scan fails. */
    static final int ATTEMPTS = 3;

    long total() {
        return savings + checking;
    }

    double meanSavings() {
        return (double) savings / accounts;
    }

    double meanChecking() {
        return (double) checking / accounts;
    }

    /**
     * Every client reads one account in each cluster, retrying until it gets an answer or
     * {@code patience} runs out. Nothing is measured: this is the cold start, paid before the
     * run's clock and before the first scan.
     *
     * <p>Why it is needed: a JVM's first gRPC requests load and start Netty and the protobuf
     * classes, and every client in the pool waits on that at once. Measured on this machine,
     * the first request took 1.7 s with one client, 3.1 s with 16 - and over the 5 s request
     * deadline with 32, so every client's first read came back "no reply" from a healthy
     * cluster. Asking each node's leader once also opens the channel every client will use.
     *
     * @return how long it took, in ms
     * @throws IllegalStateException if some client got no answer at all within {@code patience}:
     *         the cluster is down, or still electing
     */
    static long connect(List<ShardBankClient> clients, List<Integer> onePerCluster, Duration patience)
            throws InterruptedException {
        long start = System.nanoTime();
        long deadline = start + patience.toNanos();
        AtomicReference<RuntimeException> failed = new AtomicReference<>();
        List<Thread> threads = new ArrayList<>();
        for (ShardBankClient client : clients) {
            threads.add(Thread.ofPlatform().name("connect-" + client.clientId()).start(() -> {
                for (int account : onePerCluster) {
                    while (true) {
                        try {
                            client.submit(new Balance(account), ConsistencyLevel.LINEARIZABLE);
                            break;
                        } catch (RequestFailedException slow) {
                            if (System.nanoTime() - deadline >= 0 || failed.get() != null) {
                                failed.compareAndSet(null, slow);
                                return;
                            }
                        } catch (RuntimeException e) {
                            failed.compareAndSet(null, e);
                            return;
                        }
                    }
                }
            }));
        }
        for (Thread t : threads) t.join();
        if (failed.get() != null) {
            throw new IllegalStateException("could not reach the cluster within " + patience.toSeconds() + " s: "
                    + failed.get().getMessage(), failed.get());
        }
        return (System.nanoTime() - start) / 1_000_000;
    }

    /**
     * Reads accounts 1..accounts, split over {@code clients}, one thread each.
     *
     * @throws IllegalStateException if any read fails: a scan with a hole in it would make
     *         every check after it wrong
     */
    static BalanceScan read(List<ShardBankClient> clients, int accounts) throws InterruptedException {
        LongAdder savings = new LongAdder();
        LongAdder checking = new LongAdder();
        AtomicReference<RuntimeException> failed = new AtomicReference<>();
        List<Thread> threads = new ArrayList<>();
        for (int i = 0; i < clients.size(); i++) {
            ShardBankClient client = clients.get(i);
            int first = i + 1;
            threads.add(Thread.ofPlatform().name("scan-" + i).start(() -> {
                for (int account = first; account <= accounts && failed.get() == null; account += clients.size()) {
                    try {
                        ClientReply reply = readOnce(client, account);
                        savings.add(reply.balance().savings());
                        checking.add(reply.balance().checking());
                    } catch (RuntimeException e) {
                        failed.compareAndSet(null, e);
                    }
                }
            }));
        }
        for (Thread t : threads) t.join();
        if (failed.get() != null) {
            throw new IllegalStateException("balance scan failed: " + failed.get().getMessage(), failed.get());
        }
        return new BalanceScan(accounts, savings.sum(), checking.sum());
    }

    /** One account's row: up to ATTEMPTS tries if unanswered, none if answered wrongly. */
    private static ClientReply readOnce(ShardBankClient client, int account) {
        for (int attempt = 1; ; attempt++) {
            try {
                ClientReply reply = client.submit(new Balance(account), ConsistencyLevel.LINEARIZABLE);
                if (reply.outcome() != Outcome.COMMITTED || reply.balance() == null) {
                    throw new IllegalStateException("BAL(" + account + ") answered " + reply.outcome());
                }
                return reply;
            } catch (RequestFailedException unanswered) {
                if (attempt >= ATTEMPTS) throw unanswered;
            }
        }
    }
}
