package org.jgroups.util;

import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.function.Consumer;
import java.util.function.Predicate;

/**
 * Collects actions by key and executes them - if a predicate is true - every N ms.
 * @param <T> T
 * @author Bela Ban
 * @since  5.3.1
 */
public class Delayer<T> {
    protected volatile long timeout=2000; // ms
    protected Map<T,Entry>  map=new ConcurrentHashMap<>();

    public Delayer(long timeout) {
        this.timeout=timeout;
    }

    public long       timeout()       {return timeout;}
    public Delayer<T> timeout(long t) {timeout=t; return this;}
    public int        size()          {return map.size();}
    public int        done()          {return (int)map.values().stream().filter(Entry::done).count();}

    public Delayer<T> add(T key, Predicate<T> pred, Consumer<Boolean> action) {
        Entry entry=new Entry(key, pred, action);
        synchronized(this) {
            if(map.putIfAbsent(key, entry) != null)
                return this;
        }
        entry.run();
        return this;
    }

    public synchronized Delayer<T> clear() {
        List.copyOf(map.values()).forEach(e -> e.f.cancel(false));
        map.clear();
        return this;
    }

    @Override
    public String toString() {
        return String.format("%d entries (%d done)", size(), done());
    }

    protected class Entry {
        protected T                                key;
        protected Predicate<T>                     pred;
        protected Consumer<Boolean>                action;
        protected final CompletableFuture<Boolean> result=new CompletableFuture<>();
        protected final CompletableFuture<Void>    f;

        public Entry(T key, Predicate<T> pred, Consumer<Boolean> action) {
            this.key=key;
            this.pred=pred;
            this.action=action;
            f=result.thenAccept(success -> this.action.accept(success));
        }

        public boolean done() {
            return f.isDone();
        }

        public Entry run() {
            f.whenComplete((ignored, ex) -> map.remove(key, this));
            if(f.isDone())
                return this;
            try {
                CompletableFuture.supplyAsync(() -> {
                    long wait_time=timeout;
                    return Util.waitUntilTrue(wait_time, wait_time / 10, () -> f.isDone() || pred.test(key));
                }).whenComplete((success, ex) -> {
                    if(ex != null)
                        result.completeExceptionally(ex);
                    else
                        result.complete(success);
                });
            }
            catch(RuntimeException ex) {
                result.completeExceptionally(ex);
                throw ex;
            }
            return this;
        }

        @Override
        public String toString() {
            return String.format("%s: done=%b", key, done());
        }
    }
}
