package org.jgroups.util;

public interface ThreadFactory extends java.util.concurrent.ThreadFactory {
    Thread newThread(Runnable r, String name);

    /** Creates a platform thread regardless of the factory's virtual thread setting. */
    default Thread newPlatformThread(Runnable r, String name) {
        if(!useVirtualThreads() || !ThreadCreator.hasVirtualThreads())
            return newThread(r, name);
        Thread thread=ThreadCreator.createThread(r, name, true, false);
        renameThread(name, thread);
        return thread;
    }

    boolean useVirtualThreads();
    void setPattern(String pattern);
    void setIncludeClusterName(boolean includeClusterName);
    void setClusterName(String channelName);
    void setAddress(String address);   
    void renameThread(String base_name, Thread thread);   
}
