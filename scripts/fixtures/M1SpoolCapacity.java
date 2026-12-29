package io.github.susongyan.redisops.worker.runtime;

import io.github.susongyan.redisops.worker.protocol.ReplicationCommand;
import java.io.IOException;
import java.nio.file.Path;
import java.util.List;

public class M1SpoolCapacity {
    public static void main(String[] args) throws Exception {
        var root = Path.of("/bounded");
        if (root.toFile().getTotalSpace() != 1048576L)
            throw new IllegalStateException("needs disposable 1 MiB tmpfs");
        var mode = SpoolEncryption.valueOf(args[0]);
        try (var spool = new EncryptedSpool(root, 1, new byte[32], mode, 4194304, 16777216)) {
            spool.prepare();
            for (int i = 1; i <= 32; i++) {
                try {
                    spool.append(new ReplicationCommand("SET",
                            List.of("SET".getBytes(), "lab".getBytes(), new byte[65536]), i, i));
                    spool.flushDurable();
                } catch (IOException e) {
                    if (!e.toString().contains("No space left on device") || i < 2 || spool.durableEndOffset() != i - 1)
                        throw e;
                    System.out.println("LAB " + mode + " ENOSPC at " + i + " durable=" + spool.durableEndOffset());
                    return;
                }
            }
            throw new AssertionError("expected ENOSPC");
        }
    }
}
